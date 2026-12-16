// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import (
	"encoding/binary"
	"math/bits"
	"slices"

	"code.hybscloud.com/iox"
)

// Input consumes at most quantum complete frames, preserving partial frames in
// provisioned storage. Keep p stable until Input returns. The caller may
// then reuse the consumed prefix p[:n], even on error. If a callback can
// abort the connection, check [Conn.Closed] before interpreting the error.
// An abort can return its cause through Input. While the connection remains
// open, preserve p[n:] on [iox.ErrMore] and wait for input on [iox.ErrWouldBlock].
// Positive progress and control are independent. quantum must be positive.
// A peer GOAWAY with a nonzero code reports [GoAwayError] unless a refusal
// callback closes the connection first.
func (c *Conn) Input(p []byte, quantum int) (n int, err error) {
	n, err = c.consumeInput(p, quantum)
	if c.earlierInput > 0 {
		c.earlierInput -= min(n, c.earlierInput)
		if c.earlierInput == 0 && c.err == nil && !c.Closed() {
			c.wake()
		}
	}
	return n, err
}

func (c *Conn) consumeInput(p []byte, quantum int) (n int, err error) {
	if !c.started || c.Closed() {
		return 0, ErrClosed
	}
	if c.err != nil {
		return 0, c.err
	}
	if quantum <= 0 {
		return 0, ErrOptions
	}
	if c.role == ServerRole && int(c.prefaceN) < len(ClientPreface) {
		for len(p) > 0 && int(c.prefaceN) < len(ClientPreface) {
			if p[0] != ClientPreface[c.prefaceN] {
				c.Abort(ErrProtocolError)
				return n, ErrProtocolError
			}
			c.prefaceN++
			n++
			p = p[1:]
		}
		if int(c.prefaceN) < len(ClientPreface) {
			return n, iox.ErrWouldBlock
		}
		if c.phase != ConnDraining {
			c.phase = ConnExpectSettings
		}
	}
	for frames := 0; frames < quantum; frames++ {
		if c.inputN == 0 {
			// Use the opening bound at the first byte, even for a split header.
			c.frameOpened = c.lastLocalOpened
			if n < c.earlierInput {
				c.frameOpened = c.priorOpened
			}
		}
		// A whole frame borrows p through receiveFrame. A split frame
		// stays in c.input with inputN set until dispatch finishes.
		buf := p
		if c.inputN != 0 || len(p) < frameHeaderSize {
			if c.inputN < frameHeaderSize {
				k := copy(c.input[c.inputN:frameHeaderSize], p)
				c.inputN += k
				n += k
				p = p[k:]
				if c.inputN < frameHeaderSize {
					return n, iox.ErrWouldBlock
				}
			}
			buf = c.input
		}
		length := framePayloadLen(buf)
		if length > DefaultMaxFrameSize && (length > c.opts.MaxFrameSize || !c.afterLocalSettings()) {
			if c.inputN == 0 {
				n += frameHeaderSize
			}
			return n, c.fail(ErrFrameTooLarge, ErrCodeFrameSizeError)
		}
		total := length + frameHeaderSize
		if c.inputN == 0 && len(p) >= total {
			n += total
			p = p[total:]
		} else {
			k := copy(c.input[c.inputN:total], p)
			c.inputN += k
			n += k
			p = p[k:]
			if c.inputN < total {
				return n, iox.ErrWouldBlock
			}
			buf = c.input
		}
		frame := decodeFrame(buf[:total])
		if !c.ready && (frame.Type != FrameSettings || frame.HasFlag(FlagACK)) {
			return n, c.fail(ErrProtocolError, ErrCodeProtocolError)
		}
		if err = c.receiveFrame(frame); err != nil {
			return n, err
		}
		c.inputN = 0
		if c.beforeSettings > 0 {
			c.beforeSettings -= min(c.beforeSettings, uint(total))
		}
		if c.grantCount > 0 {
			c.advanceGrants(uint(total))
		}
		if !c.ready {
			c.ready = true
			if c.phase != ConnDraining {
				c.phase = ConnActive
			}
			if c.opts.OnReady != nil {
				c.opts.OnReady(c)
			}
		}
		if c.Closed() || c.err != nil {
			return n, c.closeError()
		}
		if len(p) == 0 {
			return n, nil
		}
	}
	return n, iox.ErrMore
}

// InputEnd reports transport EOF. Truncated frames/field blocks fail; all
// streams are revoked because no further peer observations are possible.
func (c *Conn) InputEnd() {
	if c.inputN != 0 || c.blockOpen || !c.ready {
		c.Abort(ErrProtocolError)
		return
	}
	if c.hasStreamWork() {
		c.Abort(ErrClosed)
		return
	}
	c.Abort(nil)
}

func (c *Conn) fail(err error, code uint32) error {
	if c.err != nil {
		return c.err
	}
	if c.outputEnded {
		c.Abort(err)
		return err
	}
	c.err, c.phase, c.goaway, c.goawayCode = err, ConnDraining, true, code
	// Once the first HEADERS is accepted, finish its field block before GOAWAY.
	// Other unadmitted command frames stay borrowed until Discard.
	if out := &c.out; out.live && !out.accepted && out.kind == outCommand {
		cmd := &c.commands[out.command]
		if cmd.kind == FrameData || cmd.pos == 0 {
			out.withdrawn = true
			c.barrier = 0
		}
	}
	for i := range c.streams {
		if c.streams[i].used {
			c.streams[i].stream.Reset()
			c.endReceive(i)
			c.clearReset(i)
		}
	}
	for slot, limit := c.commandRange(); slot < limit && c.newest != 0; slot++ {
		i := int(slot)
		x := &c.commands[i]
		if !x.used || x.done {
			continue
		}
		if c.barrier == uint16(i+1) || c.out.live && c.out.command == i {
			x.err = err
		} else {
			c.complete(i, err)
		}
	}
	c.wake()
	return err
}

func (c *Conn) receiveFrame(f Frame) error {
	if c.blockOpen && (f.Type != FrameContinuation || f.StreamID != c.blockStream) {
		return c.fail(ErrFieldBlockInterleave, ErrCodeProtocolError)
	}
	switch f.Type {
	case FrameSettings:
		return c.receiveSettings(f)
	case FrameHeaders, FrameContinuation:
		return c.receiveHeaders(f)
	case FrameData:
		return c.receiveData(f)
	case FramePing:
		if f.StreamID != 0 {
			return c.fail(ErrProtocolError, ErrCodeProtocolError)
		}
		if len(f.Payload) != 8 {
			return c.fail(ErrInvalidPingLen, ErrCodeFrameSizeError)
		}
		if !f.HasFlag(FlagACK) {
			return c.queueControl(FramePing, FlagACK, 0, f.Payload)
		}
	case FrameWindowUpdate:
		return c.receiveWindow(f)
	case FrameRSTStream:
		if f.StreamID == 0 {
			return c.fail(ErrProtocolError, ErrCodeProtocolError)
		}
		code, err := ParseRSTStream(f)
		if err != nil {
			return c.fail(err, ErrCodeFrameSizeError)
		}
		if c.idleAtFrameStart(f.StreamID) {
			return c.fail(ErrProtocolError, ErrCodeProtocolError)
		}
		var withdrawn bool
		if i := c.find(f.StreamID); i >= 0 {
			s := &c.streams[i]
			withdrawn = c.resets.Has(i)
			c.withdrawStreamOutput(i)
			if !s.reset && (s.stream.State != StreamClosed || s.commandTail != 0) {
				c.resetStream(i, code, false) // also wakes the owner
				return nil
			}
			c.reap(i)
		} else if c.role == ServerRole {
			// A refused opening spends its ID without acquiring a slot.
			withdrawn = c.withdrawRefusal(f.StreamID)
		}
		if withdrawn {
			// A crossing reset can free an opening or finish a drain
			// without another OnReset or write receipt.
			c.wake()
		}
	case FrameGoAway:
		if f.StreamID != 0 {
			return c.fail(ErrProtocolError, ErrCodeProtocolError)
		}
		last, code, _, err := ParseGoAway(f)
		if err != nil {
			return c.fail(err, ErrCodeFrameSizeError)
		}
		previous := c.lastGoAway
		if last > previous {
			return c.fail(ErrProtocolError, ErrCodeProtocolError)
		}
		c.lastGoAway = last
		if c.phase != ConnDraining {
			c.phase, c.goaway = ConnDraining, !c.outputEnded
		}
		if c.role == ClientRole && c.streamRoot != 0 {
			if err := c.refuseRequests(previous, last); err != nil {
				return err
			}
		}
		if code != ErrCodeNoError {
			return c.fail(GoAwayError(code), code)
		}
		c.wake()
	case FramePriority:
		if f.StreamID == 0 {
			return c.fail(ErrProtocolError, ErrCodeProtocolError)
		}
		if _, err := ParsePriorityPayload(f); err != nil {
			if c.outputEnded {
				return c.missingOutput()
			}
			// PRIORITY cannot open or reopen a stream. Escalate the
			// size error where a reset is forbidden (RFC 9113 §5.4.1).
			i := c.find(f.StreamID)
			if i < 0 || c.idleAtFrameStart(f.StreamID) {
				return c.fail(err, ErrCodeFrameSizeError)
			}
			s := &c.streams[i]
			if !s.reset && s.closedForInput() {
				return c.fail(err, ErrCodeFrameSizeError)
			}
			return c.streamError(i, ErrCodeFrameSizeError)
		}
	case FramePushPromise:
		return c.fail(ErrProtocolError, ErrCodeProtocolError)
	}
	return nil
}

// After peer GOAWAY, only previously opened requests within its cutoff survive.
func (c *Conn) refuseRequests(previous, last uint32) error {
	n := len(c.streams)
	if c.queuedRequests == 0 {
		// Count odd IDs under each cutoff. A pending local reset can still
		// need withdrawal even after its request released capacity.
		lo := (last + 1) / 2
		hi := (min(previous, c.lastLocalOpened) + 1) / 2
		if hi <= lo {
			return nil
		}
		if hi == lo+1 {
			i := c.find(2*lo + 1)
			if i < 0 {
				return nil
			}
			return c.refuseSlots(i, i+1, last)
		}

		// Cover the initialized prefix with at most 1024 groups. Each
		// possible ID costs at most 16 lookup visits and one group scan.
		shift := max(0, bits.Len(uint(n-1))-refusalGroupBits)
		width := 1 << shift
		if uint64(hi-lo)*uint64(16+width) <= uint64(n) {
			return c.refuseGroups(lo, hi, shift, last)
		}
	}
	return c.refuseSlots(0, n, last)
}

const refusalGroupBits = 10

// Slot reuse can put a newer request before an older one. Select groups
// before the first callback, then recheck each slot in physical order.
// During peer drain callbacks can reset siblings but cannot open requests.
func (c *Conn) refuseGroups(lo, hi uint32, shift int, last uint32) error {
	var groups [1 << refusalGroupBits / 64]uint64
	for rank := lo; rank < hi; rank++ {
		if i := c.find(2*rank + 1); i >= 0 {
			g := i >> shift
			groups[g/64] |= 1 << (g % 64)
		}
	}
	for j, word := range &groups {
		for ; word != 0; word &= word - 1 {
			g := 64*j + bits.TrailingZeros64(word)
			start, end := g<<shift, min((g+1)<<shift, len(c.streams))
			if err := c.refuseSlots(start, end, last); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *Conn) refuseSlots(start, end int, last uint32) error {
	for i := start; i < end; i++ {
		s := &c.streams[i]
		if !s.used || s.localOpened && s.stream.ID <= last {
			continue
		}
		c.withdrawStreamOutput(i)
		c.resetStream(i, ErrCodeRefusedStream, false)
		// A refusal callback may have aborted the parent.
		if c.Closed() {
			return c.closeError()
		}
	}
	return nil
}

// Keep a started field block contiguous. All other private output for this
// stream can be withdrawn without reclaiming the transport's borrow.
func (c *Conn) withdrawStreamOutput(i int) {
	c.clearReset(i)
	x := &c.out
	if !x.live || x.stream != i || x.accepted || x.withdrawn {
		return
	}
	if x.kind == outCommand {
		cmd := &c.commands[x.command]
		if cmd.kind == FrameHeaders {
			if cmd.pos == 0 {
				c.withdrawFieldBlock()
			}
			return
		}
	}
	x.withdrawn = true
}

// A peer end can settle a local cancellation without releasing a borrowed
// frame. The caller wakes the owner after accounting for the incoming frame.
func (c *Conn) withdrawReset(i int) bool {
	if !c.streams[i].withdrawOnEnd {
		return false
	}
	c.withdrawStreamOutput(i)
	c.reap(i)
	return true
}

// Only a refused opening queues a control with a nonzero stream ID.
func (c *Conn) refuseOpening(id uint32) error {
	var payload [4]byte
	binary.BigEndian.PutUint32(payload[:], ErrCodeRefusedStream)
	return c.queueControl(FrameRSTStream, 0, id, payload[:])
}

// A prepared refusal has already left the queue. Check it independently
// and preserve the order of other controls.
func (c *Conn) withdrawRefusal(id uint32) (changed bool) {
	x := &c.out
	if x.live && x.kind == outControl && !x.accepted && !x.withdrawn && binary.BigEndian.Uint32(c.output[5:9]) == id {
		x.withdrawn = true
		changed = true
	}
	kept := 0
	for n := range c.controlN {
		src := (c.controlHead + n) % len(c.controls)
		if binary.BigEndian.Uint32(c.controls[src].data[5:9]) == id {
			changed = true
			continue
		}
		if kept != n {
			c.controls[(c.controlHead+kept)%len(c.controls)] = c.controls[src]
		}
		kept++
	}
	c.controlN = kept
	return changed
}

// Encoding the private HEADERS advanced the dynamic table. Synchronize
// both peers at the next field block without changing the borrowed bytes.
func (c *Conn) withdrawFieldBlock() {
	limit := c.encoder.dynTable.maxSize
	c.encoder.SetMaxTableSize(0)
	c.encoder.SetMaxTableSize(limit)
	c.barrier = 0
	c.out.withdrawn = true
}

func (c *Conn) idleAtFrameStart(id uint32) bool {
	if id&1 == 0 {
		return true
	}
	if c.role == ClientRole {
		return id > c.frameOpened
	}
	return id > c.lastPeer
}

func (c *Conn) streamError(i int, code uint32) error {
	if c.outputEnded {
		return c.missingOutput()
	}
	// Even an earlier local reset must now report a stream error.
	c.streams[i].withdrawOnEnd = false
	c.resetStream(i, code, true)
	return nil
}

// afterLocalSettings reports whether the current frame started after
// the transport accepted our SETTINGS. A write receipt can arrive later.
func (c *Conn) afterLocalSettings() bool {
	return c.settings != settingsQueued && c.beforeSettings == 0
}

func (c *Conn) receiveSettings(f Frame) error {
	if f.StreamID != 0 {
		return c.fail(ErrProtocolError, ErrCodeProtocolError)
	}
	if f.HasFlag(FlagACK) {
		if len(f.Payload) != 0 {
			return c.fail(ErrSettingsACKNotEmpty, ErrCodeFrameSizeError)
		}
		if c.settings != settingsAdmitted || c.beforeSettings != 0 {
			return c.fail(ErrProtocolError, ErrCodeProtocolError)
		}
		delta := int32(c.opts.InitialWindow) - c.initialRecvWindow()
		for i := range c.streams {
			if c.streams[i].used {
				c.streams[i].stream.RecvWindow.size += delta
			}
		}
		c.settings = settingsAcknowledged
		return nil
	}
	if len(f.Payload)%6 != 0 {
		return c.fail(ErrInvalidSettingsLen, ErrCodeFrameSizeError)
	}
	previousLimit := c.peer.MaxConcurrentStreams
	if err := c.applySettings(f.Payload); err != nil {
		code := ErrCodeProtocolError
		if err == ErrFlowControlError || err == ErrFlowControlOverflow {
			code = ErrCodeFlowControlError
		}
		return c.fail(err, code)
	}
	// Only the current privately prepared first HEADERS can lose its
	// admission. Queued commands see the new limit at selection.
	if c.role == ClientRole && c.barrier != 0 && c.peer.MaxConcurrentStreams < previousLimit {
		s := &c.streams[c.commands[c.barrier-1].stream]
		if !s.localOpened && c.clientOpenings() >= c.peer.MaxConcurrentStreams {
			c.withdrawFieldBlock()
		}
	}
	return c.queueControl(FrameSettings, FlagACK, 0, nil)
}

// No other frame runs between SETTINGS parameters. Check each scalar in
// order, then apply the effects of the valid prefix to the shared state.
func (c *Conn) applySettings(payload []byte) error {
	next := c.peer
	peak := next.InitialWindowSize
	previous := peak                   // size before the last distinct window change
	smallest := uint32(tableBytes + 1) // no header table update yet
	var err error
	for len(payload) != 0 {
		s := Setting{binary.BigEndian.Uint16(payload), binary.BigEndian.Uint32(payload[2:])}
		payload = payload[6:]
		if c.role == ClientRole && s.ID == SettingsEnablePush && s.Value != 0 {
			err = ErrProtocolError
			break
		}
		before := next.InitialWindowSize
		if err = next.applySetting(s); err != nil {
			break
		}
		switch s.ID {
		case SettingsInitialWindowSize:
			peak = max(peak, s.Value)
			if before != s.Value {
				previous = before
			}
		case SettingsHeaderTableSize:
			smallest = min(smallest, s.Value, tableBytes)
		}
	}

	// An earlier overflow takes precedence over a later invalid setting.
	if !c.adjustSendWindows(peak, previous, next.InitialWindowSize) {
		return ErrFlowControlOverflow
	}
	if err != nil {
		return err
	}
	if smallest <= tableBytes {
		// No insertions intervene. The smallest capacity determines eviction.
		final := min(next.HeaderTableSize, tableBytes)
		if smallest < final {
			c.encoder.SetMaxTableSize(smallest)
		}
		c.encoder.SetMaxTableSize(final)
	}
	c.peer = next
	return nil
}

// At each prefix the window equals its old value plus the change in
// initial size. Check the largest increase, then apply only the net change.
// DATA leaves nonnegative credit or preserves existing debt. A window
// therefore stays at least the current initial size minus 2^31-1.
func (c *Conn) adjustSendWindows(peak, previous, final uint32) bool {
	initial := c.peer.InitialWindowSize
	if previous == final || c.streamRoot == 0 {
		return true
	}
	limit := int32(0x7fffffff - (peak - initial))
	delta := int32(final) - int32(initial)
	// Retired streams leave holes in the initialized prefix. Visit the
	// remaining slots in order, including any still finishing a send.
	for base := 0; base < len(c.streams); base += 64 {
		for live := c.streamHoles.UnsetWord(base, len(c.streams)); live != 0; live &= live - 1 {
			i := base + bits.TrailingZeros64(live)
			s := &c.streams[i]
			if s.localEnded || s.reset {
				continue
			}
			if s.stream.SendWindow.size > limit {
				return false
			}
			s.stream.SendWindow.size += delta
			if s.updateSendDebt(delta, previous < final) {
				c.markHead(i)
			}
		}
	}
	return true
}

// At zero, the last distinct change came from below exactly when it
// increased the window. Equal settings leave that history intact.
func (s *streamSlot) updateSendDebt(delta int32, grew bool) bool {
	w := s.stream.SendWindow.size
	held := s.sendDebt
	s.sendDebt = w < 0 || w == 0 && grew
	// Recheck a parked head when credit turns positive or when a
	// SETTINGS sequence clears debt and finishes back at zero.
	return s.commandHead != 0 && (w > 0 && w <= delta || held && !s.sendDebt)
}

func (c *Conn) receiveWindow(f Frame) error {
	n, err := ParseWindowUpdate(f)
	if err == ErrInvalidWindowUpdateLen {
		return c.fail(err, ErrCodeFrameSizeError)
	}
	var reopened bool
	if f.StreamID == 0 {
		if err != nil {
			return c.fail(err, ErrCodeProtocolError)
		}
		if int64(c.sendWindow)+int64(n) > 0x7fffffff {
			return c.fail(ErrFlowControlOverflow, ErrCodeFlowControlError)
		}
		reopened = c.sendWindow == 0
		c.sendWindow += int32(n)
	} else {
		if c.idleAtFrameStart(f.StreamID) {
			return c.fail(ErrProtocolError, ErrCodeProtocolError)
		}
		i := c.find(f.StreamID)
		if i < 0 || c.streams[i].closedForInput() {
			return nil
		}
		if err != nil {
			return c.streamError(i, ErrCodeProtocolError)
		}
		s := &c.streams[i]
		if s.localEnded {
			return nil
		}
		if e := s.stream.SendWindow.Update(int32(n)); e != nil {
			return c.streamError(i, ErrCodeFlowControlError)
		}
		if s.updateSendDebt(int32(n), true) {
			gate := c.markHead(i)
			reopened = c.sendWindow > 0 || gate == immediate
		}
	}
	// More credit can change the next frame's size. Only newly usable
	// credit can change an empty selection.
	if reopened {
		c.out.idle = false
	}
	c.notifyOwner()
	return nil
}

func (c *Conn) receiveHeaders(f Frame) error {
	if f.StreamID == 0 {
		return c.fail(ErrProtocolError, ErrCodeProtocolError)
	}
	var fragment []byte
	if f.Type == FrameHeaders {
		p, err := ParseHeadersPayload(f)
		if err != nil {
			code := ErrCodeProtocolError
			if err == ErrInvalidPriorityLen {
				code = ErrCodeFrameSizeError
			}
			return c.fail(err, code)
		}
		// Decide on HEADERS. A later CONTINUATION only completes this field block.
		if c.role == ClientRole && c.idleAtFrameStart(f.StreamID) {
			return c.fail(ErrProtocolError, ErrCodeProtocolError)
		}
		fragment = p.Fragment
		if c.opts.EnableConnect {
			c.blockConnect = c.afterLocalSettings()
		}
		c.blockStream, c.blockEnd = f.StreamID, p.EndStream
	} else {
		if !c.blockOpen {
			return c.fail(ErrFieldBlockNotOpen, ErrCodeProtocolError)
		}
		fragment = f.Payload
	}
	if len(fragment) > cap(c.recvBlock)-len(c.recvBlock) {
		return c.fail(ErrCapacity, ErrCodeEnhanceYourCalm)
	}
	c.blockOpen = !f.HasFlag(FlagEndHeaders)
	if c.blockOpen {
		c.recvBlock = append(c.recvBlock, fragment...)
		return nil
	}
	// The decoder consumes the frame before input storage is reused.
	// Assemble a contiguous block only if an earlier frame left bytes.
	block := fragment
	if len(c.recvBlock) != 0 {
		block = append(c.recvBlock, fragment...)
		c.recvBlock = c.recvBlock[:0]
	}
	fields, storage, err := c.decoder.decode(block, c.headerScratch, c.headerStorage)
	// A partial decode can also have written new field references.
	if len(fields) > len(c.headerScratch) {
		c.headerScratch = fields
	}
	if err != nil {
		code := ErrCodeCompressionError
		if err == ErrCapacity {
			code = ErrCodeEnhanceYourCalm
		}
		return c.fail(err, code)
	}
	// Copies grow the length and static references reduce capacity.
	// The remaining space must cover the per-field charge.
	if staticEntrySize*len(fields) > cap(storage)-len(storage) {
		return c.fail(ErrCapacity, ErrCodeEnhanceYourCalm)
	}
	if f.StreamID&1 == 0 {
		return c.fail(ErrProtocolError, ErrCodeProtocolError)
	}
	var i int
	if c.role == ServerRole && f.StreamID > c.lastPeer {
		c.lastPeer = f.StreamID
		if c.phase == ConnDraining {
			return c.refuseOpening(f.StreamID)
		}
		i = c.allocateStream(f.StreamID)
		if i < 0 {
			return c.refuseOpening(f.StreamID)
		}
		c.lastAdmittedPeer = f.StreamID
	} else {
		i = c.find(f.StreamID)
		if i < 0 {
			return nil
		}
	}
	s := &c.streams[i]
	if s.closedForInput() {
		if c.blockEnd && c.withdrawReset(i) {
			c.wake()
		}
		return nil
	}
	if s.stream.Mode == StreamModeTunnel {
		return c.streamError(i, ErrCodeProtocolError)
	}
	if s.remoteHeaders {
		if !c.blockEnd || c.role == ClientRole && s.noResponseTrailers || validateTrailingHeaders(fields) != nil {
			return c.streamError(i, ErrCodeProtocolError)
		}
	} else if c.role == ServerRole {
		method, length, err := validateRequest(fields, c.blockConnect, ServerRole)
		if err != nil {
			return c.streamError(i, ErrCodeProtocolError)
		}
		s.method = method
		s.remoteRemaining = length
		s.remoteHeaders = true
	} else {
		status, length, err := s.validateResponse(fields, ClientRole)
		if err != nil || status < 200 && c.blockEnd {
			return c.streamError(i, ErrCodeProtocolError)
		}
		if status >= 200 {
			s.remoteHeaders = true
			s.noResponseTrailers = responseForbidsTrailers(status)
			s.remoteRemaining = length
			if s.method == methodConnect && status < 300 {
				s.stream.Mode = StreamModeTunnel
				s.localRemaining = -1
			}
		}
	}
	if c.blockEnd && s.remoteRemaining > 0 {
		return c.streamError(i, ErrCodeProtocolError)
	}
	if err := s.stream.RecvHeaders(c.blockEnd); err != nil {
		return c.streamError(i, ErrCodeStreamClosed)
	}
	var released bool
	if c.blockEnd {
		released = c.endReceive(i)
	}
	stream := c.ref(i)
	if err := c.check(stream, ReceiveHeadersFrontier, fields, nil); err != nil {
		return stream.Reset(ErrCodeCancel)
	}
	if c.opts.OnHeaders != nil {
		c.pinStream(s)
		c.opts.OnHeaders(stream, slices.Clip(fields), c.blockEnd)
		c.unpinStream(s)
	}
	c.reap(i)
	if c.receiveNeedsWake(i, c.blockEnd, released || !s.used) {
		c.wake()
	}
	return nil
}

func (c *Conn) receiveData(f Frame) error {
	if f.StreamID == 0 {
		return c.fail(ErrProtocolError, ErrCodeProtocolError)
	}
	start, limit, err := dataBounds(f)
	if err != nil {
		return c.fail(err, ErrCodeProtocolError)
	}
	if c.idleAtFrameStart(f.StreamID) {
		return c.fail(ErrProtocolError, ErrCodeProtocolError)
	}
	credit := int32(len(f.Payload))
	if credit > c.recvWindow {
		return c.fail(ErrFlowControlExhaust, ErrCodeFlowControlError)
	}
	c.recvWindow -= credit
	i := c.find(f.StreamID)
	if i < 0 {
		c.returnCredit(-1, credit)
		return nil
	}
	s := &c.streams[i]
	if !s.stream.canRecvData() {
		if f.HasFlag(FlagEndStream) {
			c.withdrawReset(i)
		}
		c.returnCredit(-1, credit)
		if s.closedForInput() {
			return nil
		}
		return c.streamError(i, ErrCodeStreamClosed)
	}
	if !s.remoteHeaders {
		c.returnCredit(-1, credit)
		return c.streamError(i, ErrCodeProtocolError)
	}
	if credit > 0 && credit > s.stream.RecvWindow.size {
		c.returnCredit(-1, credit)
		return c.streamError(i, ErrCodeFlowControlError)
	}
	s.stream.RecvWindow.size -= credit
	end := f.HasFlag(FlagEndStream)
	left, ok := bodyRemaining(s.remoteRemaining, limit-start, end)
	if !ok {
		c.returnCredit(i, credit)
		return c.streamError(i, ErrCodeProtocolError)
	}
	s.remoteRemaining = left
	var released bool
	if end {
		_ = s.stream.RecvEndStream()
		released = c.endReceive(i)
	}
	stream := c.ref(i)
	// Callbacks borrow core storage. Only a whole frame taken directly
	// from Input needs a copy, and only its unpadded data is observable.
	var data []byte
	if c.opts.Check != nil || c.opts.OnData != nil {
		data = c.input[frameHeaderSize+start : frameHeaderSize+limit]
		if c.inputN == 0 {
			copy(data, f.Payload[start:limit])
		}
	}
	if err := c.check(stream, ReceiveDataFrontier, nil, data); err != nil {
		c.returnCredit(-1, credit)
		return stream.Reset(ErrCodeCancel)
	}
	c.borrow++
	c.borrowRetained = false
	if c.opts.OnData != nil {
		c.pinStream(s)
		chunk := DataChunk{
			conn: c, parent: c.generation, borrow: c.borrow,
			data: data, credit: credit, stream: uint16(i),
		}
		c.opts.OnData(stream, chunk, end)
		c.unpinStream(s)
	}
	c.borrow++
	c.reap(i)
	switch {
	case !c.borrowRetained && credit > 0:
		c.returnCredit(i, credit)
	case c.receiveNeedsWake(i, end, released || !s.used):
		// END_STREAM can free an opening even with no credit to return.
		c.wake()
	case !c.borrowRetained && !c.Closed():
		// Empty DATA still signals input progress. Keep any output
		// scheduled by the callback and otherwise reuse an empty search.
		c.notifyOwner()
	}
	return nil
}

// The owner can discard a private stream update as soon as the peer
// ends that stream. Accepted updates still need their write receipts.
func (c *Conn) receiveNeedsWake(i int, end, capacityFreed bool) bool {
	x := &c.out
	withdrawn := end && x.live && x.kind == outStreamCredit && x.stream == i && !x.accepted
	return (capacityFreed || withdrawn) && !c.Closed()
}

func (c *Conn) initialRecvWindow() int32 {
	if c.settings != settingsAcknowledged {
		return int32(max(65535, c.opts.InitialWindow))
	}
	return int32(c.opts.InitialWindow)
}
