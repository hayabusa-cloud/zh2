// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import (
	"encoding/binary"

	"code.hybscloud.com/iox"
)

// Input consumes at most quantum complete frames, preserving partial frames in
// provisioned storage. n is the exact consumed prefix of p. On ErrMore the
// binding must preserve p[n:] and resume service; ErrWouldBlock needs more input.
// Positive progress and control are independent. quantum must be positive.
// A peer GOAWAY with a nonzero code reports [GoAwayError] unless a refusal
// callback closes the connection first.
func (c *Conn) Input(p []byte, quantum int) (n int, err error) {
	if !c.started || c.Closed() {
		return 0, ErrClosed
	}
	if c.err != nil {
		return 0, c.err
	}
	if quantum <= 0 {
		return 0, ErrOptions
	}
	if c.role == ServerRole && c.prefaceN < len(ClientPreface) {
		for len(p) > 0 && c.prefaceN < len(ClientPreface) {
			if p[0] != ClientPreface[c.prefaceN] {
				c.Abort(ErrProtocolError)
				return n, ErrProtocolError
			}
			c.prefaceN++
			n++
			p = p[1:]
		}
		if c.prefaceN < len(ClientPreface) {
			return n, iox.ErrWouldBlock
		}
		if c.phase != ConnDraining {
			c.phase = ConnExpectSettings
		}
	}
	for frames := 0; frames < quantum; frames++ {
		if c.inputN < 9 {
			k := copy(c.input[c.inputN:9], p)
			c.inputN += k
			n += k
			p = p[k:]
			if c.inputN < 9 {
				return n, iox.ErrWouldBlock
			}
		}
		length, _ := framePayloadLen(c.input[:9])
		if length > c.opts.MaxFrameSize {
			return n, c.fail(ErrFrameTooLarge, ErrCodeFrameSizeError)
		}
		total := length + 9
		k := copy(c.input[c.inputN:total], p)
		c.inputN += k
		n += k
		p = p[k:]
		if c.inputN < total {
			return n, iox.ErrWouldBlock
		}
		frame, _, _ := ParseFrame(c.input[:total])
		if !c.ready && (frame.Type != FrameSettings || frame.HasFlag(FlagACK)) {
			return n, c.fail(ErrProtocolError, ErrCodeProtocolError)
		}
		if err = c.receiveFrame(frame); err != nil {
			return n, err
		}
		c.inputN = 0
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
			c.barrier = -1
		}
	}
	for i := range c.streams {
		if c.streams[i].used {
			c.streams[i].stream.Reset()
			c.streams[i].resetPending = false
		}
	}
	for i := range c.commands {
		x := &c.commands[i]
		if !x.used || x.done {
			continue
		}
		if c.barrier == i || c.out.live && c.out.command == i {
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
		i := c.find(f.StreamID)
		if i < 0 && c.idle(f.StreamID) || i >= 0 && c.role == ClientRole && !c.streams[i].localOpened {
			return c.fail(ErrProtocolError, ErrCodeProtocolError)
		}
		c.withdrawQueuedReset(f.StreamID)
		if i >= 0 {
			c.withdrawStreamOutput(i)
			if c.streams[i].stream.State == StreamClosed && c.streams[i].commandTail == 0 {
				c.reap(i)
				return nil
			}
			c.resetStream(i, code, false)
		}
	case FrameGoAway:
		if f.StreamID != 0 {
			return c.fail(ErrProtocolError, ErrCodeProtocolError)
		}
		last, code, _, err := ParseGoAway(f)
		if err != nil {
			return c.fail(err, ErrCodeFrameSizeError)
		}
		if last > c.lastGoAway {
			return c.fail(ErrProtocolError, ErrCodeProtocolError)
		}
		c.lastGoAway = last
		if c.phase != ConnDraining {
			c.phase, c.goaway = ConnDraining, !c.outputEnded
		}
		if c.role == ClientRole {
			if err := c.refuseRequests(last); err != nil {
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
		_, err := ParsePriorityPayload(f)
		if err != nil {
			return c.streamError(f.StreamID, ErrCodeFrameSizeError)
		}
	case FramePushPromise:
		return c.fail(ErrProtocolError, ErrCodeProtocolError)
	}
	return nil
}

// After peer GOAWAY, only previously opened requests within its cutoff survive.
func (c *Conn) refuseRequests(last uint32) error {
	for i := range c.streams {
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
	c.streams[i].resetPending = false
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

// Errors on absent streams enqueue resets by ID. Withdraw any such reset,
// including a borrowed one, and preserve the order of other controls.
func (c *Conn) withdrawQueuedReset(id uint32) {
	if c.out.live && c.out.kind == outControl && !c.out.accepted && binary.BigEndian.Uint32(c.output[5:9]) == id {
		c.out.withdrawn = true
	}
	kept := 0
	for n := range c.controlN {
		src := (c.controlHead + n) % len(c.controls)
		if binary.BigEndian.Uint32(c.controls[src].data[5:9]) == id {
			continue
		}
		if kept != n {
			c.controls[(c.controlHead+kept)%len(c.controls)] = c.controls[src]
		}
		kept++
	}
	c.controlN = kept
}

// Encoding the private HEADERS advanced the dynamic table. Synchronize
// both peers at the next field block without changing the borrowed bytes.
func (c *Conn) withdrawFieldBlock() {
	limit := c.encoder.dynTable.maxSize
	c.encoder.SetMaxTableSize(0)
	c.encoder.SetMaxTableSize(limit)
	c.barrier = -1
	c.out.withdrawn = true
}

func (c *Conn) idle(id uint32) bool {
	if id&1 == 0 {
		return true
	}
	if c.role == ClientRole {
		return id > c.lastLocalOpened
	}
	return id > c.lastPeer
}

func (c *Conn) streamError(id, code uint32) error {
	if c.outputEnded {
		return c.missingOutput()
	}
	i := c.find(id)
	if i >= 0 {
		c.resetStream(i, code, true)
		return nil
	}
	var payload [4]byte
	binary.BigEndian.PutUint32(payload[:], code)
	return c.queueControl(FrameRSTStream, 0, id, payload[:])
}

func (c *Conn) receiveSettings(f Frame) error {
	if f.StreamID != 0 {
		return c.fail(ErrProtocolError, ErrCodeProtocolError)
	}
	if f.HasFlag(FlagACK) {
		if len(f.Payload) != 0 {
			return c.fail(ErrSettingsACKNotEmpty, ErrCodeFrameSizeError)
		}
		if !c.settingsOutstanding {
			return c.fail(ErrProtocolError, ErrCodeProtocolError)
		}
		delta := int32(c.opts.InitialWindow) - c.initialRecvWindow()
		for i := range c.streams {
			if c.streams[i].used {
				c.streams[i].stream.RecvWindow.size += delta
			}
		}
		c.settingsOutstanding = false
		return nil
	}
	if len(f.Payload)%6 != 0 {
		return c.fail(ErrInvalidSettingsLen, ErrCodeFrameSizeError)
	}
	previousLimit := c.peer.MaxConcurrentStreams
	for off := 0; off < len(f.Payload); off += 6 {
		s := Setting{binary.BigEndian.Uint16(f.Payload[off:]), binary.BigEndian.Uint32(f.Payload[off+2:])}
		if c.role == ClientRole && s.ID == SettingsEnablePush && s.Value != 0 {
			return c.fail(ErrProtocolError, ErrCodeProtocolError)
		}
		old := c.peer.InitialWindowSize
		if err := c.peer.ApplySettings([]Setting{s}); err != nil {
			code := ErrCodeProtocolError
			if err == ErrFlowControlError {
				code = ErrCodeFlowControlError
			}
			return c.fail(err, code)
		}
		if s.ID == SettingsInitialWindowSize {
			delta := int64(s.Value) - int64(old)
			for i := range c.streams {
				s := &c.streams[i]
				if !s.used || s.localEnded || s.reset {
					continue
				}
				w := &s.stream.SendWindow
				next := int64(w.size) + delta
				if next > 0x7fffffff || next < -0x80000000 {
					return c.fail(ErrFlowControlOverflow, ErrCodeFlowControlError)
				}
				w.size = int32(next)
			}
		}
		if s.ID == SettingsHeaderTableSize {
			c.encoder.SetMaxTableSize(min(s.Value, uint32(4096)))
		}
	}
	// Only the current privately prepared first HEADERS can lose its
	// admission. Queued commands see the new limit at selection.
	if c.role == ClientRole && c.barrier >= 0 && c.peer.MaxConcurrentStreams < previousLimit {
		s := &c.streams[c.commands[c.barrier].stream]
		if !s.localOpened && c.atPeerStreamLimit(true) {
			c.withdrawFieldBlock()
			s.resetPending = false // A parked opening was never visible to the peer.
		}
	}
	return c.queueControl(FrameSettings, FlagACK, 0, nil)
}

func (c *Conn) receiveWindow(f Frame) error {
	n, err := ParseWindowUpdate(f)
	if err == ErrInvalidWindowUpdateLen {
		return c.fail(err, ErrCodeFrameSizeError)
	}
	if f.StreamID == 0 {
		if err != nil {
			return c.fail(err, ErrCodeProtocolError)
		}
		if int64(c.sendWindow)+int64(n) > 0x7fffffff {
			return c.fail(ErrFlowControlOverflow, ErrCodeFlowControlError)
		}
		c.sendWindow += int32(n)
	} else {
		i := c.find(f.StreamID)
		if i < 0 {
			if c.idle(f.StreamID) {
				return c.fail(ErrProtocolError, ErrCodeProtocolError)
			}
			return nil
		}
		if c.streams[i].stream.State == StreamClosed && c.streams[i].commandTail == 0 {
			return nil
		}
		if err != nil {
			return c.streamError(f.StreamID, ErrCodeProtocolError)
		}
		if c.role == ClientRole && !c.streams[i].localOpened {
			return c.fail(ErrProtocolError, ErrCodeProtocolError)
		}
		if c.streams[i].localEnded || c.streams[i].reset {
			return nil
		}
		if e := c.streams[i].stream.SendWindow.Update(int32(n)); e != nil {
			return c.streamError(f.StreamID, ErrCodeFlowControlError)
		}
	}
	c.wake()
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
		fragment = p.Fragment
		c.blockStream, c.blockEnd, c.recvBlock = f.StreamID, f.HasFlag(FlagEndStream), c.recvBlock[:0]
	} else {
		if !c.blockOpen {
			return c.fail(ErrFieldBlockNotOpen, ErrCodeProtocolError)
		}
		fragment = f.Payload
	}
	if len(fragment) > cap(c.recvBlock)-len(c.recvBlock) {
		return c.fail(ErrCapacity, ErrCodeEnhanceYourCalm)
	}
	c.recvBlock = append(c.recvBlock, fragment...)
	c.blockOpen = !f.HasFlag(FlagEndHeaders)
	if c.blockOpen {
		return nil
	}
	var err error
	c.headers, c.headerStorage, err = c.decoder.decode(c.recvBlock, c.headers, c.headerStorage)
	if err != nil {
		code := ErrCodeCompressionError
		if err == ErrCapacity {
			code = ErrCodeEnhanceYourCalm
		}
		return c.fail(err, code)
	}
	headerListBytes := len(c.headerStorage) + 32*len(c.headers)
	if headerListBytes > c.opts.HeaderBytes {
		return c.fail(ErrCapacity, ErrCodeEnhanceYourCalm)
	}
	i := c.find(f.StreamID)
	if i < 0 {
		if c.role == ClientRole {
			if c.idle(f.StreamID) {
				return c.fail(ErrProtocolError, ErrCodeProtocolError)
			}
			return nil
		}
		if f.StreamID&1 == 0 {
			return c.fail(ErrProtocolError, ErrCodeProtocolError)
		}
		if f.StreamID <= c.lastPeer {
			return nil
		}
		c.lastPeer = f.StreamID
		if c.phase == ConnDraining {
			return c.streamError(f.StreamID, ErrCodeRefusedStream)
		}
		i = c.allocateStream(f.StreamID)
		if i < 0 {
			return c.streamError(f.StreamID, ErrCodeRefusedStream)
		}
		c.lastAdmittedPeer = f.StreamID
	}
	s := &c.streams[i]
	if s.reset || s.stream.State == StreamClosed && s.commandTail == 0 {
		return nil
	}
	if c.role == ClientRole && !s.localOpened {
		return c.fail(ErrProtocolError, ErrCodeProtocolError)
	}
	if s.stream.Mode == StreamModeTunnel {
		return c.streamError(f.StreamID, ErrCodeProtocolError)
	}
	if s.remoteHeaders {
		if !c.blockEnd || c.role == ClientRole && s.noResponseTrailers || validateTrailingHeaders(c.headers) != nil {
			return c.streamError(f.StreamID, ErrCodeProtocolError)
		}
	} else if c.role == ServerRole {
		method, length, err := validateRequest(c.headers, c.opts.EnableConnect, ServerRole)
		if err != nil {
			return c.streamError(f.StreamID, ErrCodeProtocolError)
		}
		s.connect = method == "CONNECT"
		s.head = method == "HEAD"
		s.remoteLength = length
		s.remoteHeaders = true
	} else {
		status, length, err := s.validateResponse(c.headers, ClientRole)
		if err != nil || status < 200 && c.blockEnd {
			return c.streamError(f.StreamID, ErrCodeProtocolError)
		}
		if status >= 200 {
			s.remoteHeaders = true
			s.noResponseTrailers = responseForbidsTrailers(status)
			s.remoteLength = length
			if s.connect && status < 300 {
				s.stream.Mode = StreamModeTunnel
			}
		}
	}
	if c.blockEnd && s.remoteLength >= 0 && s.received != s.remoteLength {
		return c.streamError(f.StreamID, ErrCodeProtocolError)
	}
	if err := s.stream.RecvHeaders(c.blockEnd); err != nil {
		return c.streamError(f.StreamID, ErrCodeStreamClosed)
	}
	stream := c.ref(i)
	if err := c.check(stream, ReceiveHeadersFrontier, c.headers, nil); err != nil {
		return stream.Reset(ErrCodeCancel)
	}
	if c.opts.OnHeaders != nil {
		c.pinStream(s)
		c.opts.OnHeaders(stream, c.headers, c.blockEnd)
		c.unpinStream(s)
	}
	c.reap(i)
	if !s.used && !c.Closed() {
		c.wake()
	}
	return nil
}

func (c *Conn) receiveData(f Frame) error {
	if f.StreamID == 0 {
		return c.fail(ErrProtocolError, ErrCodeProtocolError)
	}
	p, err := ParseDataPayload(f)
	if err != nil {
		return c.fail(err, ErrCodeProtocolError)
	}
	i := c.find(f.StreamID)
	if i < 0 && c.idle(f.StreamID) {
		return c.fail(ErrProtocolError, ErrCodeProtocolError)
	}
	credit := int32(len(f.Payload))
	if credit > c.recvWindow {
		return c.fail(ErrFlowControlExhaust, ErrCodeFlowControlError)
	}
	c.recvWindow -= credit
	if i < 0 {
		c.returnCredit(-1, credit)
		return nil
	}
	s := &c.streams[i]
	if !s.stream.canRecvData() {
		c.returnCredit(-1, credit)
		// A reset stream can still have a write awaiting transport release.
		if s.stream.State == StreamClosed && (s.reset || s.commandTail == 0) {
			return nil
		}
		return c.streamError(f.StreamID, ErrCodeStreamClosed)
	}
	if c.role == ClientRole && !s.localOpened {
		return c.fail(ErrProtocolError, ErrCodeProtocolError)
	}
	if !s.remoteHeaders {
		c.returnCredit(-1, credit)
		return c.streamError(f.StreamID, ErrCodeProtocolError)
	}
	if credit > 0 && credit > s.stream.RecvWindow.size {
		c.returnCredit(-1, credit)
		return c.streamError(f.StreamID, ErrCodeFlowControlError)
	}
	s.stream.RecvWindow.size -= credit
	s.received += int64(len(p.Data))
	end := f.HasFlag(FlagEndStream)
	if s.remoteLength >= 0 && (s.received > s.remoteLength || end && s.received != s.remoteLength) {
		c.returnCredit(i, credit)
		return c.streamError(f.StreamID, ErrCodeProtocolError)
	}
	if end {
		_ = s.stream.RecvEndStream()
	}
	stream := c.ref(i)
	if err := c.check(stream, ReceiveDataFrontier, nil, p.Data); err != nil {
		c.returnCredit(-1, credit)
		return stream.Reset(ErrCodeCancel)
	}
	c.borrow++
	c.borrowRetained = false
	if c.opts.OnData != nil {
		c.pinStream(s)
		chunk := DataChunk{
			conn: c, parent: c.generation, borrow: c.borrow,
			data: p.Data, credit: credit, stream: uint16(i),
		}
		c.opts.OnData(stream, chunk, end)
		c.unpinStream(s)
	}
	c.borrow++
	c.reap(i)
	if !c.borrowRetained {
		c.returnCredit(i, credit)
	} else if !s.used && !c.Closed() {
		// A retained final DATA frame holds credit after the stream slot is free.
		c.wake()
	}
	return nil
}

func (c *Conn) initialRecvWindow() int32 {
	if c.settingsOutstanding {
		return int32(max(65535, c.opts.InitialWindow))
	}
	return int32(c.opts.InitialWindow)
}
