// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import (
	"encoding/binary"
	"math/bits"

	"code.hybscloud.com/iox"
)

type outputState struct {
	live, accepted, withdrawn         bool
	idle                              bool // the last empty output search is still valid
	generation                        uint64
	command, stream, start, n, offset int
	kind, flags                       uint8
	final                             bool
	finishOnRelease                   bool
	credit                            int32
}

const (
	outPreface uint8 = iota + 1
	outSettings
	outControl
	outGoAway
	outReset
	outConnCredit
	outStreamCredit
	outCommand
)

const (
	connectionFirst uint8 = iota
	resetFirst
	streamFirst
	commandFirst
)

// Output is an immutable prepared wire fragment. Exactly one exists per core.
// Check Ready immediately before host admission, then call Accept or
// AcceptAfterInput. Feed exact local progress to Advance after the host
// no longer reads those bytes.
type Output struct {
	conn               *Conn
	parent, generation uint64
}

func (o Output) lookup() *outputState {
	if o.conn == nil || o.parent != o.conn.generation || !o.conn.out.live || o.generation != o.conn.out.generation {
		return nil
	}
	return &o.conn.out
}

// Bytes borrows the unconsumed suffix until Advance or Discard.
func (o Output) Bytes() []byte {
	x := o.lookup()
	if x == nil {
		return nil
	}
	end := x.start + x.n
	return o.conn.output[x.start+x.offset : end : end]
}

// Ready checks whether the transport may admit the prepared bytes. It checks
// protocol eligibility before calling the resume guard. Insufficient DATA
// credit or a reduced peer stream limit can return false and nil. A stream
// reset or connection failure reports its error for withdrawn output.
// A started field block retains its obligation through the final CONTINUATION
// while the connection can write.
// After peer END_STREAM, an unaccepted stream WINDOW_UPDATE reports [ErrStreamClosed].
func (o Output) Ready() (bool, error) {
	x := o.lookup()
	if x == nil {
		return false, ErrStale
	}
	c := o.conn
	if c.Closed() || c.outputEnded {
		return false, c.outputError(x.command)
	}
	if withdrawn, err := c.withdrawal(x); withdrawn {
		return false, err
	}
	if x.kind == outCommand {
		cmd := &c.commands[x.command]
		var data []byte
		if cmd.kind == FrameData {
			if !x.accepted && !c.dataReady(x) {
				return false, nil
			}
			data = c.commandStorage(x.command)[cmd.pos:cmd.size]
		}
		if err := c.check(c.ref(x.stream), ResumeFrontier, cmd.headers, data); err != nil {
			c.Abort(err)
			return false, err
		}
	}
	return true, nil
}

func (c *Conn) dataReady(x *outputState) bool {
	s := &c.streams[x.stream]
	n := int32(x.n - frameHeaderSize)
	if n == 0 {
		return s.allowsEmptyData(x.flags&FlagEndStream != 0)
	}
	return c.sendWindow >= n && s.stream.SendWindow.size >= n
}

func (c *Conn) closeError() error {
	if err := c.Err(); err != nil {
		return err
	}
	return ErrClosed
}

func (c *Conn) outputError(command int) error {
	if c.outputEnded && command >= 0 && c.commands[command].err != nil {
		return c.commands[command].err
	}
	return c.closeError()
}

// OutputEnd reports a permanent end of transport writes. It closes command
// admission and settles queued writes. The owner must still Discard an
// unaccepted Output or Advance an accepted one after the host releases it.
// Peer input and retained DATA remain available. An outstanding mandatory
// protocol response that cannot reach the wire ends the connection.
func (c *Conn) OutputEnd() {
	if c.outputEnded {
		return
	}
	c.outputEnded = true
	if c.Closed() {
		return
	}
	c.barrier = 0
	x := &c.out
	if c.err != nil || c.settings == settingsQueued || c.preface || c.goaway || c.controlN != 0 ||
		x.live && !x.accepted && !x.withdrawn && x.requiredOnWire() {
		c.missingOutput()
		return
	}
	for i := range c.streams {
		s := &c.streams[i]
		if !s.used {
			continue
		}
		if c.resets.Has(i) && !(x.live && x.accepted && x.kind == outReset && x.stream == i) {
			c.missingOutput()
			return
		}
		if c.role == ClientRole && !s.localOpened {
			// The peer cannot reply to a request whose opening was never sent.
			s.stream.Reset()
			c.reap(i)
		}
		for link := s.commandHead; link != 0; {
			j := int(link) - 1
			link = c.commands[j].next // OnComplete can return this ticket or reset the stream.
			if !x.live || x.command != j {
				c.complete(j, c.outputError(j))
			}
		}
	}
	c.wake()
}

func (x *outputState) requiredOnWire() bool {
	return x.kind == outPreface || x.kind == outSettings || x.kind == outControl || x.kind == outReset || x.kind == outGoAway
}

// Closing for an unsendable protocol reply preserves the host's result for
// an already accepted final application frame on the same transport.
func (c *Conn) missingOutput() error {
	x := &c.out
	if c.err == nil && x.live && x.accepted && x.kind == outCommand && x.final {
		x.finishOnRelease = true
	}
	err := c.closeError()
	c.Abort(err)
	return err
}

func (c *Conn) withdrawal(x *outputState) (bool, error) {
	if x.withdrawn {
		if x.kind != outCommand || c.streams[x.stream].reset {
			return true, ErrStreamReset
		}
		return true, c.commands[x.command].err // nil for an opening parked by SETTINGS
	}
	// Abort ends every receive direction without rewriting the stream slots.
	if x.kind == outStreamCredit && !x.accepted && (c.abortNext != 0 || !c.streams[x.stream].stream.canRecvData()) {
		if c.err != nil {
			return true, c.err
		}
		return true, ErrStreamClosed
	}
	return false, nil
}

// Accept records host admission after a successful Ready check. It charges
// DATA send credit and makes advertised credit available to later frames
// before write completion. The command and its storage remain outstanding.
// Use [Output.AcceptAfterInput] if the host has queued unread peer bytes.
func (o Output) Accept() error {
	return o.AcceptAfterInput(0)
}

// AcceptAfterInput records the same admission as [Output.Accept] with queued
// peer input. pending is the number of bytes already received by the host
// but not yet consumed by [Conn.Input]. Supply those bytes first, in order.
//
// Only frames starting after that prefix can use or acknowledge local
// SETTINGS or spend a newly admitted WINDOW_UPDATE. For Extended CONNECT,
// the opening HEADERS determines eligibility across the whole field block.
// On the first HEADERS of a client request, frames starting in that prefix
// are checked against the streams opened before this request. The next
// opening waits for the prefix to be consumed. Further arrivals do not
// extend the wait.
func (o Output) AcceptAfterInput(pending int) error {
	x := o.lookup()
	if x == nil {
		return ErrStale
	}
	c := o.conn
	if !x.accepted && c.outputEnded {
		return c.outputError(x.command)
	}
	if withdrawn, err := c.withdrawal(x); withdrawn {
		if err != nil {
			return err
		}
		return iox.ErrWouldBlock
	}
	if x.accepted {
		return nil
	}
	x.accepted = true
	if x.kind == outControl && c.output[3] == FramePing {
		c.pingRun = min(c.pingRun+1, controlCapacity)
	} else {
		c.pingRun = 0
	}
	switch x.kind {
	case outSettings:
		c.settings = settingsAdmitted
		// The distance advances by whole frames. Exclude any client
		// preface bytes still waiting in the host's input queue.
		if c.role == ServerRole {
			pending -= min(pending, len(ClientPreface)-int(c.prefaceN))
		}
		c.beforeSettings = uint(c.inputN) + uint(pending)
	case outCommand:
		c.turn = connectionFirst
		s := &c.streams[x.stream]
		if c.commands[x.command].kind == FrameData {
			demand := int32(x.n - frameHeaderSize)
			c.sendWindow -= demand
			s.stream.SendWindow.size -= demand
		} else {
			if c.role == ClientRole && !s.localOpened && c.commands[x.command].kind == FrameHeaders && s.stream.ID > c.lastLocalOpened {
				c.queuedRequests--
				c.openRequests++
				c.priorOpened = c.lastLocalOpened
				c.earlierInput = pending
				c.lastLocalOpened = s.stream.ID
			}
			s.localOpened = true
		}
		// The flag belongs to this frame, even when a command spans several.
		if x.flags&FlagEndStream != 0 {
			s.localEnded = true
		}
	case outReset:
		c.streams[x.stream].withdrawOnEnd = false
		c.nextReset = uint16(x.stream + 1)
		c.turn = streamFirst
	case outConnCredit:
		// Skip empty turns at admission. Later resets and loan returns
		// must not inherit priority from a connection-only grant.
		switch {
		case c.resetSlots != 0:
			c.turn = resetFirst
		case !c.credits.IsEmpty():
			c.turn = streamFirst
		default:
			c.turn = commandFirst
		}
		if pending == 0 && c.inputN == 0 {
			c.recvWindow += x.credit
		} else {
			c.deferCredit(x, pending)
		}
	case outStreamCredit:
		c.turn = commandFirst
		c.nextCredit = uint16(x.stream + 1)
		if pending == 0 && c.inputN == 0 {
			c.streams[x.stream].stream.RecvWindow.size += x.credit
		} else {
			c.deferCredit(x, pending)
		}
	}
	return nil
}

// Advance records n newly confirmed wire bytes, including HTTP/2 framing,
// after the host releases its borrow. While transport output is open, when err is nil
// or matches [iox.ErrWouldBlock], Advance returns [iox.ErrWouldBlock] if a
// suffix remains in [Output.Bytes] and nil when this output is complete.
// After [Conn.OutputEnd], a partial frame records its last prefix and returns
// the write's terminal error. A fully confirmed frame returns nil while the
// parent is live. A terminal host error records n before closing the connection. Use
// [Ticket.Observe] to check completion of a command that spans several outputs.
func (o Output) Advance(n int, err error) error {
	x := o.lookup()
	if x == nil {
		return ErrStale
	}
	if n < 0 || n > x.n-x.offset {
		return ErrInvalidTransition
	}
	if n > 0 && !x.accepted {
		if e := o.Accept(); e != nil {
			return e
		}
	}
	c := o.conn
	if x.kind == outCommand {
		cmd := &c.commands[x.command]
		cmd.wireWritten += n
		if cmd.kind == FrameData {
			cmd.written += uint32(max(0, x.offset+n-9) - max(0, x.offset-9))
		}
	}
	x.offset += n
	if err != nil && iox.IsWouldBlock(err) {
		err = nil
	}
	if err != nil || c.Closed() {
		if err == nil && x.finishOnRelease && x.offset == x.n {
			x.live = false
			c.complete(x.command, c.commands[x.command].err)
			c.wake()
			return nil
		}
		if err == nil {
			err = c.outputError(x.command)
		}
		ci := x.command
		kind := x.kind
		x.live = false
		// A completion observer may submit new work or abort the parent.
		c.Revoke(err)
		if kind == outCommand {
			c.complete(ci, err)
		}
		c.Abort(err)
		c.wake()
		return err
	}
	if x.offset != x.n {
		if c.outputEnded {
			x.live = false
			cause := c.outputError(x.command)
			if x.kind == outCommand {
				c.complete(x.command, cause)
			} else if x.requiredOnWire() {
				c.Abort(cause)
			} else if x.stream >= 0 {
				c.reap(x.stream)
			}
			c.wake()
			return cause
		}
		return iox.ErrWouldBlock
	}
	x.live = false
	switch x.kind {
	case outCommand:
		// complete reaps the stream before exposing the ticket to callbacks.
		cmd := &c.commands[x.command]
		cmd.pos += x.n - frameHeaderSize
		if x.final {
			c.barrier = 0
			c.complete(x.command, cmd.err)
		} else if c.outputEnded {
			c.complete(x.command, c.outputError(x.command))
		} else if cmd.err != nil && cmd.kind == FrameData {
			c.complete(x.command, cmd.err)
		}
	case outReset:
		c.clearReset(x.stream)
		c.reap(x.stream)
	case outStreamCredit:
		c.reap(x.stream)
	case outGoAway:
		if x.final {
			c.Abort(c.err)
		}
	}
	c.wake()
	return nil
}

// Discard retracts unadmitted output after [Output.Ready] returned false.
// A blocked DATA frame or parked opening returns to its command so other
// output can proceed. A readiness error settles the affected command.
// After [Output.Accept], Discard returns [ErrInvalidTransition] while the
// output is live, even if no bytes have been written. Use [Output.Advance]
// after host release.
func (o Output) Discard() error {
	x := o.lookup()
	if x == nil {
		return ErrStale
	}
	if x.accepted {
		return ErrInvalidTransition
	}
	c := o.conn
	ready, reason := o.Ready()
	if ready {
		return ErrInvalidTransition
	}
	x.live = false
	if x.kind == outCommand && reason != nil {
		c.complete(x.command, reason)
	} else if x.stream >= 0 {
		c.reap(x.stream)
	}
	c.wake()
	return nil
}

// NextOutput prepares at most one frame in provisioned storage, or returns
// ErrWouldBlock when input, peer credit or application work is required.
// Repeated calls while output is outstanding return the same capability.
// Once that borrow ends, [Conn.OutputEnd] makes further calls return ErrClosed.
func (c *Conn) NextOutput() (Output, error) {
	if c.out.live {
		return Output{c, c.generation, c.out.generation}, nil
	}
	if !c.started || c.Closed() || c.outputEnded {
		return Output{}, ErrClosed
	}
	if c.out.idle {
		return Output{}, iox.ErrWouldBlock
	}
	x := outputState{live: true, command: -1, stream: -1, generation: c.out.generation + 1}
	if x.generation == 0 {
		c.Abort(ErrClosed)
		return Output{}, ErrClosed
	}
	if c.barrier != 0 {
		return c.prepareCommand(int(c.barrier)-1, x)
	}
	switch {
	case c.preface:
		c.preface = false
		x.kind, x.n = outPreface, copy(c.output, ClientPreface)
	case c.settings == settingsQueued:
		payload := c.output[9:9]
		put := func(id uint16, value uint32) {
			payload = binary.BigEndian.AppendUint16(payload, id)
			payload = binary.BigEndian.AppendUint32(payload, value)
		}
		put(SettingsHeaderTableSize, tableBytes)
		if c.role == ClientRole {
			put(SettingsEnablePush, 0)
		}
		put(SettingsMaxConcurrentStreams, uint32(c.opts.Streams))
		put(SettingsInitialWindowSize, uint32(c.opts.InitialWindow))
		put(SettingsMaxFrameSize, uint32(c.opts.MaxFrameSize))
		put(SettingsMaxHeaderListSize, uint32(c.opts.HeaderBytes))
		if c.role == ServerRole && c.opts.EnableConnect {
			put(SettingsEnableConnectProtocol, 1)
		}
		x.kind, x.n = outSettings, EncodeFrame(c.output, FrameSettings, 0, 0, payload)
	case c.controlN > 0 && c.controlFirst():
		c.prepareControl(&x)
	case c.goaway && c.queuedRequests == 0:
		c.goaway = false
		// Capture whether completing this GOAWAY closes the parent. A later
		// error can queue another GOAWAY while a graceful one is borrowed.
		x.final = c.err != nil
		binary.BigEndian.PutUint32(c.output[9:], c.lastAdmittedPeer)
		binary.BigEndian.PutUint32(c.output[13:], c.goawayCode)
		x.kind, x.n = outGoAway, EncodeFrame(c.output, FrameGoAway, 0, 0, c.output[9:17])
	default:
		kind, slot := c.nextStreamOutput()
		switch kind {
		case outCommand:
			return c.prepareCommand(slot, x)
		case outReset:
			s := &c.streams[slot]
			x.kind, x.stream = outReset, slot
			binary.BigEndian.PutUint32(c.output[9:], s.resetCode)
			x.n = EncodeFrame(c.output, FrameRSTStream, 0, s.stream.ID, c.output[9:13])
		case outConnCredit, outStreamCredit:
			var id uint32
			x.kind, x.stream = kind, slot
			if kind == outConnCredit {
				x.credit, c.credit = c.credit, 0
			} else {
				s := &c.streams[slot]
				x.credit, id = c.takeCredit(slot), s.stream.ID
			}
			binary.BigEndian.PutUint32(c.output[9:], uint32(x.credit))
			x.n = EncodeFrame(c.output, FrameWindowUpdate, 0, id, c.output[9:13])
		default:
			c.pingRun = 0
			if c.controlN == 0 {
				c.out.idle = true
				return Output{}, iox.ErrWouldBlock
			}
			c.prepareControl(&x)
		}
	}
	c.out = x
	return Output{c, c.generation, x.generation}, nil
}

// After a queue's worth of PING replies, offer one turn to other work.
// Keep the FIFO first if it needs space, carries a SETTINGS acknowledgment
// or reset, or must drain before the final GOAWAY.
func (c *Conn) controlFirst() bool {
	return c.pingRun < controlCapacity || c.controlN == len(c.controls) ||
		c.controlN != int(c.queuedPings) || c.err != nil
}

func (c *Conn) prepareControl(x *outputState) {
	ctrl := &c.controls[c.controlHead]
	x.kind, x.n = outControl, copy(c.output, ctrl.data[:ctrl.n])
	c.controlHead = (c.controlHead + 1) % len(c.controls)
	c.controlN--
	if ctrl.data[3] == FramePing {
		c.queuedPings--
	}
}

// A stream head needs at most one shared permission. Keep a lower
// bound on the admission order for each group, independent of whether
// the connection currently has credit or room for another stream.
type commandGate uint8

const (
	immediate commandGate = iota
	needWindow
	needOpening
	noCommand
)

// An empty END_STREAM is always permitted by flow control. Other empty
// DATA can use an exhausted window unless a reduction put it in debt.
func (s *streamSlot) allowsEmptyData(end bool) bool {
	return end || !s.sendDebt
}

func (c *Conn) headGate(s *streamSlot) commandGate {
	if s.commandHead == 0 {
		return noCommand
	}
	cmd := &c.commands[s.commandHead-1]
	if cmd.kind == FrameData {
		if cmd.pos < cmd.size {
			if s.stream.SendWindow.size <= 0 {
				return noCommand
			}
			return needWindow
		}
		if !s.allowsEmptyData(cmd.end) {
			return noCommand
		}
	}
	if cmd.kind == FrameHeaders && !s.localOpened && c.role == ClientRole {
		return needOpening
	}
	return immediate
}

func (c *Conn) older(a, b uint16) uint16 {
	if b != 0 && (a == 0 || c.commands[b-1].order < c.commands[a-1].order) {
		return b
	}
	return a
}

func (c *Conn) firstCommand(opening bool) uint16 {
	first := c.commandCursor[immediate]
	if c.sendWindow > 0 {
		first = c.older(first, c.commandCursor[needWindow])
	}
	if opening {
		first = c.older(first, c.commandCursor[needOpening])
	}
	return first
}

// Select a class before looking up its stream. In cyclic order the
// command turn follows all earlier classes and precedes every wrap.
func (c *Conn) nextStreamOutput() (kind uint8, slot int) {
	space := c.grantCount < len(c.grants)
	connection := space && c.credit > 0
	if connection && c.turn == connectionFirst {
		return outConnCredit, -1
	}
	if c.resetSlots != 0 && c.turn <= resetFirst {
		return outReset, c.resets.FirstFrom(int(c.nextReset))
	}
	stream := space && !c.credits.IsEmpty()
	if stream && c.turn <= streamFirst {
		return outStreamCredit, c.credits.FirstFrom(int(c.nextCredit))
	}
	if head := c.nextCommand(); head >= 0 {
		return outCommand, head
	}
	if connection {
		return outConnCredit, -1
	}
	if c.resetSlots != 0 {
		return outReset, c.resets.FirstFrom(int(c.nextReset))
	}
	if stream {
		return outStreamCredit, c.credits.FirstFrom(int(c.nextCredit))
	}
	c.turn = connectionFirst
	return 0, -1
}

func (c *Conn) nextCommand() int {
	if c.newest == 0 {
		return -1
	}
	opening := c.role == ClientRole && c.earlierInput == 0 && c.clientOpenings() < c.peer.MaxConcurrentStreams
	first := c.firstCommand(opening)
	if first == 0 {
		return -1
	}
	// A completed cursor moves to its chronological successor. That
	// command may belong to another class or still be behind a sibling.
	i := int(c.commands[first-1].stream)
	s := &c.streams[i]
	if s.commandHead == first && (c.resetSlots == 0 || !c.resets.Has(i)) {
		gate := c.headGate(s)
		if gate == immediate || gate == needWindow && c.sendWindow > 0 || gate == needOpening && opening {
			return int(first) - 1
		}
	}

	// Repair all three bounds in one pass across marked stream heads.
	c.commandCursor = [noCommand]uint16{}
	for base, word := range c.candidates.Words {
		for ; word != 0; word &= word - 1 {
			i := base + bits.TrailingZeros64(word)
			if c.resetSlots != 0 && c.resets.Has(i) {
				continue
			}
			s := &c.streams[i]
			gate := c.headGate(s)
			if gate == noCommand {
				c.candidates.Remove(i)
				continue
			}
			c.commandCursor[gate] = c.older(c.commandCursor[gate], s.commandHead)
		}
	}
	return int(c.firstCommand(opening)) - 1
}

func (c *Conn) prepareCommand(i int, x outputState) (Output, error) {
	cmd := &c.commands[i]
	x.kind, x.command, x.stream = outCommand, i, int(cmd.stream)
	typ := cmd.kind
	x.start = cmd.pos
	if cmd.kind == FrameHeaders {
		if c.barrier == uint16(i+1) {
			typ = FrameContinuation
		} else {
			block := c.encoder.Encode(c.output[:frameHeaderSize:c.blockSize], cmd.headers)
			cmd.size = len(block) - frameHeaderSize
			c.barrier = uint16(i + 1)
		}
	} else {
		x.start += c.commandStart(i)
	}
	// pos advances only after release of the whole frame. The next
	// header fits immediately before the first remaining payload byte,
	// even when the previous frame carried less than nine bytes.
	remaining := cmd.size - cmd.pos
	n := min(remaining, DefaultMaxFrameSize, int(c.peer.MaxFrameSize))
	if cmd.kind == FrameData && n > 0 {
		n = min(n, int(c.sendWindow), int(c.streams[cmd.stream].stream.SendWindow.size))
	}
	if n < 0 {
		return Output{}, iox.ErrWouldBlock
	}
	x.final = n == remaining
	if cmd.end && (typ == FrameHeaders || typ == FrameData && x.final) {
		x.flags |= FlagEndStream
	}
	if cmd.kind == FrameHeaders && x.final {
		x.flags |= FlagEndHeaders
	}
	x.n = encodeFrameHeader(c.output[x.start:], typ, x.flags, c.streams[cmd.stream].stream.ID, n)
	c.out = x
	return Output{c, c.generation, x.generation}, nil
}

func (c *Conn) queueControl(typ, flags uint8, stream uint32, payload []byte) error {
	if c.outputEnded {
		return c.missingOutput()
	}
	if c.controlN == len(c.controls) {
		c.Abort(ErrCapacity)
		return ErrCapacity
	}
	x := &c.controls[(c.controlHead+c.controlN)%len(c.controls)]
	x.n = EncodeFrame(x.data[:], typ, flags, stream, payload)
	c.controlN++
	if typ == FramePing {
		c.queuedPings++
	}
	c.wake()
	return nil
}
