// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import (
	"encoding/binary"

	"code.hybscloud.com/iox"
)

type outputState struct {
	live, accepted, withdrawn           bool
	generation                          uint64
	command, stream, n, offset, payload int
	kind, flags                         uint8
	final                               bool
	finishOnRelease                     bool
	credit                              int32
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

// Output is an immutable prepared wire fragment. Exactly one exists per core.
// Check Ready immediately before host admission, then call Accept. Feed exact
// local progress to Advance after the host no longer reads those bytes.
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
	return o.conn.output[x.offset:x.n:x.n]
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
			if !x.accepted && x.payload > 0 &&
				(c.sendWindow < int32(x.payload) || c.streams[x.stream].stream.SendWindow.size < int32(x.payload)) {
				return false, nil
			}
			data = cmd.data[cmd.pos:]
		}
		if err := c.check(c.ref(x.stream), ResumeFrontier, cmd.headers, data); err != nil {
			c.Abort(err)
			return false, err
		}
	}
	return true, nil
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
	c.barrier = -1
	x := &c.out
	if c.err != nil || c.settings || c.preface || c.goaway || c.controlN != 0 ||
		x.live && !x.accepted && !x.withdrawn && x.requiredOnWire() {
		c.missingOutput()
		return
	}
	for i := range c.streams {
		s := &c.streams[i]
		if !s.used {
			continue
		}
		if s.resetPending && !(x.live && x.accepted && x.kind == outReset && x.stream == i) {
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
	if x.kind == outStreamCredit && !x.accepted && !c.streams[x.stream].stream.canRecvData() {
		if c.err != nil {
			return true, c.err
		}
		return true, ErrStreamClosed
	}
	return false, nil
}

// Accept records host admission after a successful Ready check. It charges
// DATA send credit and exposes advertised receive credit, allowing peer replies
// before CQE observation. It neither completes the command nor releases storage.
func (o Output) Accept() error {
	x := o.lookup()
	if x == nil {
		return ErrStale
	}
	if !x.accepted && o.conn.outputEnded {
		return o.conn.outputError(x.command)
	}
	if withdrawn, err := o.conn.withdrawal(x); withdrawn {
		if err != nil {
			return err
		}
		return iox.ErrWouldBlock
	}
	if x.accepted {
		return nil
	}
	x.accepted = true
	if x.kind == outCommand {
		s := &o.conn.streams[x.stream]
		if o.conn.commands[x.command].kind == FrameData {
			o.conn.sendWindow -= int32(x.payload)
			s.stream.SendWindow.size -= int32(x.payload)
		} else {
			if o.conn.role == ClientRole && !s.localOpened && o.conn.commands[x.command].kind == FrameHeaders && s.stream.ID > o.conn.lastLocalOpened {
				o.conn.lastLocalOpened = s.stream.ID
			}
			s.localOpened = true
		}
		// The flag belongs to this frame, even when a command spans several.
		if x.flags&FlagEndStream != 0 {
			s.localEnded = true
		}
	}
	if x.kind == outConnCredit {
		o.conn.recvWindow += x.credit
	}
	if x.kind == outStreamCredit {
		o.conn.streams[x.stream].stream.RecvWindow.size += x.credit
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
			cmd.written += max(0, x.offset+n-9) - max(0, x.offset-9)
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
	saved := *x
	x.live = false
	switch saved.kind {
	case outCommand:
		cmd := &c.commands[saved.command]
		cmd.pos += saved.payload
		if saved.final {
			c.barrier = -1
			c.complete(saved.command, cmd.err)
		} else if c.outputEnded {
			c.complete(saved.command, c.outputError(saved.command))
		} else if cmd.err != nil && cmd.kind == FrameData {
			c.complete(saved.command, cmd.err)
		}
	case outReset:
		c.streams[saved.stream].resetPending = false
		c.reap(saved.stream)
	case outGoAway:
		if saved.final {
			c.Abort(c.err)
		}
	}
	if saved.stream >= 0 {
		c.reap(saved.stream)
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
	x := outputState{live: true, command: -1, stream: -1, generation: c.out.generation + 1}
	if x.generation == 0 {
		c.Abort(ErrClosed)
		return Output{}, ErrClosed
	}
	if c.barrier >= 0 {
		return c.prepareCommand(c.barrier, x)
	}
	switch {
	case c.preface:
		c.preface = false
		x.kind, x.n = outPreface, copy(c.output, ClientPreface)
	case c.settings:
		c.settings = false
		payload := c.output[9:9]
		put := func(id uint16, value uint32) {
			payload = binary.BigEndian.AppendUint16(payload, id)
			payload = binary.BigEndian.AppendUint32(payload, value)
		}
		put(SettingsHeaderTableSize, 4096)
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
	case c.controlN > 0:
		ctrl := &c.controls[c.controlHead]
		x.kind, x.n = outControl, copy(c.output, ctrl.data[:ctrl.n])
		c.controlHead = (c.controlHead + 1) % len(c.controls)
		c.controlN--
	case c.goaway && !c.unopenedRequests():
		c.goaway = false
		// Capture whether completing this GOAWAY closes the parent. A later
		// error can queue another GOAWAY while a graceful one is borrowed.
		x.final = c.err != nil
		binary.BigEndian.PutUint32(c.output[9:], c.lastAdmittedPeer)
		binary.BigEndian.PutUint32(c.output[13:], c.goawayCode)
		x.kind, x.n = outGoAway, EncodeFrame(c.output, FrameGoAway, 0, 0, c.output[9:17])
	case c.credit > 0:
		x.kind, x.credit = outConnCredit, c.credit
		c.credit = 0
		binary.BigEndian.PutUint32(c.output[9:], uint32(x.credit))
		x.n = EncodeFrame(c.output, FrameWindowUpdate, 0, 0, c.output[9:13])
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
		case outStreamCredit:
			s := &c.streams[slot]
			x.kind, x.stream, x.credit = outStreamCredit, slot, s.credit
			s.credit = 0
			binary.BigEndian.PutUint32(c.output[9:], uint32(x.credit))
			x.n = EncodeFrame(c.output, FrameWindowUpdate, 0, s.stream.ID, c.output[9:13])
		default:
			return Output{}, iox.ErrWouldBlock
		}
	}
	c.out = x
	return Output{c, c.generation, x.generation}, nil
}

// A stream control takes priority over every command. Among eligible command
// heads, the oldest admission wins regardless of stream or ticket slot reuse.
func (c *Conn) nextStreamOutput() (kind uint8, slot int) {
	candidate := -1
	limitChecked, openingBlocked := false, false
	for i := range c.streams {
		s := &c.streams[i]
		if !s.used {
			continue
		}
		if s.resetPending {
			return outReset, i
		}
		if s.credit > 0 && s.stream.canRecvData() {
			return outStreamCredit, i
		}
		if s.commandHead == 0 {
			continue
		}
		head := int(s.commandHead) - 1
		cmd := &c.commands[head]
		if cmd.kind == FrameData && cmd.pos < len(cmd.data) && (c.sendWindow <= 0 || s.stream.SendWindow.size <= 0) {
			continue
		}
		if c.role == ClientRole && cmd.kind == FrameHeaders && !s.localOpened {
			if !limitChecked {
				openingBlocked = c.atPeerStreamLimit(true)
				limitChecked = true
			}
			if openingBlocked {
				continue
			}
		}
		if candidate < 0 || cmd.order < c.commands[candidate].order {
			candidate = head
		}
	}
	if candidate >= 0 {
		return outCommand, candidate
	}
	return 0, -1
}

func (c *Conn) unopenedRequests() bool {
	if c.role != ClientRole {
		return false
	}
	for i := range c.streams {
		s := &c.streams[i]
		if s.used && !s.reset && !s.localOpened && s.commandTail != 0 {
			return true
		}
	}
	return false
}

func (c *Conn) prepareCommand(i int, x outputState) (Output, error) {
	cmd := &c.commands[i]
	x.kind, x.command, x.stream = outCommand, i, int(cmd.stream)
	payload := cmd.data
	typ := cmd.kind
	if cmd.kind == FrameHeaders {
		if c.barrier == i {
			typ = FrameContinuation
		} else {
			c.sendBlock = c.encoder.Encode(c.sendBlock[:0], cmd.headers)
			c.barrier = i
		}
		payload = c.sendBlock
	}
	n := min(len(payload)-cmd.pos, len(c.output)-9, int(c.peer.MaxFrameSize))
	if cmd.kind == FrameData && n > 0 {
		n = min(n, int(c.sendWindow), int(c.streams[cmd.stream].stream.SendWindow.size))
	}
	if n < 0 {
		return Output{}, iox.ErrWouldBlock
	}
	x.payload, x.final = n, cmd.pos+n == len(payload)
	if cmd.end && (typ == FrameHeaders || typ == FrameData && x.final) {
		x.flags |= FlagEndStream
	}
	if cmd.kind == FrameHeaders && x.final {
		x.flags |= FlagEndHeaders
	}
	x.n = EncodeFrame(c.output, typ, x.flags, c.streams[cmd.stream].stream.ID, payload[cmd.pos:cmd.pos+n])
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
	c.wake()
	return nil
}
