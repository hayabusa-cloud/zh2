// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import (
	"errors"
	"time"

	"code.hybscloud.com/zh2/internal/closecause"
)

// Role fixes a connection's wire role for its lifetime. Server push is disabled.
type Role uint8

const (
	ServerRole Role = iota
	ClientRole
)

var (
	ErrOptions  = errors.New("zh2: invalid options")
	ErrCapacity = errors.New("zh2: configured capacity exceeded")
	ErrClosed   = errors.New("zh2: connection closed")
	ErrStale    = errors.New("zh2: stale capability")
	ErrDraining = errors.New("zh2: connection draining")
	ErrDeadline = errors.New("zh2: drain deadline expired")
	ErrRole     = errors.New("zh2: operation unavailable for this role")
	ErrHeaders  = errors.New("zh2: malformed field section")
)

// Options provisions a connection before use. Zero sizes select bounded
// defaults. Callbacks are synchronous on the caller's serialized owner. They
// may issue stream commands, Drain or Abort, but must not reenter lifecycle,
// input or output service (Start, Reuse, Input, NextOutput, Accept, Advance).
// Header strings and slices are borrowed until OnHeaders returns. OnData may
// explicitly Retain its chunk. Wake requests service from the binding; it must
// not call back into the core. No method sleeps, polls or starts a goroutine.
type Options struct {
	Streams, Commands, CommandBytes             int
	HeaderFields, HeaderBytes, HeaderBlockBytes int
	MaxFrameSize, InitialWindow, Loans          int
	EnableConnect                               bool // advertise and accept Extended CONNECT in the server role
	Check                                       func(Event) error
	OnReady                                     func(*Conn)
	OnHeaders                                   func(StreamRef, []Header, bool)
	OnData                                      func(StreamRef, DataChunk, bool)
	OnReset                                     func(StreamRef, uint32)
	OnComplete                                  func(Ticket)
	OnClose                                     func(*Conn, error)
	Wake                                        func()
}

// Frontier identifies the operation that Options.Check is being asked to allow.
// Checks run synchronously and must have no side effects or calls back into the core.
type Frontier uint8

const (
	RequestFrontier Frontier = iota
	SendHeadersFrontier
	SendDataFrontier
	ReceiveHeadersFrontier
	ReceiveDataFrontier
	ResumeFrontier
)

// Event borrows Headers and Data for read-only inspection during one guard
// call. Stream is zero at client request admission. At other frontiers it
// identifies the exact stream incarnation.
// A denied command has no effect. Denied delivery calls [StreamRef.Reset]
// with [ErrCodeCancel]. Denied resume aborts the connection if retracting
// output could break wire framing.
type Event struct {
	Connection *Conn
	Stream     StreamRef
	Frontier   Frontier
	Headers    []Header
	Data       []byte
}

func (c *Conn) check(s StreamRef, f Frontier, headers []Header, data []byte) error {
	if c.opts.Check == nil {
		return nil
	}
	return c.opts.Check(Event{c, s, f, headers, data})
}

type control struct {
	data [32]byte
	n    int
}

// Conn is a bounded client or server HTTP/2 engine. NewConn allocates all
// execution storage. Serialize calls on the connection and on handles obtained from it.
// Start follows transport establishment; protocol readiness is reported by
// OnReady. Input and output are independent of sockets and Runtime.
type Conn struct {
	role                           Role
	opts                           Options
	phase                          ConnPhase
	generation, serial             uint64
	started, ready, closePending   bool
	abortSettled, outputEnded      bool
	holds                          uint32 // stream pins, occupied command slots and retained DATA loans
	err                            error
	deadline                       time.Time
	streams                        []streamSlot // initialized prefix, with capacity for every provisioned slot
	commands                       []command
	freeCommands                   commandSlots
	loans                          []dataSlot
	peer                           ConnSettings
	lastPeer, lastAdmittedPeer     uint32 // highest peer opening seen and highest assigned a stream slot
	nextLocal, lastLocalOpened     uint32 // next client ID and highest transport-admitted client opening
	lastGoAway                     uint32
	sendWindow, recvWindow, credit int32
	input, output                  []byte
	recvBlock, sendBlock           []byte
	inputN, prefaceN               int
	blockStream                    uint32
	blockEnd                       bool
	blockOpen                      bool
	decoder                        boundedDecoder
	encoder                        HpackEncoder
	headers                        []Header
	headerStorage                  []byte
	connectResponse                [1]Header
	controls                       []control
	controlHead, controlN          int
	settings, preface, goaway      bool
	settingsOutstanding            bool
	goawayCode                     uint32
	barrier                        int
	out                            outputState
	borrow                         uint64
	borrowRetained                 bool
	freeLoan                       uint16 // head of free slots, or len(loans) when none are available
}

// NewConn provisions a reusable connection core. Role is explicit; both roles
// share codecs and storage discipline. Reuse requires the previous connection
// to satisfy [Conn.Retired].
func NewConn(role Role, o Options) (*Conn, error) {
	if o.Streams == 0 {
		o.Streams = 32
	}
	if o.Commands == 0 {
		o.Commands = 16
	}
	if o.CommandBytes == 0 {
		o.CommandBytes = 65536
	}
	if o.HeaderFields == 0 {
		o.HeaderFields = 128
	}
	if o.HeaderBytes == 0 {
		o.HeaderBytes = 16384
	}
	if o.HeaderBlockBytes == 0 {
		o.HeaderBlockBytes = 65536
	}
	if o.MaxFrameSize == 0 {
		o.MaxFrameSize = 16384
	}
	if o.InitialWindow == 0 {
		o.InitialWindow = 65535
	}
	if o.Loans == 0 {
		o.Loans = 16
	}
	if role > ClientRole || o.Streams < 1 || o.Commands < 1 || o.CommandBytes < 1 ||
		o.HeaderFields < 1 || o.HeaderBytes < 1 || o.HeaderBlockBytes < o.HeaderBytes ||
		o.MaxFrameSize < 16384 || o.MaxFrameSize > 16777215 || o.InitialWindow < 1 ||
		o.InitialWindow > 0x7fffffff || o.Loans < 1 ||
		o.Streams > 65535 || o.Commands > 65535 || o.Loans > 65535 ||
		o.CommandBytes > 1<<26 || o.HeaderBytes > 1<<24 || o.HeaderBlockBytes > 1<<26 {
		return nil, ErrOptions
	}
	c := &Conn{role: role, opts: o, generation: 1, phase: ConnClosed,
		streams: make([]streamSlot, 0, o.Streams), commands: make([]command, o.Commands),
		freeCommands: newCommandSlots(o.Commands),
		loans:        make([]dataSlot, o.Loans), input: make([]byte, o.MaxFrameSize+9),
		output:    make([]byte, min(o.MaxFrameSize, 16384)+9),
		recvBlock: make([]byte, 0, o.HeaderBlockBytes), sendBlock: make([]byte, 0, o.HeaderBlockBytes),
		headers: make([]Header, 0, o.HeaderFields), headerStorage: make([]byte, 0, o.HeaderBytes),
		controls: make([]control, 64), barrier: -1}
	for i := range c.commands {
		c.commands[i].data = make([]byte, 0, max(o.CommandBytes, o.HeaderBytes))
		c.commands[i].headers = make([]Header, 0, o.HeaderFields)
	}
	// Connection WINDOW_UPDATE only restores consumed credit. A single DATA
	// frame can therefore spend at most the initial connection window.
	loanBytes := min(o.MaxFrameSize, DefaultInitialWindowSize)
	for i := range c.loans {
		c.loans[i].data = make([]byte, loanBytes)
		c.loans[i].nextFree = uint16(i + 1)
	}
	c.encoder.dynTable = newBoundedTable(4096)
	c.encoder.huffman = false
	c.decoder.table = newBoundedTable(4096)
	return c, nil
}

// Start activates a provisioned core after transport establishment. It invokes
// no application callback. A client may submit ordinary requests immediately;
// Extended CONNECT additionally needs the peer's enabling SETTINGS.
func (c *Conn) Start() error {
	if c.started {
		return ErrInvalidTransition
	}
	c.started = true
	c.closePending = c.opts.OnClose != nil
	c.phase = ConnExpectSettings
	if c.role == ServerRole {
		c.phase = ConnExpectPreface
	}
	c.peer = DefaultConnSettings()
	c.peer.MaxConcurrentStreams = ^uint32(0)
	c.sendWindow, c.recvWindow = DefaultInitialWindowSize, DefaultInitialWindowSize
	c.nextLocal, c.lastLocalOpened, c.lastGoAway = 1, 0, 0x7fffffff
	c.settings, c.settingsOutstanding = true, true
	c.preface = c.role == ClientRole
	if c.outputEnded {
		c.Abort(ErrClosed)
		return ErrClosed
	}
	c.wake()
	return nil
}

// Role returns the fixed wire role.
func (c *Conn) Role() Role { return c.role }

// Ready reports receipt of the peer connection preface, without an ACK barrier.
func (c *Conn) Ready() bool { return c.ready && c.phase != ConnClosed }

// Err reports the connection's recorded failure. A nonzero error code
// received in a peer GOAWAY is reported as a [GoAwayError].
func (c *Conn) Err() error {
	if p, ok := c.err.(*closecause.Pending); ok {
		if p.Cause == nil {
			return ErrClosed
		}
		return p.Cause
	}
	return c.err
}

func (c *Conn) awaitingCloseCause() bool {
	p, ok := c.err.(*closecause.Pending)
	return ok && p.Cause == nil
}

// Closed reports logical closure. Tickets and loans remain returnable.
func (c *Conn) Closed() bool { return c.phase == ConnClosed }

// Draining reports local or peer-initiated protocol drain.
func (c *Conn) Draining() bool { return c.phase == ConnDraining }

// Retired reports whether the connection has closed, delivered any registered
// close notification, and released all stream callback borrows, output, tickets
// and DATA loans.
func (c *Conn) Retired() bool {
	return c.Closed() && !c.closePending && !c.out.live && c.holds == 0 && !c.awaitingCloseCause()
}

// Reuse resets a retired core without allocating. Old capabilities remain stale.
func (c *Conn) Reuse(role Role) error {
	if !c.Retired() || role > ClientRole || c.generation == ^uint64(0) {
		return ErrInvalidTransition
	}
	o, ss, cs, ls := c.opts, c.streams, c.commands, c.loans
	in, out := c.input, c.output
	recvBlock, sendBlock := c.recvBlock[:0], c.sendBlock[:0]
	hs, store, controls := c.headers, c.headerStorage, c.controls
	enc, dec, gen := c.encoder.dynTable, c.decoder.table, c.generation+1
	clear(ss)
	clear(controls)
	clear(hs[:cap(hs)])
	enc.reset()
	dec.reset()
	*c = Conn{role: role, opts: o, phase: ConnClosed, generation: gen,
		streams: ss[:0], commands: cs, freeCommands: c.freeCommands, loans: ls, freeLoan: c.freeLoan,
		input: in, output: out, recvBlock: recvBlock, sendBlock: sendBlock,
		headers: hs[:0], headerStorage: store[:0], controls: controls, barrier: -1,
		encoder: HpackEncoder{dynTable: enc}, decoder: boundedDecoder{table: dec}}
	return nil
}

func (c *Conn) wake() {
	if c.opts.Wake != nil {
		c.opts.Wake()
	}
}

// Drain rejects new application streams and sends GOAWAY while allowing
// accepted work to finish. It wakes the binding on entry to drain or when a
// later call supplies the first nonzero deadline. Starting a new drain after
// [Conn.OutputEnd] returns ErrClosed because GOAWAY can no longer be sent.
func (c *Conn) Drain(deadline time.Time) error {
	if !c.started || c.Closed() {
		return ErrClosed
	}
	if c.phase == ConnDraining {
		if c.deadline.IsZero() && !deadline.IsZero() {
			c.deadline = deadline
			c.wake()
		}
		return nil
	}
	if c.outputEnded {
		return ErrClosed
	}
	c.phase, c.deadline, c.goaway = ConnDraining, deadline, true
	c.wake()
	return nil
}

// Deadline returns the first nonzero drain deadline, or the zero time if unset.
func (c *Conn) Deadline() time.Time { return c.deadline }

// Tick applies an explicit local clock observation. It never waits.
func (c *Conn) Tick(now time.Time) {
	if !c.deadline.IsZero() && !now.Before(c.deadline) && !c.Closed() {
		c.Abort(ErrDeadline)
	}
}

// Drained reports that GOAWAY, resets and accepted stream work are locally complete.
// The binding can then end its transport output before retiring the parent.
func (c *Conn) Drained() bool {
	return c.phase == ConnDraining && !c.goaway && !c.out.live && c.controlN == 0 && !c.hasStreamWork()
}

// A peer reset can free a concurrency slot while its final write is in flight.
// The command tail survives until the last unfinished write settles.
func (c *Conn) hasStreamWork() bool {
	for i := range c.streams {
		s := &c.streams[i]
		if s.used && (s.stream.State != StreamClosed || s.resetPending || s.commandTail != 0) {
			return true
		}
	}
	return false
}

// Abort revokes protocol work. An exposed Output remains immutable and must be
// settled by its binding before Reuse; retained DATA and tickets stay returnable.
// Repeated calls do not wake the owner unless more work is settled.
func (c *Conn) Abort(err error) {
	if !c.started || c.abortSettled || c.awaitingCloseCause() {
		return
	}
	changed := !c.Closed()
	c.Revoke(err)
	for i := range c.streams {
		if c.streams[i].used && c.streams[i].stream.State != StreamClosed {
			c.streams[i].stream.Reset()
			changed = true
		}
	}
	for i := range c.commands {
		if c.commands[i].used && !c.commands[i].done && (!c.out.live || c.out.command != i) {
			c.complete(i, c.outputError(i))
			changed = true
		}
	}
	// OnComplete may call Abort while sibling commands still need delivery.
	// Once the sweep returns, only binding feedback can settle the exposed output.
	c.abortSettled = true
	if changed {
		c.wake()
	}
}

// Revoke immediately rejects new work without invoking application callbacks.
// An earlier connection failure remains observable during transport teardown.
// A binding finalizer uses it before descriptor reuse, then calls Abort and
// NotifyClosed from its normal owner service to settle outstanding observations.
func (c *Conn) Revoke(err error) {
	if !c.Closed() {
		c.phase = ConnClosed
		if c.err == nil {
			c.err = err
		}
	}
}

// NotifyClosed delivers the close observation once, after a binding has
// revoked the parent. Keeping this separate lets finalizers avoid callbacks.
func (c *Conn) NotifyClosed() {
	if c.Closed() && c.closePending && !c.awaitingCloseCause() {
		c.closePending = false
		c.opts.OnClose(c, c.Err())
	}
}
