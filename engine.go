// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import (
	"errors"
	"slices"
	"time"

	"code.hybscloud.com/zh2/internal/closecause"
	"code.hybscloud.com/zh2/internal/slots"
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
// input or output service (Start, Reuse, Input, NextOutput or Output methods).
// OnHeaders borrows the current field section and its strings until it
// returns. The slice capacity equals its length. OnData may explicitly
// Retain its chunk. Wake requests service from the binding and must not
// call back into the core. No method sleeps, polls or starts a goroutine.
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
// call. Each slice has capacity equal to its length. Stream is zero at
// client request admission. At other frontiers it identifies the exact
// stream incarnation.
// A denied command consumes no stream ID or command slot. A denied request
// can still receive a wake on closure. Denied delivery calls [StreamRef.Reset]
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
	return c.opts.Check(Event{c, s, f, slices.Clip(headers), slices.Clip(data)})
}

const controlCapacity = 64

type control struct {
	data [32]byte
	n    int
}

type settingsState uint8

const (
	settingsQueued settingsState = iota
	settingsAdmitted
	settingsAcknowledged
)

// Each callback clears its own bit. Both must be clear before reuse.
type notifications uint8

const (
	notifyClose notifications = 1 << iota
	wakeRequest
)

// Conn is a bounded client or server HTTP/2 engine. NewConn allocates all
// execution storage. Serialize calls on the connection and on handles obtained from it.
// Start follows transport establishment; protocol readiness is reported by
// OnReady. Input and output are independent of sockets and Runtime.
type Conn struct {
	role                           Role
	phase                          ConnPhase
	nextReset                      uint16 // first stream slot to consider for RST_STREAM
	resetSlots                     uint16 // slots with a pending RST_STREAM
	pingRun                        uint8  // consecutive PING replies admitted, capped at controlCapacity
	queuedPings                    uint8  // PING replies still in controls
	opts                           Options
	generation, serial             uint64
	started, ready                 bool
	pending                        notifications
	outputEnded                    bool
	blockEnd, blockOpen            bool
	prefaceN                       uint8  // bytes matched in the 24-byte client preface
	holds                          uint32 // stream pins, occupied command slots and retained DATA loans
	queuedRequests, openRequests   uint16 // client requests before and after opening HEADERS admission
	err                            error
	deadline                       time.Time
	streams                        []streamSlot // initialized prefix, with capacity for every provisioned slot
	commands                       []command
	streamHoles                    slots.Set // Vacancies inside streams. Unused capacity follows the prefix.
	freeCommands                   slots.Set
	candidates                     slots.Set // possible command heads
	resets, credits                slots.Set // pending slot resets and unprepared stream credit
	loans                          []dataSlot
	peer                           ConnSettings
	lastPeer, lastAdmittedPeer     uint32 // highest peer opening seen and highest assigned a stream slot
	nextLocal, lastLocalOpened     uint32 // next client ID and highest transport-admitted client opening
	priorOpened                    uint32 // client opening bound for the earlier input prefix
	lastGoAway                     uint32
	sendWindow, recvWindow, credit int32
	input, recvBlock               []byte
	output                         []byte // control or encoded field block, then one region per command
	blockSize, commandStride       int
	inputN                         int
	beforeSettings                 uint // earlier input measured from the current frame start
	earlierInput                   int  // unconsumed bytes received before the latest client opening
	blockStream, frameOpened       uint32
	decoder                        boundedDecoder
	encoder                        HpackEncoder
	headerScratch                  []Header // Longest decoded prefix since the last Reuse.
	headerStorage                  []byte
	connectResponse                [1]Header
	controls                       *[controlCapacity]control
	controlHead, controlN          int
	settings                       settingsState
	preface, goaway                bool
	blockConnect                   bool // Extended CONNECT was available when HEADERS started
	goawayCode                     uint32
	barrier                        uint16            // command holding the field block, slot plus one
	commandCursor                  [noCommand]uint16 // earliest possible command per gate, slot plus one
	out                            outputState
	borrow                         uint64
	borrowRetained                 bool
	turn                           uint8  // first class to consider at the next arbitration
	freeLoan                       uint16 // head of free slots, or len(loans) when none are available
	streamRoot                     uint16 // first stream lookup slot plus one, zero for an empty tree
	nextCredit                     uint16 // first stream slot to consider for WINDOW_UPDATE, wrapping at the end
	newest                         uint16 // last unfinished command in admission order, slot plus one
	abortNext                      uint16 // first unchecked slot, len(commands) after Abort
	grants                         []receiveGrant
	grantHead, grantCount          int
	grantTail                      uint // bytes from the current frame start to the latest queued grant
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
		o.MaxFrameSize = DefaultMaxFrameSize
	}
	if o.InitialWindow == 0 {
		o.InitialWindow = 65535
	}
	if o.Loans == 0 {
		o.Loans = 16
	}
	if role > ClientRole || o.Streams < 1 || o.Commands < 1 || o.CommandBytes < 1 ||
		o.HeaderFields < 1 || o.HeaderBytes < 1 || o.HeaderBlockBytes < o.HeaderBytes ||
		o.MaxFrameSize < DefaultMaxFrameSize || o.MaxFrameSize > 16777215 || o.InitialWindow < 1 ||
		o.InitialWindow > 0x7fffffff || o.Loans < 1 ||
		o.Streams > 65535 || o.Commands > 65535 || o.Loans > 65535 ||
		o.CommandBytes > 1<<26 || o.HeaderBytes > 1<<24 || o.HeaderBlockBytes > 1<<26 {
		return nil, ErrOptions
	}
	// Raw HPACK adds at most 11 bytes per field. The first field's
	// 32-byte charge also covers two table updates and the frame header.
	// Empty sections and controls fit in the initial SETTINGS space.
	block := max(o.HeaderBytes, FrameSize(6*6))
	// A slot holds either DATA or copied fields plus space for framing.
	// Each field already pays its 32-byte charge against HeaderBytes.
	stride := FrameSize(max(o.CommandBytes, o.HeaderBytes-staticEntrySize))
	fields := min(o.HeaderFields, o.HeaderBytes/staticEntrySize)
	storage := make([]byte, int64(block)+int64(o.Commands)*int64(stride))
	descriptors := make([]Header, int64(o.Commands)*int64(fields))
	c := &Conn{role: role, opts: o, generation: 1, phase: ConnClosed,
		streams: make([]streamSlot, 0, o.Streams), commands: make([]command, o.Commands),
		streamHoles: slots.Empty(o.Streams), freeCommands: slots.Full(o.Commands),
		candidates: slots.Empty(o.Streams),
		resets:     slots.Empty(o.Streams),
		credits:    slots.Empty(o.Streams),
		loans:      make([]dataSlot, o.Loans),
		grants:     make([]receiveGrant, o.Streams+1),
		input:      make([]byte, FrameSize(o.MaxFrameSize)),
		recvBlock:  make([]byte, 0, o.HeaderBlockBytes),
		output:     storage, blockSize: block, commandStride: stride,
		headerScratch: make([]Header, 0, o.HeaderFields), headerStorage: make([]byte, 0, o.HeaderBytes),
		controls: new([controlCapacity]control)}
	for i := range c.commands {
		c.commands[i].headers = descriptors[:0:fields]
		descriptors = descriptors[fields:]
	}
	// Connection WINDOW_UPDATE only restores consumed credit. A single DATA
	// frame can therefore spend at most the initial connection window.
	loanBytes := min(o.MaxFrameSize, DefaultInitialWindowSize)
	for i := range c.loans {
		c.loans[i].data = make([]byte, loanBytes)
		c.loans[i].nextFree = uint16(i + 1)
	}
	c.encoder.dynTable = newBoundedTable()
	c.encoder.huffman = false
	c.decoder.table = newBoundedTable()
	return c, nil
}

// Start queues the local preface after transport establishment and calls
// Wake if configured. A client may submit ordinary requests immediately.
// Extended CONNECT also needs the peer's enabling SETTINGS.
func (c *Conn) Start() error {
	if c.started {
		return ErrInvalidTransition
	}
	c.started = true
	if c.opts.OnClose != nil {
		c.pending = notifyClose
	}
	c.phase = ConnExpectSettings
	if c.role == ServerRole {
		c.phase = ConnExpectPreface
	}
	c.peer = DefaultConnSettings()
	c.peer.MaxConcurrentStreams = ^uint32(0)
	c.sendWindow, c.recvWindow = DefaultInitialWindowSize, DefaultInitialWindowSize
	c.nextLocal, c.lastLocalOpened, c.lastGoAway = 1, 0, 0x7fffffff
	c.settings = settingsQueued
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

// Retired reports whether the connection has closed, signaled any waiting
// request owner, delivered its close notification and released all stream
// callback borrows, output, tickets and DATA loans.
func (c *Conn) Retired() bool {
	return c.Closed() && c.pending == 0 && !c.out.live && c.holds == 0 && !c.awaitingCloseCause()
}

// Reuse resets a retired core without allocating. Old capabilities remain stale.
func (c *Conn) Reuse(role Role) error {
	if !c.Retired() || role > ClientRole || c.generation == ^uint64(0) {
		return ErrInvalidTransition
	}
	o, ss, cs, ls := c.opts, c.streams, c.commands, c.loans
	hs, store, controls := c.headerScratch, c.headerStorage, c.controls
	enc, dec, gen := c.encoder.dynTable, c.decoder.table, c.generation+1
	c.streamHoles.Reset()
	c.candidates.Reset()
	c.resets.Reset()
	c.credits.Reset()
	// A control is fully encoded before it joins the queue. Only the
	// decoded fields hold references, including those from earlier blocks.
	clear(hs)
	enc.reset()
	dec.reset()
	*c = Conn{role: role, opts: o, phase: ConnClosed, generation: gen,
		streams: ss[:0], streamHoles: c.streamHoles, commands: cs, freeCommands: c.freeCommands, loans: ls, freeLoan: c.freeLoan,
		candidates: c.candidates,
		resets:     c.resets,
		credits:    c.credits,
		grants:     c.grants,
		input:      c.input, recvBlock: c.recvBlock[:0],
		output: c.output, blockSize: c.blockSize, commandStride: c.commandStride,
		headerScratch: hs[:0], headerStorage: store[:0], controls: controls,
		encoder: HpackEncoder{dynTable: enc}, decoder: boundedDecoder{table: dec}}
	return nil
}

func (c *Conn) wake() {
	// Any change that can make output eligible must invalidate a prior
	// empty search, even when the caller polls without a Wake callback.
	c.out.idle = false
	c.notifyOwner()
}

// notifyOwner signals capacity or progress without changing output eligibility.
func (c *Conn) notifyOwner() {
	if c.opts.Wake != nil {
		c.pending &^= wakeRequest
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

func (c *Conn) hasStreamWork() bool {
	// Even a closed stream can still owe a final write or a reset.
	return c.newest != 0 || c.resetSlots != 0 || c.hasOpenStream()
}

func (c *Conn) hasOpenStream() bool {
	if c.streamRoot == 0 {
		return false
	}
	if c.streams[c.streamRoot-1].stream.State != StreamClosed {
		return true
	}
	// A reset, callback or outstanding write can keep a closed root linked.
	for i := range c.streams {
		if c.streams[i].used && c.streams[i].stream.State != StreamClosed {
			return true
		}
	}
	return false
}

// Abort revokes protocol work. An exposed Output remains immutable and must be
// settled by its binding before Reuse; retained DATA and tickets stay returnable.
// Repeated calls do not wake the owner unless more work is settled.
func (c *Conn) Abort(err error) {
	end := uint16(len(c.commands))
	if !c.started || c.abortNext == end || c.awaitingCloseCause() {
		return
	}
	first := c.abortNext == 0
	changed := !c.Closed()
	limit := end
	if first {
		// The closed parent revokes every stream. A frame whose callback
		// aborted can still finish processing deferred receive credit.
		c.Revoke(err)
		c.credits.Reset()
		c.abortNext, limit = c.commandRange()
	}
	// Advance before complete invokes OnComplete. A nested Abort finishes
	// the same pass, leaving any exposed output for transport feedback.
	for c.abortNext < limit && c.newest != 0 {
		i := int(c.abortNext)
		c.abortNext++
		if c.commands[i].used && !c.commands[i].done && (!c.out.live || c.out.command != i) {
			c.complete(i, c.outputError(i))
			changed = true
		}
	}
	c.abortNext = end
	// A refused request can be waiting even with no streams or tickets.
	// Inspect streams only if this frame has no other reason to wake.
	if changed || first && (c.pending&wakeRequest != 0 || c.hasOpenStream()) {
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
	if c.Closed() && c.pending&notifyClose != 0 && !c.awaitingCloseCause() {
		c.pending &^= notifyClose
		c.opts.OnClose(c, c.Err())
	}
}
