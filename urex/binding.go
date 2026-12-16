// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

// Package urex binds the zh2 client/server core to a urex ByteStream and Driver.
// It owns no socket poller and starts no goroutines. Install its Middleware and
// Configure the Runtime before activation. TLS/ALPN establishment is external;
// this binding directly supports cleartext HTTP/2 prior knowledge.
package urex

import (
	"hash/maphash"
	"math/bits"
	"slices"
	"time"

	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zh2/internal/closecause"
	"code.hybscloud.com/zh2/internal/slots"
)

// Options provisions an owner binding. Native inbound connections use the
// server role; outbound connections use the client role. Core callbacks observe
// both roles and may use Endpoint to obtain their exact transport admission.
// Policy and Check must either both be supplied or both omitted. Check is
// normally that policy's Check method. The binding calls it when the driver
// resumes and before parsing borrowed input. Custom policy capacity returns
// must call Wake if they unblock this binding.
type Options struct {
	Residents, Quantum, InputBytes int
	Core                           zh2.Options
	Policy                         urex.RuntimePolicy
	Check                          func(urex.Endpoint, urex.Frontier) error
	DrainTimeout                   time.Duration
}

// ByteStream reserves one 8 KiB block per draft segment.
const outputBlockBytes = 8 << 10
const maxRecordBytes = 2 * outputBlockBytes

// Scan short occupied spans directly, even in a large binding after a burst.
const endpointScanLimit = 64

type connection struct {
	core                                          *zh2.Conn
	endpoint                                      urex.Endpoint
	conn                                          urex.Conn
	used, started, revoked, inputEnd, outputEnd   bool
	drainEndRequested, inPolicyCall, resumeDenied bool
	next                                          uint16 // Endpoint chain (slot + 1) while occupied, gap boundary when vacant.
	nextConn                                      uint16 // Live transport chain, slot + 1.
	closeCause                                    closecause.Pending
	input                                         inputBacklog
	output                                        zh2.Output
	record                                        urex.Record
	receipt                                       urex.Receipt
}

// inputBacklog owns unread bytes after the ByteStream callback returns.
type inputBacklog struct {
	buf        []byte
	head, size int
}

func (q *inputBacklog) append(p []byte) bool {
	if len(p) > len(q.buf)-q.size {
		return false
	}
	tail := q.head + q.size
	if tail >= len(q.buf) {
		tail -= len(q.buf)
	}
	n := copy(q.buf[tail:], p)
	copy(q.buf, p[n:])
	q.size += len(p)
	return true
}

func (q *inputBacklog) first() []byte {
	return q.buf[q.head:min(q.head+q.size, len(q.buf))]
}

// consume removes a prefix of first().
func (q *inputBacklog) consume(n int) {
	q.size -= n
	q.head += n
	if q.size == 0 || q.head == len(q.buf) {
		q.head = 0
	}
}

// Before Start a reused core is closed but the binding can queue input.
// After Start a callback can close the core with any cause, including nil.
func (c *connection) inputStopped() bool {
	return c.started && (c.core.Closed() || c.core.Err() != nil)
}

// feedInput consumes one contiguous span up to the core's frame budget.
func (c *connection) feedInput(quantum int) {
	n, _ := c.core.Input(c.input.first(), quantum)
	c.input.consume(n)
}

// Links are one-based. Core membership is fixed at setup, a descriptor
// belongs to a live admission, and the full endpoint survives until retirement.
type residentBucket struct {
	endpoint, conn, core uint16
	nextCore             uint16 // Indexed by permanent slot, independent of attachment state.
}

// Binding assembles one wire consumer and one bounded owner service. Its graph
// and transport remain fixed after NewRuntime binds it. All methods run on the
// runtime owner. Native and protocol completion are distinct observations.
type Binding struct {
	opts     Options
	stream   *urex.ByteStream
	driver   *urex.Driver
	policy   urex.RuntimePolicy
	check    func(urex.Endpoint, urex.Frontier) error
	runtime  *urex.Runtime
	conns    []connection // Through the last occupied slot. Capacity covers every provisioned core.
	reject   []urex.Endpoint
	rejectN  int
	seed     maphash.Seed
	buckets  []residentBucket
	first    uint16 // First occupied slot, or zero when empty.
	waitSlot uint16 // First refused record borrow, stored as slot + 1. Zero means no wait.
	mounted  bool
	free     slots.Set // Vacancies in the entire pool, including the unused tail.
}

// New constructs all connection cores and native storage before activation.
// On failure it owns no socket or runtime resource.
func New(o Options) (*Binding, error) {
	if o.Residents == 0 {
		o.Residents = 16
	}
	if o.Quantum == 0 {
		o.Quantum = 16
	}
	if o.InputBytes == 0 {
		o.InputBytes = 65536
	}
	if o.DrainTimeout == 0 {
		o.DrainTimeout = 5 * time.Second
	}
	if o.Residents < 1 || o.Residents > 65535 || o.Quantum < 1 || o.InputBytes < 8192 || o.InputBytes > 1<<26 || o.DrainTimeout < 0 || (o.Policy == nil) != (o.Check == nil) {
		return nil, zh2.ErrOptions
	}
	b := &Binding{opts: o, policy: o.Policy, check: o.Check, free: slots.Full(o.Residents),
		conns: make([]connection, o.Residents), reject: make([]urex.Endpoint, o.Residents)}
	if o.Residents > endpointScanLimit {
		b.seed = maphash.MakeSeed()
		b.buckets = make([]residentBucket, 1<<bits.Len(uint(o.Residents-1)))
	}
	var err error
	b.driver, err = urex.NewDriver(urex.DriverOptions{Step: b.step})
	if err != nil {
		return nil, err
	}
	userWake := o.Core.Wake
	o.Core.Wake = func() {
		b.Wake()
		if userWake != nil {
			userWake()
		}
	}
	for i := range b.conns {
		b.conns[i].core, err = zh2.NewConn(zh2.ServerRole, o.Core)
		if err != nil {
			return nil, err
		}
		b.conns[i].input.buf = make([]byte, o.InputBytes)
		if b.buckets != nil {
			head := b.coreBucket(b.conns[i].core)
			b.buckets[i].nextCore, *head = *head, uint16(i+1)
		}
	}
	linkGap(b.conns, 0, len(b.conns))
	b.conns = b.conns[:0]
	if b.policy == nil {
		p, e := urex.NewPolicy(urex.PolicyOptions[struct{}]{Residents: o.Residents,
			Inbound: o.Residents, Outbound: o.Residents, Reservations: o.Residents * 16,
			ControlReservations: o.Residents * 4,
			Budget: urex.Resources{Bytes: o.Residents * 65536, Blocks: o.Residents * 8, Records: o.Residents * 4,
				Spans: o.Residents * 8, Requests: o.Residents * 8, Receipts: o.Residents * 4, Waiters: o.Residents * 4},
			ControlReserve: urex.Resources{Requests: o.Residents * 2}})
		if e != nil {
			return nil, e
		}
		b.policy, b.check = p, p.Check
	}
	b.stream, err = urex.NewByteStream(urex.ByteStreamOptions{Residents: o.Residents,
		Blocks: 4, Records: 2, InputBlocks: 2, MaxRecord: maxRecordBytes,
		OnOpen: b.open, OnData: b.input, OnReceipt: func(urex.Receipt) { b.Wake() }, OnEnd: b.end})
	if err != nil {
		return nil, err
	}
	return b, nil
}

// Configure selects the binding's wire provider and policy. Existing providers
// are rejected rather than silently replacing another wire owner.
func (b *Binding) Configure(o urex.RuntimeOptions) (urex.RuntimeOptions, error) {
	if o.Stream != nil || o.Framed != nil || o.Policy != nil && o.Policy != b.policy {
		return o, zh2.ErrOptions
	}
	o.Stream, o.Policy = b.stream, b.policy
	return o, nil
}

// Middleware mounts the binding once and forwards events to next.
// It captures the child owners now so the caller can reuse the slice.
// The runtime discovers the driver, binding and children during setup.
// Pass child providers, runtime binders and connection finalizers as
// non-nil pointers in both children and next. Passing one by value
// makes [urex.NewRuntime] return [urex.ErrInvalidHandlerGraph].
// Call Middleware once per binding. If ring setup fails while all owners
// remain unbound, retry runtime construction with the assembled handler.
func (b *Binding) Middleware(children ...any) urex.Middleware {
	if b.mounted {
		panic("zh2/urex: binding already mounted")
	}
	b.mounted = true
	children = slices.Clone(children)
	return func(next urex.Handler) urex.Handler {
		nodes := make([]any, 2+len(children))
		nodes[0] = b.driver.Middleware()(next)
		nodes[1] = b
		copy(nodes[2:], children)
		return &handler{Handler: next, children: nodes}
	}
}

type handler struct {
	urex.Handler
	children []any
}

func (h *handler) RuntimeChildren() []any { return h.children }

// BindRuntime records the validated runtime without changing the graph.
func (b *Binding) BindRuntime(r *urex.Runtime) { b.runtime = r }

// BoundRuntime returns the unique runtime binding, or nil before construction.
func (b *Binding) BoundRuntime() *urex.Runtime { return b.runtime }

// Wake requests owner service after an application command or capacity return.
func (b *Binding) Wake() { _ = b.driver.Wake() }

// Endpoint returns the current native admission for a borrowed core.
// Save the endpoint in the callback to issue a request later with [Binding.Request].
func (b *Binding) Endpoint(core *zh2.Conn) (urex.Endpoint, bool) {
	conns := b.conns
	if len(conns) == 0 {
		return urex.Endpoint{}, false
	}
	first := &conns[b.first]
	if first.core == core && !first.revoked {
		return first.endpoint, true
	}
	// The newest admission often extends the occupied span.
	last := &conns[len(conns)-1]
	if last.core == core && !last.revoked {
		return last.endpoint, true
	}
	if len(conns)-int(b.first) <= endpointScanLimit {
		for i := uint(b.first) + 1; i < uint(len(conns)-1); i++ {
			c := &conns[i]
			if !c.used {
				i = uint(c.next) - 1
				continue
			}
			if c.core == core && !c.revoked {
				return c.endpoint, true
			}
		}
		return urex.Endpoint{}, false
	}
	// A chain can pass through a vacancy or a slot in the trimmed tail.
	pool := conns[:cap(conns)]
	for link := *b.coreBucket(core); link != 0; {
		c := &pool[link-1]
		if c.core == core && c.used && !c.revoked {
			return c.endpoint, true
		}
		link = b.buckets[link-1].nextCore
	}
	return urex.Endpoint{}, false
}

// Connection returns the core currently attached to e. The pointer is borrowed
// for that admission. A later admission can reuse the same core.
func (b *Binding) Connection(e urex.Endpoint) (*zh2.Conn, bool) {
	if c := b.find(e); c != nil && !c.revoked {
		return c.core, true
	}
	return nil, false
}

// Request queues a client request on the exact endpoint captured at OnReady.
// If e has no current attachment, it returns [zh2.ErrStale] and admits nothing.
// A matching endpoint uses [zh2.Conn.Request]'s admission and ticket contract.
// If a request guard can also return [zh2.ErrStale], check [Binding.Connection]
// immediately on the same owner to distinguish the two cases.
func (b *Binding) Request(e urex.Endpoint, headers []zh2.Header, end bool) (zh2.StreamRef, zh2.Ticket, error) {
	c, ok := b.Connection(e)
	if !ok {
		return zh2.StreamRef{}, zh2.Ticket{}, zh2.ErrStale
	}
	return c.Request(headers, end)
}

// The hash narrows the search. Only the complete endpoint identifies a core.
func (b *Binding) endpointBucket(e urex.Endpoint) *uint16 {
	return &b.buckets[maphash.Comparable(b.seed, e)&uint64(len(b.buckets)-1)].endpoint
}

func (b *Binding) coreBucket(core *zh2.Conn) *uint16 {
	return &b.buckets[maphash.Comparable(b.seed, core)&uint64(len(b.buckets)-1)].core
}

func (b *Binding) connBucket(conn urex.Conn) *uint16 {
	return &b.buckets[uint32(conn)&uint32(len(b.buckets)-1)].conn
}

func (b *Binding) find(e urex.Endpoint) *connection {
	conns := b.conns
	if len(conns) == 0 {
		return nil
	}
	first := &conns[b.first]
	if first.endpoint == e {
		return first
	}
	if len(conns)-int(b.first) <= endpointScanLimit {
		for i := int(b.first) + 1; i < len(conns); i++ {
			c := &conns[i]
			if c.endpoint == e && c.used {
				return c
			}
		}
		return nil
	}
	for link := *b.endpointBucket(e); link != 0; {
		c := &conns[link-1]
		if c.endpoint == e {
			return c
		}
		link = c.next
	}
	return nil
}

// Each maximal gap [lo, hi) in the full array records its opposite
// boundary at either end. The two values agree for a single vacancy.
func linkGap(slots []connection, lo, hi int) {
	if lo < hi {
		slots[lo].next = uint16(hi)
		slots[hi-1].next = uint16(lo + 1)
	}
}

// Only the first vacancy after an occupied slot carries the forward link.
func nextResident(conns []connection, i int) int {
	i++
	if i < len(conns) && !conns[i].used {
		return int(conns[i].next)
	}
	return i
}

func (b *Binding) open(e urex.Endpoint, a urex.Admission) {
	if b.free.IsEmpty() || !b.attach(e, a) {
		b.reject[b.rejectN] = e
		b.rejectN++
	}
	b.Wake()
}

// takeResident splits a gap only after its first reusable core accepts.
// A refused vacancy stays in the gap, whose interior has no boundary tags.
func (b *Binding) takeResident(role zh2.Role) int {
	pool := b.conns[:cap(b.conns)]
	var lo, hi int
	for base, word := range b.free.Words {
		for ; word != 0; word &= word - 1 {
			i := base + bits.TrailingZeros64(word)
			c := &pool[i]
			if i >= hi {
				lo, hi = i, int(c.next)
			}
			if c.core.Reuse(role) != nil {
				continue
			}
			b.free.Remove(i)
			linkGap(pool, lo, i)
			linkGap(pool, i+1, hi)
			return i
		}
	}
	return -1
}

func (b *Binding) attach(e urex.Endpoint, a urex.Admission) bool {
	role := zh2.ServerRole
	if a.Outbound {
		role = zh2.ClientRole
	}
	i := b.takeResident(role)
	if i < 0 {
		return false
	}
	if len(b.conns) == 0 || i < int(b.first) {
		b.first = uint16(i)
	}
	if i >= len(b.conns) {
		b.conns = b.conns[:i+1]
	}
	c := &b.conns[i]
	*c = connection{core: c.core, input: inputBacklog{buf: c.input.buf}, used: true, endpoint: e, conn: a.Conn}
	// Index every attachment so widening the span never requires a rebuild.
	if b.buckets != nil {
		head := b.endpointBucket(e)
		c.next, *head = *head, uint16(i+1)
		head = b.connBucket(a.Conn)
		c.nextConn, *head = *head, uint16(i+1)
	}
	return true
}

// Retiring a slot never moves another resident or its outstanding borrows.
func (b *Binding) retire(i int) {
	c := &b.conns[i]
	if b.buckets != nil {
		link := b.endpointBucket(c.endpoint)
		for *link != uint16(i+1) {
			link = &b.conns[*link-1].next
		}
		*link = c.next
	}
	slots := b.conns[:cap(b.conns)]
	lo, hi := i, i+1
	if lo > 0 && !slots[lo-1].used {
		lo = int(slots[lo-1].next) - 1
	}
	if hi < len(slots) && !slots[hi].used {
		hi = int(slots[hi].next)
	}
	c.used = false
	b.free.Add(i)
	linkGap(slots, lo, hi)
	if lo == 0 {
		b.first = uint16(hi)
	}
	if hi == len(slots) {
		b.conns = slots[:lo]
		if lo == 0 {
			b.first = 0
		}
	}
}

func (b *Binding) input(e urex.Endpoint, chunk urex.StreamChunk) {
	c := b.find(e)
	if c == nil || c.revoked || c.inputStopped() {
		return
	}
	p := chunk.Bytes()
	if c.started && c.input.size == 0 {
		// ByteStream already checked the transport policy for this span.
		if b.opts.Check != nil && !b.canResume(c) {
			b.Wake()
			return
		}
		n, _ := c.core.Input(p, b.opts.Quantum)
		p = p[n:]
	}
	if len(p) != 0 && !c.inputStopped() && !c.input.append(p) {
		c.core.Revoke(zh2.ErrCapacity)
	}
	b.Wake()
}

func (b *Binding) end(e urex.Endpoint, d urex.Direction) {
	c := b.find(e)
	if c == nil {
		return
	}
	if d == urex.Input {
		c.inputEnd = true
	} else {
		c.outputEnd = true
		c.core.OutputEnd()
		if c.receipt != (urex.Receipt{}) {
			b.settleReceipt(c, false)
		}
		c.releaseOutput(nil)
	}
	if c.inputEnd && c.outputEnd && c.started && !c.revoked {
		// ByteStream can finalize the parent as soon as this hook returns.
		// Finish the owned suffix under the usual per-quantum resume check.
		for c.input.size != 0 && !c.inputStopped() && b.canResume(c) {
			c.feedInput(b.opts.Quantum)
		}
		c.core.InputEnd()
	}
	b.Wake()
}

// unlinkConn removes a descriptor before reuse. Its endpoint stays
// indexed until the resident retires, even while a DATA loan is held.
func (b *Binding) unlinkConn(conn urex.Conn) *connection {
	for link := b.connBucket(conn); *link != 0; {
		c := &b.conns[*link-1]
		if c.conn == conn {
			*link = c.nextConn
			return c
		}
		link = &c.nextConn
	}
	return nil
}

// Abort can call FinalizeConn synchronously or find an already stopped endpoint.
func (b *Binding) abort(c *connection) {
	_ = b.stream.Abort(c.endpoint)
	if !c.revoked && b.buckets != nil {
		b.unlinkConn(c.conn)
	}
	c.revoked = true
}

func (c *connection) revoke() {
	c.revoked = true
	if c.inPolicyCall {
		c.core.Revoke(&c.closeCause)
	} else {
		c.core.Revoke(zh2.ErrClosed)
	}
}

// FinalizeConn revokes the exact attached incarnation before descriptor reuse.
// It emits no application callbacks and retains all native and protocol loans.
func (b *Binding) FinalizeConn(conn urex.Conn) {
	if b.buckets != nil {
		if c := b.unlinkConn(conn); c != nil {
			c.revoke()
		}
	} else {
		for i := int(b.first); i < len(b.conns); i = nextResident(b.conns, i) {
			c := &b.conns[i]
			if c.conn == conn && !c.revoked {
				c.revoke()
				break
			}
		}
	}
	b.Wake()
}
