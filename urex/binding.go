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
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zh2/internal/closecause"
)

// Options provisions an owner binding. Native inbound connections use the
// server role; outbound connections use the client role. Core callbacks observe
// both roles and may use Endpoint to obtain their exact transport admission.
// Policy and Check must either both be supplied or both omitted. Check is
// normally that policy's Check method, used at each driver resume. Custom
// policy capacity returns must call Wake if they unblock this binding.
type Options struct {
	Residents, Quantum, InputBytes int
	Core                           zh2.Options
	Policy                         urex.RuntimePolicy
	Check                          func(urex.Endpoint, urex.Frontier) error
	DrainTimeout                   time.Duration
}

type connection struct {
	core                                                *zh2.Conn
	endpoint                                            urex.Endpoint
	conn                                                urex.Conn
	used, started, revoked, inputEnd, outputEnd, ending bool
	checking                                            bool
	closeCause                                          closecause.Pending
	input                                               inputBacklog
	output                                              zh2.Output
	record                                              urex.Record
	receipt                                             urex.Receipt
	n                                                   int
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
	conns    []connection
	reject   []urex.Endpoint
	rejectN  int
	children []any
	mounted  bool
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
	b := &Binding{opts: o, policy: o.Policy, check: o.Check,
		conns: make([]connection, o.Residents), reject: make([]urex.Endpoint, o.Residents)}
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
	}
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
		Blocks: 4, Records: 2, InputBlocks: 2, MaxRecord: 16384,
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

// Middleware mounts this owner once, preserving next's existing Handler row.
// children are optional typed protocol owners attached during cold assembly.
// They are exposed for Runtime binding and mandatory lifecycle discovery.
func (b *Binding) Middleware(children ...any) urex.Middleware {
	if b.mounted {
		panic("zh2/urex: binding already mounted")
	}
	b.mounted = true
	b.children = append([]any{b}, children...)
	return func(next urex.Handler) urex.Handler {
		h := &handler{Handler: next}
		service := b.driver.Middleware()(next)
		h.children = append([]any{service}, b.children...)
		return h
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

// Endpoint returns the exact live native admission for a core.
func (b *Binding) Endpoint(core *zh2.Conn) (urex.Endpoint, bool) {
	for i := range b.conns {
		c := &b.conns[i]
		if c.used && c.core == core && !c.revoked {
			return c.endpoint, true
		}
	}
	return urex.Endpoint{}, false
}

// Connection returns the core bound to an exact native admission.
func (b *Binding) Connection(e urex.Endpoint) (*zh2.Conn, bool) {
	for i := range b.conns {
		c := &b.conns[i]
		if c.used && c.endpoint == e && !c.revoked {
			return c.core, true
		}
	}
	return nil, false
}

func (b *Binding) find(e urex.Endpoint) *connection {
	for i := range b.conns {
		if b.conns[i].used && b.conns[i].endpoint == e {
			return &b.conns[i]
		}
	}
	return nil
}

func (b *Binding) open(e urex.Endpoint, a urex.Admission) {
	for i := range b.conns {
		c := &b.conns[i]
		if c.used {
			continue
		}
		role := zh2.ServerRole
		if a.Outbound {
			role = zh2.ClientRole
		}
		if err := c.core.Reuse(role); err != nil {
			continue
		}
		core, input := c.core, inputBacklog{buf: c.input.buf}
		*c = connection{core: core, input: input, used: true, endpoint: e, conn: a.Conn}
		b.Wake()
		return
	}
	b.reject[b.rejectN] = e
	b.rejectN++
	b.Wake()
}

func (b *Binding) input(e urex.Endpoint, chunk urex.StreamChunk) {
	c := b.find(e)
	if c == nil || c.revoked || c.core.Err() != nil {
		return
	}
	p := chunk.Bytes()
	if c.started && c.input.size == 0 {
		n, err := c.core.Input(p, b.opts.Quantum)
		p = p[n:]
		if err != nil && err != iox.ErrMore && err != iox.ErrWouldBlock {
			b.Wake()
			return
		}
	}
	if len(p) != 0 && !c.input.append(p) {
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
	}
	b.Wake()
}

// FinalizeConn revokes the exact attached incarnation before descriptor reuse.
// It emits no application callbacks and retains all native and protocol loans.
func (b *Binding) FinalizeConn(conn urex.Conn) {
	for i := range b.conns {
		c := &b.conns[i]
		if c.used && c.conn == conn && !c.revoked {
			c.revoked = true
			if c.checking {
				c.core.Revoke(&c.closeCause)
			} else {
				c.core.Revoke(zh2.ErrClosed)
			}
		}
	}
	b.Wake()
}
