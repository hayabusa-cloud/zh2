// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"context"
	"fmt"
	"net"
	"slices"
	"testing"
	"time"

	"code.hybscloud.com/urex"
	"code.hybscloud.com/uring"
	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
)

func dialResident(t testing.TB, addr string) net.Conn {
	t.Helper()
	peer, err := net.DialTimeout("tcp4", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	opening := make([]byte, len(zh2.ClientPreface)+zh2.FrameSize(0))
	n := copy(opening, zh2.ClientPreface)
	zh2.EncodeFrame(opening[n:], zh2.FrameSettings, 0, 0, nil)
	if _, err := peer.Write(opening); err != nil {
		t.Fatal(err)
	}
	return peer
}

func residentPolicy(t *testing.T, residents, records int) *urex.Policy[struct{}] {
	t.Helper()
	p, err := urex.NewPolicy(urex.PolicyOptions[struct{}]{
		Residents: residents, Inbound: residents,
		Reservations: 16 * residents, ControlReservations: 4 * residents,
		Budget: urex.Resources{
			Bytes: 65536 * residents, Blocks: 8 * residents, Records: records, Spans: 8 * residents,
			Requests: 8 * residents, Receipts: 4 * residents, Waiters: 4 * residents,
		},
		ControlReserve: urex.Resources{Requests: 2 * residents},
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func retainResidentData(t *testing.T, rt *urex.Runtime, peer net.Conn, loan *zh2.DataLoan) {
	t.Helper()
	fields := []zh2.Header{{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
	peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders, 1, zh2.NewHpackEncoder(4096).Encode(nil, fields))
	peerInput(t, peer, zh2.FrameData, zh2.FlagEndStream, 1, []byte("held"))
	poll(t, rt, func() bool { return loan.Bytes() != nil })
}

func TestNativeResidentReuseWithRetainedData(t *testing.T) {
	const residents = 3
	p := residentPolicy(t, residents, 4*residents)
	var ready *zh2.Conn
	var loan zh2.DataLoan
	rt, binding := nativeWith(t, h2urex.Options{Residents: residents, Policy: p, Check: p.Check, Core: zh2.Options{
		OnReady: func(c *zh2.Conn) { ready = c },
		OnData: func(_ zh2.StreamRef, chunk zh2.DataChunk, _ bool) {
			var err error
			loan, err = chunk.Retain()
			if err != nil {
				t.Fatal(err)
			}
		},
	}}, nil)
	defer func() { _ = loan.Return() }()
	addr := listen(t, rt)
	open := func() (*zh2.Conn, net.Conn) {
		t.Helper()
		ready = nil
		peer := dialResident(t, addr)
		poll(t, rt, func() bool { return ready != nil })
		return ready, peer
	}
	closeResident := func(c *zh2.Conn) urex.Endpoint {
		t.Helper()
		e, ok := binding.Endpoint(c)
		if !ok {
			t.Fatal("missing endpoint before close")
		}
		c.Abort(zh2.ErrClosed)
		poll(t, rt, func() bool {
			_, attached := binding.Connection(e)
			return !attached
		})
		return e
	}

	first, _ := open()
	second, peer := open()
	oldFirst := closeResident(first)
	poll(t, rt, first.Retired)
	// The higher slot must still receive frames through the hole below it.
	retainResidentData(t, rt, peer, &loan)
	oldSecond := closeResident(second)

	// Both transports can retire while the loan still pins the second core.
	poll(t, rt, func() bool { return p.Stats().Residents == 0 })
	reused, _ := open()
	third, _ := open()
	if reused != first || third == first || third == second {
		t.Fatal("expected reuse of the first core and admission on a third core")
	}
	if second.Retired() || string(loan.Bytes()) != "held" {
		t.Fatal("closed core lost its retained DATA")
	}
	if _, live := binding.Connection(oldFirst); live {
		t.Fatal("retired endpoint resolved to the reused core")
	}
	// The policy has one free slot, but the loan still occupies the last
	// protocol core. The driver must release this admission without opening it.
	before := p.Stats()
	ready = nil
	dialResident(t, addr)
	poll(t, rt, func() bool { return ready != nil || p.Stats().Retired > before.Retired })
	after := p.Stats()
	if ready != nil || after.Admitted != before.Admitted+1 || after.Residents != before.Residents {
		t.Fatal("admission without a free core was not retired")
	}
	if second.Retired() || string(loan.Bytes()) != "held" {
		t.Fatal("refused admission disturbed the retained DATA")
	}
	closeResident(third)
	poll(t, rt, third.Retired)
	if err := loan.Return(); err != nil {
		t.Fatal(err)
	}
	if err := rt.Poll(); err != nil {
		t.Fatal(err)
	}
	afterReturn, _ := open()
	if afterReturn != second {
		t.Fatal("released core was unavailable for the next attachment")
	}
	if _, live := binding.Connection(oldSecond); live {
		t.Fatal("retired endpoint resolved after loan return")
	}
	closeResident(afterReturn)
	closeResident(reused)
	poll(t, rt, func() bool { return afterReturn.Retired() && reused.Retired() })
	if _, live := binding.Endpoint(reused); live {
		t.Fatal("empty binding returned a retired endpoint")
	}
}

// Finalization must retire the transport lookup immediately. The first
// resident still holds DATA when the next transport starts closing.
func TestNativeFinalizationBeforeRetirement(t *testing.T) {
	const residents = 65
	p := residentPolicy(t, residents, residents*4)
	var events urex.ServeMux
	var accepted urex.Conn
	events.OnAccept(func(_ context.Context, c urex.Conn, _ urex.Listener) { accepted = c })
	var ready *zh2.Conn
	var held zh2.DataLoan
	var closed int
	rt, binding := nativeWith(t, h2urex.Options{
		Residents: residents, Policy: p, Check: p.Check, InputBytes: 8192,
		Core: zh2.Options{
			Streams: 1, Commands: 1, CommandBytes: 64, Loans: 1,
			HeaderFields: 4, HeaderBytes: 256, HeaderBlockBytes: 256,
			OnReady: func(c *zh2.Conn) { ready = c },
			OnClose: func(*zh2.Conn, error) { closed++ },
			OnData: func(_ zh2.StreamRef, data zh2.DataChunk, _ bool) {
				var err error
				if held, err = data.Retain(); err != nil {
					t.Fatal(err)
				}
			},
		},
	}, func(bind urex.Middleware) urex.Handler { return bind(&events) })
	defer func() {
		if held.Bytes() != nil {
			_ = held.Return()
		}
	}()
	addr := listen(t, rt)
	var first *zh2.Conn
	var old urex.Endpoint
	for i := range 3 {
		ready = nil
		peer := dialResident(t, addr)
		poll(t, rt, func() bool { return ready != nil })
		e, ok := rt.Endpoint(accepted)
		if got, live := binding.Endpoint(ready); !ok || !live || e != got {
			t.Fatal("missing admission")
		}
		if i == 0 {
			first, old = ready, e
			retainResidentData(t, rt, peer, &held)
		} else if (ready == first) != (i == 2) || e == old {
			t.Fatalf("admission %d: reused first core=%t, reused endpoint=%t", i, ready == first, e == old)
		}
		if err := rt.Close(accepted); err != nil {
			t.Fatal(err)
		}
		if _, ok := binding.Endpoint(ready); ok || !ready.Closed() || closed != i {
			t.Fatal("finalization did not revoke quietly")
		}
		if _, ok := binding.Connection(e); ok {
			t.Fatal("closed endpoint still resolved")
		}
		poll(t, rt, func() bool { return closed == i+1 && p.Stats().Residents == 0 })
		if i < 2 && (first.Retired() || string(held.Bytes()) != "held") {
			t.Fatal("lost retained input")
		}
		if i == 1 {
			if err := held.Return(); err != nil {
				t.Fatal(err)
			}
			// Return wakes the driver. Let it reclaim the resident before dialing again.
			if err := rt.Poll(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// The next byte is ready as soon as the previous one completes. With
// one shared record, immediate renewal would exclude both other peers.
func TestNativeSharedRecordService(t *testing.T) {
	t.Run("dense", func(t *testing.T) { testSharedRecordService(t, [3]int{0, 1, 2}) })
	t.Run("sparse", func(t *testing.T) { testSharedRecordService(t, [3]int{1, 3, 4}) })
	t.Run("separated", func(t *testing.T) { testSharedRecordService(t, [3]int{0, 4, 8}) })
}

func testSharedRecordService(t *testing.T, slots [3]int) {
	const residents, rounds = len(slots), 4
	capacity := slots[residents-1] + 1
	p := residentPolicy(t, capacity, 1)
	var streams [residents]zh2.StreamRef
	var pending [residents]zh2.Ticket
	var sent [residents]int
	var order []int
	send := func(i int) {
		t.Helper()
		ticket, err := streams[i].SendData([]byte{byte(i)}, sent[i]+1 == rounds)
		if err != nil {
			t.Fatal(err)
		}
		pending[i] = ticket
	}
	var ready *zh2.Conn
	opened := 0
	rt, _ := nativeWith(t, h2urex.Options{Residents: capacity, Policy: p, Check: p.Check, Core: zh2.Options{
		Streams: 1, Commands: 1, CommandBytes: 128, HeaderFields: 8, HeaderBytes: 256, HeaderBlockBytes: 256, Loans: 1,
		OnReady: func(c *zh2.Conn) { ready = c },
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
			streams[opened] = s
			opened++
			if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false); err != nil {
				t.Fatal(err)
			}
		},
		OnComplete: func(ticket zh2.Ticket) {
			result, ok := ticket.Observe()
			if err := ticket.Return(); err != nil || !ok || !result.Done || result.Err != nil {
				t.Fatalf("completion %+v, return %v", result, err)
			}
			for i, next := range pending {
				if ticket != next {
					continue
				}
				if result.Written != 1 || result.WireWritten != 10 {
					t.Fatal(result)
				}
				order = append(order, i)
				sent[i]++
				if sent[i] < rounds {
					send(i)
				}
				return
			}
		},
	}}, nil, func(o *uring.Options) { o.Entries = uring.EntriesNano })
	addr := listen(t, rt)
	var peers [residents]net.Conn
	var idle []*zh2.Conn
	for slot := range capacity {
		peer := dialResident(t, addr)
		for range 2 {
			if f := peerOutput(t, rt, peer); f.Type != zh2.FrameSettings {
				t.Fatal(f)
			}
		}
		peerInput(t, peer, zh2.FrameSettings, zh2.FlagACK, 0, nil)
		if slot != slots[opened] {
			idle = append(idle, ready)
			continue
		}
		peers[opened] = peer
		peerRequests(t, peer, 1, 1)
		if f := peerOutput(t, rt, peer); f.Type != zh2.FrameHeaders {
			t.Fatal(f)
		}
		poll(t, rt, func() bool { return p.Stats().Used.Records == 0 })
	}
	// Leave the selected peers in their original slots. The first refusal
	// must rotate service by physical slot even when the scan starts later.
	for _, c := range idle {
		c.Abort(zh2.ErrClosed)
	}
	poll(t, rt, func() bool { return p.Stats().Residents == residents })

	for i := range streams {
		send(i)
	}
	poll(t, rt, func() bool { return len(order) == residents*rounds })
	for n, i := range order {
		if i != n%residents {
			t.Fatalf("shared record service order %v", order)
		}
	}
	for i, peer := range peers {
		for n := range rounds {
			f := peerOutput(t, rt, peer)
			if f.Type != zh2.FrameData || f.StreamID != 1 || len(f.Payload) != 1 ||
				f.Payload[0] != byte(i) || f.HasFlag(zh2.FlagEndStream) != (n+1 == rounds) {
				t.Fatalf("peer %d DATA %d = %+v", i, n, f)
			}
		}
	}
}

type residentLoad struct {
	residents, peak, live int
	placement             string
}

func (l residentLoad) name() string {
	name := fmt.Sprintf("residents=%d/peak=%d/live=%d", l.residents, l.peak, l.live)
	if l.placement != "" {
		name += "/" + l.placement
	}
	return name
}

func residentRuntime(t testing.TB, opts h2urex.Options, peak int, ready func(*zh2.Conn)) (*urex.Runtime, *h2urex.Binding) {
	t.Helper()
	opts.InputBytes = 8192
	opts.Core = zh2.Options{
		Streams: 1, Commands: 1, CommandBytes: 64, Loans: 1,
		HeaderFields: 4, HeaderBytes: 128, HeaderBlockBytes: 128,
		OnReady: ready,
	}
	return nativeWith(t, opts, nil, func(o *uring.Options) {
		o.Entries = uring.EntriesMicro
		if peak >= uring.EntriesMicro {
			o.Entries = uring.EntriesMedium
		}
	})
}

func TestNativeEndpointReuseAcrossSpans(t *testing.T) {
	const residents = 67
	p := residentPolicy(t, residents, 4*residents)
	opts := h2urex.Options{Residents: residents, Policy: p, Check: p.Check}
	var ready *zh2.Conn
	rt, binding := residentRuntime(t, opts, residents, func(c *zh2.Conn) { ready = c })
	addr := listen(t, rt)
	live := make(map[urex.Endpoint]*zh2.Conn, residents)
	var retired []urex.Endpoint
	open := func() urex.Endpoint {
		t.Helper()
		ready = nil
		dialResident(t, addr)
		poll(t, rt, func() bool { return ready != nil })
		e, ok := binding.Endpoint(ready)
		if !ok || live[e] != nil {
			t.Fatal("missing or duplicate admission")
		}
		live[e] = ready
		return e
	}
	check := func() {
		t.Helper()
		for e, want := range live {
			if got, ok := binding.Connection(e); !ok || got != want {
				t.Fatal("lost a live attachment")
			}
			if got, ok := binding.Endpoint(want); !ok || got != e {
				t.Fatal("lost the reverse attachment")
			}
		}
		for _, e := range retired {
			if got, ok := binding.Connection(e); ok || got != nil {
				t.Fatal("retired admission resolved to a live core")
			}
		}
	}
	var ids [residents]urex.Endpoint
	var original [residents]*zh2.Conn
	for i := range ids {
		ids[i] = open()
		original[i] = live[ids[i]]
	}
	check()
	// Join a gap across slots 63 and 64, then trim both ends of the
	// occupied span. On the second pass only the final word has vacancies.
	for _, free := range [][]int{
		{30, 34, 31, 33, 32, 64, 62, 63, residents - 1, 0, 1, 2, 3},
		{residents - 1, 64, 65},
	} {
		for _, i := range free {
			e := ids[i]
			c := live[e]
			c.Abort(zh2.ErrClosed)
			poll(t, rt, func() bool {
				_, attached := binding.Endpoint(c)
				return !attached && c.Retired()
			})
			delete(live, e)
			retired = append(retired, e)
			check()
		}
		// Core retirement can precede the return of native admission capacity.
		poll(t, rt, func() bool { return p.Stats().Residents == len(live) })
		slices.Sort(free)
		for _, i := range free {
			ids[i] = open()
			if live[ids[i]] != original[i] {
				t.Fatalf("did not reuse first available core at slot %d", i)
			}
			check()
		}
	}
}

func (l residentLoad) setup(b *testing.B) (*urex.Runtime, *h2urex.Binding, []*zh2.Conn) {
	b.Helper()
	cores := make([]*zh2.Conn, 0, l.peak)
	opts := h2urex.Options{Residents: l.residents}
	rt, binding := residentRuntime(b, opts, l.peak, func(c *zh2.Conn) { cores = append(cores, c) })
	if l.peak > 0 {
		addr := listen(b, rt)
		for i := range l.peak {
			dialResident(b, addr)
			poll(b, rt, func() bool { return len(cores) == i+1 })
		}
	}
	live, closed := cores[:l.live], cores[l.live:]
	switch l.placement {
	case "last":
		live, closed = cores[l.peak-l.live:], cores[:l.peak-l.live]
	case "ends":
		live, closed = []*zh2.Conn{cores[0], cores[l.peak-1]}, cores[1:l.peak-1]
	}
	for _, c := range closed {
		c.Abort(zh2.ErrClosed)
	}
	poll(b, rt, func() bool {
		for _, c := range closed {
			if _, attached := binding.Endpoint(c); attached || !c.Retired() {
				return false
			}
		}
		return true
	})
	for _, c := range live {
		if _, ok := binding.Endpoint(c); !ok {
			b.Fatal("lost resident during retirement")
		}
	}
	return rt, binding, live
}

func BenchmarkNativeResidentWake(b *testing.B) {
	for _, load := range []residentLoad{
		{1, 0, 0, ""}, {1, 1, 1, ""}, {256, 0, 0, ""},
		{256, 16, 1, ""}, {16, 16, 16, ""}, {256, 96, 1, "last"},
		{256, 96, 96, ""}, {256, 96, 2, "ends"}, {512, 512, 2, "ends"},
	} {
		b.Run(load.name(), func(b *testing.B) {
			rt, binding, _ := load.setup(b)
			b.ReportAllocs()
			for b.Loop() {
				binding.Wake()
				if err := rt.Poll(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkNativeEndpoint(b *testing.B) {
	for _, load := range []residentLoad{
		{1, 1, 1, ""}, {16, 16, 16, ""}, {256, 96, 96, ""},
		{256, 96, 2, "ends"}, {512, 512, 2, "ends"},
	} {
		b.Run(load.name(), func(b *testing.B) {
			_, binding, live := load.setup(b)
			core := live[len(live)-1]
			e, ok := binding.Endpoint(core)
			if !ok {
				b.Fatal("missing endpoint")
			}
			b.ReportAllocs()
			for b.Loop() {
				if got, ok := binding.Endpoint(core); !ok || got != e {
					b.Fatal("wrong admission")
				}
			}
		})
	}
}

func BenchmarkNativeLookup(b *testing.B) {
	for _, load := range []residentLoad{
		{1, 1, 1, ""}, {16, 16, 16, ""}, {256, 96, 96, ""}, {256, 96, 1, "last"},
	} {
		b.Run(load.name(), func(b *testing.B) {
			_, binding, live := load.setup(b)
			core := live[len(live)-1]
			e, ok := binding.Endpoint(core)
			if !ok {
				b.Fatal("missing endpoint")
			}
			b.ReportAllocs()
			for b.Loop() {
				if got, ok := binding.Connection(e); !ok || got != core {
					b.Fatal("wrong endpoint")
				}
			}
		})
		if load.live <= 1 {
			continue
		}
		b.Run(load.name()+"/rotate", func(b *testing.B) {
			_, binding, live := load.setup(b)
			endpoints := make([]urex.Endpoint, len(live))
			for i, core := range live {
				e, ok := binding.Endpoint(core)
				if !ok {
					b.Fatal("missing endpoint")
				}
				endpoints[i] = e
			}
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				if got, ok := binding.Connection(endpoints[i]); !ok || got != live[i] {
					b.Fatal("wrong endpoint")
				}
				i++
				if i == len(live) {
					i = 0
				}
			}
		})
	}
}
