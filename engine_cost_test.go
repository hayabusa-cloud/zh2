// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"encoding/binary"
	"fmt"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

// exchange runs the same owner contract as a byte binding, without sockets.
// Its bounded loop catches failure to quiesce; no test formatting is on-path.
func exchange(a, b *zh2.Conn) error {
	for range 1000 {
		progress := false
		for _, pair := range [2][2]*zh2.Conn{{a, b}, {b, a}} {
			o, err := pair[0].NextOutput()
			if err == iox.ErrWouldBlock || err == zh2.ErrClosed {
				continue
			}
			if err != nil {
				return err
			}
			ready, err := o.Ready()
			if err != nil {
				return err
			}
			if !ready {
				if err = o.Discard(); err != nil {
					return err
				}
				progress = true
				continue
			}
			if err = o.Accept(); err != nil {
				return err
			}
			n, err := pair[1].Input(o.Bytes(), 1)
			if err != nil && err != iox.ErrWouldBlock && err != iox.ErrMore {
				return err
			}
			if err = o.Advance(n, nil); err != nil && err != iox.ErrWouldBlock {
				return err
			}
			progress = true
		}
		if !progress {
			return nil
		}
	}
	return zh2.ErrCapacity
}

func provisionExchange(t testing.TB) func() error {
	t.Helper()
	var callbackErr error
	complete := func(ticket zh2.Ticket) {
		if err := ticket.Return(); err != nil {
			callbackErr = err
		}
	}
	response := []zh2.Header{{Name: ":status", Value: "200"}, {Name: "content-type", Value: "application/octet-stream"}, {Name: "x-literal", Value: "response"}}
	payload := []byte("owned payload")
	server, err := zh2.NewConn(zh2.ServerRole, zh2.Options{OnComplete: complete, OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
		if _, err := s.SendHeaders(response, false); err != nil {
			callbackErr = err
		}
		if _, err := s.SendData(payload, true); err != nil {
			callbackErr = err
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	client, err := zh2.NewConn(zh2.ClientRole, zh2.Options{Check: func(zh2.Event) error { return nil }, OnComplete: complete, OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) {
		loan, err := d.Retain()
		if err != nil {
			callbackErr = err
			return
		}
		if err = loan.Return(); err != nil {
			callbackErr = err
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	fields := append(append([]zh2.Header(nil), requestFields...), zh2.Header{Name: "x-literal", Value: "request"})
	return func() error {
		if err := client.Start(); err != nil {
			return err
		}
		if err := server.Start(); err != nil {
			return err
		}
		for range 3 {
			if _, _, err := client.Request(fields, true); err != nil {
				return err
			}
			if err := exchange(client, server); err != nil {
				return err
			}
		}
		client.Abort(nil)
		server.Abort(nil)
		if err := client.Reuse(zh2.ClientRole); err != nil {
			return err
		}
		if err := server.Reuse(zh2.ServerRole); err != nil {
			return err
		}
		return callbackErr
	}
}

func TestCoreProvisionedAllocations(t *testing.T) {
	checkProvisionedAllocations(t, provisionExchange(t))
}

func checkProvisionedAllocations(t *testing.T, run func() error) {
	t.Helper()
	// ReadMemStats measures the whole process. Use one scheduler processor
	// for both the first exchange and the subsequent serialized exchanges.
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)
	gc := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(gc)
	// Exercise the runtime timer heap before counting. Otherwise the
	// scavenger's first sleep can grow it during a measured exchange.
	time.Sleep(time.Nanosecond)
	// Give the parent test goroutine a chance to park before counting.
	runtime.Gosched()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	start := stats.Mallocs
	if err := run(); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&stats)
	if n := stats.Mallocs - start; n != 0 {
		t.Fatalf("first provisioned exchange allocated %d times", n)
	}
	start = stats.Mallocs
	for range 100 {
		if err := run(); err != nil {
			t.Fatal(err)
		}
	}
	runtime.ReadMemStats(&stats)
	if n := stats.Mallocs - start; n != 0 {
		t.Fatalf("allocation count across 100 reused exchanges = %d, want 0", n)
	}
}

func TestCoreConnectAllocations(t *testing.T) {
	var callbackErr error
	complete := func(ticket zh2.Ticket) {
		if err := ticket.Return(); err != nil {
			callbackErr = err
		}
	}
	server, err := zh2.NewConn(zh2.ServerRole, zh2.Options{EnableConnect: true, OnComplete: complete,
		Check: func(zh2.Event) error { return nil }, OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
			if _, err := s.SendConnectResponse("200", false); err != nil {
				callbackErr = err
			}
			if _, err := s.SendData(nil, true); err != nil {
				callbackErr = err
			}
		}})
	if err != nil {
		t.Fatal(err)
	}
	client, err := zh2.NewConn(zh2.ClientRole, zh2.Options{OnComplete: complete,
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
			if _, err := s.SendData(nil, true); err != nil {
				callbackErr = err
			}
		}})
	if err != nil {
		t.Fatal(err)
	}
	fields := []zh2.Header{{Name: ":method", Value: "CONNECT"}, {Name: ":protocol", Value: "websocket"},
		{Name: ":scheme", Value: "http"}, {Name: ":path", Value: "/"}, {Name: ":authority", Value: "example.test"}}
	checkProvisionedAllocations(t, func() error {
		if err := client.Start(); err != nil {
			return err
		}
		if err := server.Start(); err != nil {
			return err
		}
		if err := exchange(client, server); err != nil {
			return err
		}
		for range 3 {
			if _, _, err := client.Request(fields, false); err != nil {
				return err
			}
			if err := exchange(client, server); err != nil {
				return err
			}
		}
		client.Abort(nil)
		server.Abort(nil)
		if err := client.Reuse(zh2.ClientRole); err != nil {
			return err
		}
		if err := server.Reuse(zh2.ServerRole); err != nil {
			return err
		}
		return callbackErr
	})
}

// One DATA frame and the connection and stream updates it generates.
func receiveGrantCycle(c *zh2.Conn, data []byte, pending int) error {
	if _, err := c.Input(data, 1); err != nil {
		return err
	}
	for range 2 {
		o, err := c.NextOutput()
		if err != nil {
			return err
		}
		if ok, err := o.Ready(); err != nil {
			return err
		} else if !ok {
			return iox.ErrWouldBlock
		}
		if err := o.AcceptAfterInput(pending); err != nil {
			return err
		}
		if err := o.Advance(len(o.Bytes()), nil); err != nil {
			return err
		}
	}
	return nil
}

func TestReceiveGrantAllocations(t *testing.T) {
	c, err := zh2.NewConn(zh2.ServerRole, zh2.Options{Streams: 1, Commands: 1, Loans: 1})
	if err != nil {
		t.Fatal(err)
	}
	open := append([]byte(zh2.ClientPreface), wire(zh2.FrameSettings, 0, 0, nil)...)
	open = append(open, fieldsWire(1, zh2.FlagEndHeaders, requestFields)...)
	data := wire(zh2.FrameData, 0, 1, []byte("a"))
	checkProvisionedAllocations(t, func() error {
		if err := c.Start(); err != nil {
			return err
		}
		if _, err := c.Input(open, 2); err != nil {
			return err
		}
		for range 2 {
			out, err := c.NextOutput()
			if err != nil {
				return err
			}
			if err := out.Advance(len(out.Bytes()), nil); err != nil {
				return err
			}
		}
		for range 3 {
			if err := receiveGrantCycle(c, data, len(data)); err != nil {
				return err
			}
		}
		// Leave two grants waiting for input when this connection ends.
		c.Abort(nil)
		return c.Reuse(zh2.ServerRole)
	})
}

func BenchmarkCoreReceiveGrant(b *testing.B) {
	data := wire(zh2.FrameData, 0, 1, []byte("a"))
	for _, tc := range []struct {
		name    string
		pending int
	}{{"Direct", 0}, {"Queued", len(data)}} {
		b.Run(tc.name, func(b *testing.B) {
			c := rawServer(b, zh2.Options{Streams: 1, Commands: 1, Loans: 1})
			if err := input(b, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := receiveGrantCycle(c, data, tc.pending); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkCoreGrantBurst returns connection and stream credit for active uploads.
// Mixed bursts send empty DATA. Blocked bursts wait for connection credit.
func BenchmarkCoreGrantBurst(b *testing.B) {
	for _, n := range []int{1, 32, 128, 512} {
		for _, mode := range []string{"", "mixed", "blocked"} {
			name := strconv.Itoa(n)
			if mode != "" {
				name += "-" + mode
			}
			b.Run(name, func(b *testing.B) {
				cycle := grantBurst(b, n, mode)
				b.ReportAllocs()
				for b.Loop() {
					if err := cycle(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func exhaustConnectionWindow(t testing.TB, c *zh2.Conn, s zh2.StreamRef) {
	t.Helper()
	// Exhaust the connection, then restore only this stream.
	var buf [256]byte
	for left := 65535; left > 0; left -= len(buf) {
		if _, err := s.SendData(buf[:min(left, len(buf))], false); err != nil {
			t.Fatal(err)
		}
		outputs(t, c)
	}
	if err := input(t, c, wire(zh2.FrameWindowUpdate, 0, s.ID(), zh2.EncodeWindowUpdate(1))); err != nil {
		t.Fatal(err)
	}
}

func grantBurst(t testing.TB, n int, mode string) func() error {
	streams := make([]zh2.StreamRef, 0, n)
	c := rawServer(t, zh2.Options{
		Streams: n, Commands: n, CommandBytes: 256, HeaderBytes: 256,
		HeaderFields: 8, HeaderBlockBytes: 256, Loans: 1, OnComplete: returning(t),
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
			streams = append(streams, s)
		},
	})
	var data []byte
	for i := range n {
		id := uint32(2*i + 1)
		if err := input(t, c, fieldsWire(id, zh2.FlagEndHeaders, requestFields)); err != nil {
			t.Fatal(err)
		}
		data = append(data, wire(zh2.FrameData, 0, id, []byte("x"))...)
	}
	want := n + 1
	if mode != "" {
		for _, s := range streams {
			if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false); err != nil {
				t.Fatal(err)
			}
		}
		outputs(t, c)
	}
	switch mode {
	case "mixed":
		want += n
	case "blocked":
		exhaustConnectionWindow(t, c, streams[0])
		for _, s := range streams {
			if _, err := s.SendData([]byte("x"), false); err != nil {
				t.Fatal(err)
			}
		}
	}
	return func() error {
		if used, err := c.Input(data, n); err != nil || used != len(data) {
			return fmt.Errorf("burst consumed %d/%d: %v", used, len(data), err)
		}
		if mode == "mixed" {
			for _, s := range streams {
				if _, err := s.SendData(nil, false); err != nil {
					return err
				}
			}
		}
		for range want {
			out, err := c.NextOutput()
			if err != nil {
				return err
			}
			if ready, err := out.Ready(); err != nil || !ready {
				return fmt.Errorf("burst ready=%t: %v", ready, err)
			}
			if err := out.Accept(); err != nil {
				return err
			}
			if err := out.Advance(len(out.Bytes()), nil); err != nil {
				return err
			}
		}
		if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
			return fmt.Errorf("burst did not quiesce: %v", err)
		}
		return nil
	}
}

func TestCoreGrantBurstAllocations(t *testing.T) {
	checkProvisionedAllocations(t, grantBurst(t, 128, "mixed"))
	checkProvisionedAllocations(t, grantBurst(t, 128, "blocked"))
}

// BenchmarkCoreGrantWithParkedRequests returns credit on one live response
// while the peer limit prevents more requests from opening.
func BenchmarkCoreGrantWithParkedRequests(b *testing.B) {
	for _, n := range []int{1, 32, 128, 512} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			c := parkedResponseClient(b, n, nil, nil)
			data := wire(zh2.FrameData, 0, 1, []byte("x"))
			b.ReportAllocs()
			for b.Loop() {
				if err := receiveGrantCycle(c, data, 0); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkCoreStreamLookup delivers one empty DATA frame to a live stream.
// The rotating cases use consecutive IDs. The last case shares progressively
// more low bits, ending at the largest client stream ID.
func BenchmarkCoreStreamLookup(b *testing.B) {
	for _, tc := range []struct {
		name    string
		streams int
		shared  bool
	}{
		{"rotate-1", 1, false},
		{"rotate-32", 32, false},
		{"rotate-512", 512, false},
		{"rotate-4096", 4096, false},
		{"shared-bits", 16, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			n := tc.streams
			var received int
			c := rawServer(b, zh2.Options{
				Streams: n, Commands: 1, Loans: 1,
				OnData: func(zh2.StreamRef, zh2.DataChunk, bool) { received++ },
			})
			open := fieldsWire(1, zh2.FlagEndHeaders, requestFields)
			for i := range n {
				id := uint32(2*i + 1)
				if tc.shared {
					id = 1<<(2*i+1) - 1
				}
				binary.BigEndian.PutUint32(open[5:], id)
				if err := input(b, c, open); err != nil {
					b.Fatal(err)
				}
			}
			frame := wire(zh2.FrameData, 0, 0x7fffffff, nil)
			i := 0
			b.ReportAllocs()
			for b.Loop() {
				if !tc.shared {
					binary.BigEndian.PutUint32(frame[5:], uint32(2*i+1))
					i = (i + 1) & (n - 1)
				}
				if consumed, err := c.Input(frame, 1); consumed != len(frame) || err != nil {
					b.Fatalf("DATA consumed %d bytes: %v", consumed, err)
				}
			}
			if received != b.N {
				b.Fatalf("received %d of %d frames", received, b.N)
			}
		})
	}
}

// BenchmarkCoreExchange measures startup, three requests with literal HPACK
// fields, copied response DATA, explicit retention/return and connection reuse.
func BenchmarkCoreExchange(b *testing.B) {
	run := provisionExchange(b)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := run(); err != nil {
			b.Fatal(err)
		}
	}
}

// Repeated 103 responses keep the same stream open. Encode one literal
// field block before timing so later iterations do the same decoding work.
func provisionEarlyHints(t testing.TB, size int, split bool) func() error {
	t.Helper()
	link := "</" + strings.Repeat("a", size) + ">; rel=preload"
	delivered := false
	c := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t),
		OnHeaders: func(_ zh2.StreamRef, fields []zh2.Header, end bool) {
			delivered = !end && len(fields) == 2 && len(fields[1].Value) == len(link)
		},
	})
	s, _, err := c.Request(requestFields, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := exchange(c, core(t, zh2.ServerRole, zh2.Options{})); err != nil {
		t.Fatal(err)
	}
	enc := zh2.NewHpackEncoder(4096)
	enc.SetHuffman(false)
	block := enc.Encode(nil, []zh2.Header{{Name: ":status", Value: "103"}, {Name: "link", Value: link}})
	var frames []byte
	if split {
		mid := len(block) / 2
		frames = wire(zh2.FrameHeaders, 0, s.ID(), block[:mid])
		frames = append(frames, wire(zh2.FrameContinuation, zh2.FlagEndHeaders, s.ID(), block[mid:])...)
	} else {
		frames = wire(zh2.FrameHeaders, zh2.FlagEndHeaders, s.ID(), block)
	}
	return func() error {
		delivered = false
		if n, err := c.Input(frames, 2); err != nil || n != len(frames) || !delivered {
			t.Fatalf("received %d of %d bytes, delivered=%v, err=%v", n, len(frames), delivered, err)
		}
		return nil
	}
}

func TestCoreFieldBlockAllocations(t *testing.T) {
	for _, split := range []bool{false, true} {
		checkProvisionedAllocations(t, provisionEarlyHints(t, 12<<10, split))
	}
}

func BenchmarkCoreFieldBlock(b *testing.B) {
	for _, tc := range []struct {
		name  string
		size  int
		split bool
	}{
		{"short", 24, false},
		{"large", 12 << 10, false},
		{"continued", 12 << 10, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			run := provisionEarlyHints(b, tc.size, tc.split)
			b.ReportAllocs()
			for b.Loop() {
				if err := run(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkCoreHeaderTable keeps one client and server alive across requests.
// Each response echoes a field from the request. Changing values eventually
// evict earlier entries in both directions.
func BenchmarkCoreHeaderTable(b *testing.B) {
	for _, tc := range []struct {
		name string
		size int
	}{
		{"repeated", 0},
		{"rotating", 24},
		{"large", 1024},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var values [256]string
			for i := range values {
				values[i] = "stable"
				if tc.size != 0 {
					values[i] = fmt.Sprintf("%0*x", tc.size, i)
				}
			}
			req := append(append([]zh2.Header(nil), requestFields...), zh2.Header{Name: "x-version"})
			res := []zh2.Header{{Name: ":status", Value: "204"}, {Name: "x-version"}}
			complete := func(ticket zh2.Ticket) {
				if err := ticket.Return(); err != nil {
					b.Fatal(err)
				}
			}
			var replies int
			client, err := zh2.NewConn(zh2.ClientRole, zh2.Options{OnComplete: complete,
				OnHeaders: func(_ zh2.StreamRef, h []zh2.Header, end bool) {
					if !end || len(h) != 2 || h[1] != req[len(req)-1] {
						b.Fatal("incorrect response")
					}
					replies++
				}})
			if err != nil {
				b.Fatal(err)
			}
			server, err := zh2.NewConn(zh2.ServerRole, zh2.Options{OnComplete: complete,
				OnHeaders: func(s zh2.StreamRef, h []zh2.Header, _ bool) {
					res[1] = h[len(h)-1]
					_, err := s.SendHeaders(res, true)
					res[1] = zh2.Header{}
					if err != nil {
						b.Fatal(err)
					}
				}})
			if err != nil {
				b.Fatal(err)
			}
			if err := client.Start(); err != nil {
				b.Fatal(err)
			}
			if err := server.Start(); err != nil {
				b.Fatal(err)
			}
			step := func() {
				before := replies
				req[len(req)-1].Value = values[before%len(values)]
				if _, _, err := client.Request(req, true); err != nil {
					b.Fatal(err)
				}
				if err := exchange(client, server); err != nil || replies != before+1 {
					b.Fatalf("exchange finished with %d replies: %v", replies-before, err)
				}
			}
			for range values {
				step()
			}
			b.ReportAllocs()
			for b.Loop() {
				step()
			}
		})
	}
}

// BenchmarkCoreRequestAdmission measures one request and its local reset
// before transport admission, or one refusal with a queued request.
func BenchmarkCoreRequestAdmission(b *testing.B) {
	for _, tc := range []struct {
		name    string
		streams int
		limit   uint32
	}{
		{"default-32", 32, ^uint32(0)},
		{"default-4096", 4096, ^uint32(0)},
		{"limit-100-of-4096", 4096, 100},
		{"limit-1-reached", 4096, 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			c := core(b, zh2.ClientRole, zh2.Options{
				Streams: tc.streams, Commands: 2, CommandBytes: 256, HeaderFields: 8,
				HeaderBytes: 256, HeaderBlockBytes: 256, Loans: 1,
			})
			if tc.limit != ^uint32(0) {
				peerLimit(b, c, tc.limit)
			}
			b.ReportAllocs()
			if tc.limit == 1 {
				if _, _, err := c.Request(requestFields, true); err != nil {
					b.Fatal(err)
				}
				for b.Loop() {
					if _, _, err := c.Request(requestFields, true); err != iox.ErrWouldBlock {
						b.Fatalf("request at peer limit returned %v", err)
					}
				}
				return
			}
			for b.Loop() {
				s, ticket, err := c.Request(requestFields, true)
				if err != nil {
					b.Fatal(err)
				}
				if err := s.Reset(zh2.ErrCodeCancel); err != nil {
					b.Fatal(err)
				}
				if err := ticket.Return(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkCorePeerReset runs an opening request followed by RST_STREAM.
// The response can have zero, one, or several commands awaiting output.
func BenchmarkCorePeerReset(b *testing.B) {
	for _, slots := range []int{64, 4096} {
		for _, pending := range []int{0, 1, 3} {
			b.Run("slots="+strconv.Itoa(slots)+"/pending="+strconv.Itoa(pending), func(b *testing.B) {
				response := []zh2.Header{{Name: ":status", Value: "200"}}
				var resets int
				c := rawServer(b, zh2.Options{
					Streams: 1, Commands: slots, CommandBytes: 256, Loans: 1,
					HeaderFields: 8, HeaderBytes: 256, HeaderBlockBytes: 256,
					OnComplete: returning(b),
					OnReset:    func(zh2.StreamRef, uint32) { resets++ },
					OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
						if pending == 0 {
							return
						}
						if _, err := s.SendHeaders(response, false); err != nil {
							b.Fatal(err)
						}
						for i := 1; i < pending; i++ {
							if _, err := s.SendData(nil, false); err != nil {
								b.Fatal(err)
							}
						}
					},
				})
				open := fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, requestFields)
				reset := wire(zh2.FrameRSTStream, 0, 1, []byte{0, 0, 0, byte(zh2.ErrCodeCancel)})
				frames := append(open, reset...)
				id := uint32(1)
				b.ReportAllocs()
				for b.Loop() {
					binary.BigEndian.PutUint32(frames[5:9], id)
					binary.BigEndian.PutUint32(frames[len(open)+5:], id)
					if n, err := c.Input(frames, 2); n != len(frames) || err != nil {
						b.Fatalf("request and reset: n=%d err=%v", n, err)
					}
					id += 2
				}
				if resets != b.N {
					b.Fatalf("observed %d resets for %d requests", resets, b.N)
				}
			})
		}
	}
}

// BenchmarkCoreRequestAdmissionAfterBurst keeps the last slot occupied after
// a full pool drains. Every refusal must account for a stream beyond the holes.
func BenchmarkCoreRequestAdmissionAfterBurst(b *testing.B) {
	const n = 512
	c := core(b, zh2.ClientRole, zh2.Options{
		Streams: n, Commands: n, CommandBytes: 256, HeaderFields: 8,
		HeaderBytes: 256, HeaderBlockBytes: 256, Loans: 1, OnComplete: returning(b),
	})
	var streams [n]zh2.StreamRef
	for i := range streams {
		s, _, err := c.Request(requestFields, true)
		if err != nil {
			b.Fatal(err)
		}
		streams[i] = s
	}
	for _, s := range streams[:n-1] {
		if err := s.Reset(zh2.ErrCodeCancel); err != nil {
			b.Fatal(err)
		}
	}
	peerLimit(b, c, 1)
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := c.Request(requestFields, true); err != iox.ErrWouldBlock {
			b.Fatalf("request at peer limit returned %v", err)
		}
	}
}

// BenchmarkCoreHeldTickets exchanges a request and a final response with one
// free command slot per endpoint. Earlier completed tickets occupy the prefix.
func BenchmarkCoreHeldTickets(b *testing.B) {
	for _, held := range []int{0, 63, 511} {
		b.Run(strconv.Itoa(held), func(b *testing.B) {
			opts := zh2.Options{Streams: 1, Commands: held + 1, CommandBytes: 256, HeaderFields: 8,
				HeaderBytes: 256, HeaderBlockBytes: 256, Loans: 1}
			client := core(b, zh2.ClientRole, opts)
			fields := []zh2.Header{{Name: ":status", Value: "204"}}
			var response zh2.Ticket
			opts.OnHeaders = func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
				var err error
				response, err = s.SendHeaders(fields, true)
				if err != nil {
					b.Fatal(err)
				}
			}
			server := core(b, zh2.ServerRole, opts)
			if err := exchange(client, server); err != nil {
				b.Fatal(err)
			}
			request := func() zh2.Ticket {
				_, ticket, err := client.Request(requestFields, true)
				if err != nil {
					b.Fatal(err)
				}
				if err := exchange(client, server); err != nil {
					b.Fatal(err)
				}
				return ticket
			}
			for range held {
				request()
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := request().Return(); err != nil {
					b.Fatal(err)
				}
				if err := response.Return(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkCoreBlockedOutputWithHeldTickets measures a blocked service attempt
// on one stream. Completed tickets continue to occupy their command slots.
func BenchmarkCoreBlockedOutputWithHeldTickets(b *testing.B) {
	for _, held := range []int{0, 63, 511} {
		b.Run(strconv.Itoa(held), func(b *testing.B) {
			c := core(b, zh2.ClientRole, zh2.Options{Streams: 1, Commands: held + 1, CommandBytes: 256,
				HeaderFields: 8, HeaderBytes: 256, HeaderBlockBytes: 256, Loans: 1})
			settings := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: 0}})
			if err := input(b, c, wire(zh2.FrameSettings, 0, 0, settings)); err != nil {
				b.Fatal(err)
			}
			s, opening, err := c.Request(requestFields, false)
			if err != nil {
				b.Fatal(err)
			}
			outputs(b, c)
			if err := opening.Return(); err != nil {
				b.Fatal(err)
			}
			for range held {
				if _, err := s.SendData(nil, false); err != nil {
					b.Fatal(err)
				}
				outputs(b, c)
			}
			if _, err := s.SendData([]byte{'x'}, false); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
					b.Fatalf("blocked output returned %v", err)
				}
			}
		})
	}
}

// BenchmarkCoreHeldLoans delivers empty DATA while a fixed number of loans
// are held. A successful retention is returned before the next frame.
func BenchmarkCoreHeldLoans(b *testing.B) {
	for _, tc := range []struct{ slots, held int }{{16, 0}, {16, 15}, {256, 255}, {256, 256}} {
		b.Run("slots="+strconv.Itoa(tc.slots)+"/held="+strconv.Itoa(tc.held), func(b *testing.B) {
			var loan zh2.DataLoan
			var retainErr error
			c := rawServer(b, zh2.Options{Loans: tc.slots, OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) {
				loan, retainErr = d.Retain()
			}})
			if err := input(b, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
				b.Fatal(err)
			}
			frame := wire(zh2.FrameData, 0, 1, nil)
			held := make([]zh2.DataLoan, tc.held)
			for i := range held {
				if err := input(b, c, frame); err != nil || retainErr != nil {
					b.Fatalf("filling pool: input=%v retain=%v", err, retainErr)
				}
				held[i] = loan
			}
			var want error
			if tc.held == tc.slots {
				want = iox.ErrWouldBlock
			}
			b.ReportAllocs()
			for b.Loop() {
				n, err := c.Input(frame, 1)
				if n != len(frame) || err != nil || retainErr != want {
					b.Fatalf("input=%d, %v; retain=%v, want %v", n, err, retainErr, want)
				}
				if retainErr == nil {
					if err := loan.Return(); err != nil {
						b.Fatal(err)
					}
				}
			}
			for _, l := range held {
				if err := l.Return(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// blockedClient queues one nonempty DATA command per stream after the
// peer has set its initial stream window to zero.
func blockedClient(b *testing.B, n int) *zh2.Conn {
	c := core(b, zh2.ClientRole, zh2.Options{
		Streams: n, Commands: n, CommandBytes: 256, HeaderFields: 8,
		HeaderBytes: 256, HeaderBlockBytes: 256, Loans: 1, OnComplete: returning(b),
	})
	settings := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: 0}})
	if err := input(b, c, wire(zh2.FrameSettings, 0, 0, settings)); err != nil {
		b.Fatal(err)
	}
	streams := make([]zh2.StreamRef, n)
	for i := range streams {
		s, _, err := c.Request(requestFields, false)
		if err != nil {
			b.Fatal(err)
		}
		streams[i] = s
	}
	for {
		out, err := c.NextOutput()
		if err == iox.ErrWouldBlock {
			break
		}
		if err != nil {
			b.Fatal(err)
		}
		if err := out.Advance(len(out.Bytes()), nil); err != nil {
			b.Fatal(err)
		}
	}
	for _, s := range streams {
		if _, err := s.SendData([]byte{'x'}, false); err != nil {
			b.Fatal(err)
		}
	}
	return c
}

// BenchmarkCoreBlockedOutput measures repeated visits without a state change.
func BenchmarkCoreBlockedOutput(b *testing.B) {
	for _, n := range []int{1, 16, 128, 512} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			c := blockedClient(b, n)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
					b.Fatalf("blocked output returned %v", err)
				}
			}
		})
	}
}

// BenchmarkCoreBlockedOutputAfterData consumes empty DATA while the
// peer's stream limit keeps later requests waiting.
func BenchmarkCoreBlockedOutputAfterData(b *testing.B) {
	for _, n := range []int{1, 16, 128, 512} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			c := parkedResponseClient(b, n, nil, nil)
			frame := wire(zh2.FrameData, 0, 1, nil)
			b.ReportAllocs()
			for b.Loop() {
				if used, err := c.Input(frame, 1); used != len(frame) || err != nil {
					b.Fatalf("DATA consumed %d bytes, err=%v", used, err)
				}
				if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
					b.Fatalf("blocked output returned %v", err)
				}
			}
		})
	}
}

// BenchmarkCoreBlockedOutputAfterLoan returns an unpadded, empty DATA
// loan and checks output while the peer limit blocks new requests.
func BenchmarkCoreBlockedOutputAfterLoan(b *testing.B) {
	for _, n := range []int{1, 16, 128, 512} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			var loan zh2.DataLoan
			c := parkedLoanClient(b, n, nil, &loan)
			frame := wire(zh2.FrameData, 0, 1, nil)
			b.ReportAllocs()
			for b.Loop() {
				if used, err := c.Input(frame, 1); used != len(frame) || err != nil {
					b.Fatalf("DATA consumed %d bytes, err=%v", used, err)
				}
				if err := loan.Return(); err != nil {
					b.Fatal(err)
				}
				if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
					b.Fatalf("blocked output returned %v", err)
				}
			}
		})
	}
}

// BenchmarkCoreBlockedOutputAfterUpdate increases an already positive
// connection window. Neither blocked DATA nor a queued opening can use it.
func BenchmarkCoreBlockedOutputAfterUpdate(b *testing.B) {
	run := func(b *testing.B, c *zh2.Conn) {
		update := wire(zh2.FrameWindowUpdate, 0, 0, zh2.EncodeWindowUpdate(1))
		b.ReportAllocs()
		for b.Loop() {
			if used, err := c.Input(update, 1); used != len(update) || err != nil {
				b.Fatalf("window update consumed %d bytes, err=%v", used, err)
			}
			if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
				b.Fatalf("blocked output returned %v", err)
			}
		}
	}
	for _, n := range []int{1, 16, 128, 512} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			run(b, blockedClient(b, n))
		})
		b.Run("openings-"+strconv.Itoa(n), func(b *testing.B) {
			c := core(b, zh2.ClientRole, zh2.Options{
				Streams: n, Commands: n, CommandBytes: 256, HeaderFields: 8,
				HeaderBytes: 256, HeaderBlockBytes: 256, Loans: 1,
			})
			peerLimit(b, c, uint32(n))
			outputs(b, c)
			for range n {
				if _, _, err := c.Request(requestFields, true); err != nil {
					b.Fatal(err)
				}
			}
			peerLimit(b, c, 0)
			if fs := outputs(b, c); len(fs) != 1 || fs[0].Type != zh2.FrameSettings || !fs[0].HasFlag(zh2.FlagACK) {
				b.Fatalf("expected only the SETTINGS acknowledgment, got %v", fs)
			}
			run(b, c)
		})
	}
}

func BenchmarkFrameEncodeDirect(b *testing.B) {
	for _, direct := range []bool{false, true} {
		name := "codec"
		if direct {
			name = "direct"
		}
		b.Run(name, func(b *testing.B) {
			var dst [1033]byte
			var src [1024]byte
			b.ReportAllocs()
			b.SetBytes(int64(len(src)))
			for b.Loop() {
				if direct {
					dst[0], dst[1], dst[2] = 0, 4, 0
					dst[3], dst[4] = zh2.FrameData, zh2.FlagEndStream
					dst[5], dst[6], dst[7], dst[8] = 0, 0, 0, 1
					copy(dst[9:], src[:])
				} else {
					zh2.EncodeFrame(dst[:], zh2.FrameData, zh2.FlagEndStream, 1, src[:])
				}
			}
			runtime.KeepAlive(dst)
		})
	}
}

func BenchmarkCoreRetirement(b *testing.B) {
	for _, n := range []int{1, 32, 256} {
		for _, state := range []string{"settled", "held-loan"} {
			b.Run(state+"/"+strconv.Itoa(n), func(b *testing.B) {
				var loan zh2.DataLoan
				c := rawServer(b, zh2.Options{
					Streams: 1, Commands: n, Loans: n, CommandBytes: 256, HeaderBytes: 256,
					HeaderFields: 8, HeaderBlockBytes: 256,
					OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) {
						var err error
						loan, err = d.Retain()
						if err != nil {
							b.Fatal(err)
						}
					},
				})
				if err := input(b, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
					b.Fatal(err)
				}
				if err := input(b, c, wire(zh2.FrameData, 0, 1, []byte("held"))); err != nil {
					b.Fatal(err)
				}
				c.Abort(zh2.ErrClosed)
				b.ReportAllocs()
				if state == "settled" {
					if err := loan.Return(); err != nil {
						b.Fatal(err)
					}
					for b.Loop() {
						if !c.Retired() {
							b.Fatal("retired connection still held")
						}
					}
					return
				}
				b.Cleanup(func() {
					if err := loan.Return(); err != nil {
						b.Fatal(err)
					}
				})
				for b.Loop() {
					c.Abort(nil)
					if c.Retired() {
						b.Fatal("held loan retired")
					}
				}
			})
		}
	}
}

// Open the requests before retiring the oldest streams. The last survivor
// stays at the high end of the initialized prefix.
func clientAfterBurst(t testing.TB, peak, live, commands int) (*zh2.Conn, zh2.StreamRef) {
	t.Helper()
	c := core(t, zh2.ClientRole, zh2.Options{
		Streams: max(32, peak), Commands: commands, OnComplete: returning(t),
	})
	peerLimit(t, c, uint32(peak))
	outputs(t, c)
	var last zh2.StreamRef
	for range peak {
		s, _, err := c.Request(requestFields, false)
		if err != nil {
			t.Fatal(err)
		}
		last = s
		outputs(t, c)
	}
	for i := range peak - live {
		if err := input(t, c, wire(zh2.FrameRSTStream, 0, uint32(2*i+1), zh2.EncodeRSTStream(zh2.ErrCodeCancel))); err != nil {
			t.Fatal(err)
		}
	}
	return c, last
}

// BenchmarkCorePeerGoAway measures a repeated peer cutoff after a burst.
// All remaining requests were admitted within the cutoff.
func BenchmarkCorePeerGoAway(b *testing.B) {
	for _, tc := range []struct{ peak, live int }{{1, 1}, {512, 512}, {512, 1}, {4096, 1}} {
		b.Run(fmt.Sprintf("peak-%d-live-%d", tc.peak, tc.live), func(b *testing.B) {
			c, last := clientAfterBurst(b, tc.peak, tc.live, 1)
			frame := wire(zh2.FrameGoAway, 0, 0, zh2.EncodeGoAway(last.ID(), zh2.ErrCodeNoError))
			if err := input(b, c, frame); err != nil {
				b.Fatal(err)
			}
			outputs(b, c)
			b.ReportAllocs()
			for b.Loop() {
				if n, err := c.Input(frame, 1); n != len(frame) || err != nil {
					b.Fatalf("consumed %d bytes: %v", n, err)
				}
			}
			if !last.Valid() {
				b.Fatal("cutoff refused an admitted request")
			}
		})
	}
}

// Each successive peer cutoff refuses another batch of open requests.
func peerGoAwayCycle(t testing.TB, count, step int) func() error {
	t.Helper()
	refused := 0
	c, err := zh2.NewConn(zh2.ClientRole, zh2.Options{
		Streams: count, Commands: 1, OnComplete: returning(t),
		OnReset: func(_ zh2.StreamRef, code uint32) {
			if code == zh2.ErrCodeRefusedStream {
				refused++
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	settings := wire(zh2.FrameSettings, 0, 0, zh2.EncodeSettings([]zh2.Setting{
		{ID: zh2.SettingsMaxConcurrentStreams, Value: uint32(count)},
	}))
	var cuts [][]byte
	for left := count; left > 0; left -= step {
		last := uint32(max(0, 2*(left-step)-1))
		cuts = append(cuts, wire(zh2.FrameGoAway, 0, 0, zh2.EncodeGoAway(last, zh2.ErrCodeNoError)))
	}
	send := func() error {
		o, err := c.NextOutput()
		if err != nil {
			return err
		}
		return o.Advance(len(o.Bytes()), nil)
	}
	return func() error {
		refused = 0
		if err := c.Start(); err != nil {
			return err
		}
		if _, err := c.Input(settings, 1); err != nil {
			return err
		}
		for range 3 { // client preface, SETTINGS, ACK
			if err := send(); err != nil {
				return err
			}
		}
		for range count {
			if _, _, err := c.Request(requestFields, false); err != nil {
				return err
			}
			if err := send(); err != nil {
				return err
			}
		}
		for _, frame := range cuts {
			if _, err := c.Input(frame, 1); err != nil {
				return err
			}
		}
		if err := send(); err != nil { // local GOAWAY
			return err
		}
		if !c.Drained() || refused != count {
			return fmt.Errorf("drained=%t, refused %d of %d requests", c.Drained(), refused, count)
		}
		c.Abort(nil)
		return c.Reuse(zh2.ClientRole)
	}
}

func TestCoreGoAwayCycleAllocations(t *testing.T) {
	checkProvisionedAllocations(t, peerGoAwayCycle(t, 128, 2))
}

func BenchmarkCoreGoAwayCycle(b *testing.B) {
	const count = 512
	for _, step := range []int{1, 2, count} {
		b.Run("requests-per-frame-"+strconv.Itoa(step), func(b *testing.B) {
			run := peerGoAwayCycle(b, count, step)
			b.ReportAllocs()
			for b.Loop() {
				if err := run(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkCoreDrained measures the owner's drain check after GOAWAY.
// When one stream remains, it occupies the last slot used by the burst.
func BenchmarkCoreDrained(b *testing.B) {
	for _, tc := range []struct {
		peak, live int
	}{{1, 1}, {512, 512}, {512, 1}, {4096, 1}, {4096, 0}} {
		b.Run(fmt.Sprintf("peak-%d-live-%d", tc.peak, tc.live), func(b *testing.B) {
			c, _ := clientAfterBurst(b, tc.peak, tc.live, 1)
			if err := c.Drain(time.Time{}); err != nil {
				b.Fatal(err)
			}
			outputs(b, c)
			want := tc.live == 0
			b.ReportAllocs()
			for b.Loop() {
				if c.Drained() != want {
					b.Fatalf("expected drained=%t", want)
				}
			}
		})
	}
}

// BenchmarkCoreStreamService applies a stream window increment, then checks
// for eligible output. The last stream stays open as earlier slots turn over.
func BenchmarkCoreStreamService(b *testing.B) {
	for _, tc := range []struct {
		peak, live int
	}{{1, 1}, {32, 32}, {512, 1}, {512, 32}, {512, 512}} {
		b.Run(fmt.Sprintf("peak-%d-live-%d", tc.peak, tc.live), func(b *testing.B) {
			c, last := clientAfterBurst(b, tc.peak, tc.live, 1)
			frame := wire(zh2.FrameWindowUpdate, 0, last.ID(), []byte{0, 0, 0, 1})
			b.ReportAllocs()
			for b.Loop() {
				if n, err := c.Input(frame, 1); n != len(frame) || err != nil {
					b.Fatalf("input consumed %d bytes: %v", n, err)
				}
				if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
					b.Fatalf("unexpected output: %v", err)
				}
			}
		})
	}
}

// One byte of connection credit arrives after each blocked probe. Keep all
// stream windows positive so only connection credit can change the winner.
func creditStep(t testing.TB, n, size int) func() error {
	t.Helper()
	c := core(t, zh2.ClientRole, zh2.Options{
		Streams: n, Commands: n, CommandBytes: 256, HeaderFields: 8,
		HeaderBytes: 256, HeaderBlockBytes: 256, Loans: 1, OnComplete: returning(t),
	})
	peerLimit(t, c, uint32(n))
	outputs(t, c)
	streams := make([]zh2.StreamRef, n)
	updates := make([][]byte, n)
	for i := range streams {
		s, _, err := c.Request(requestFields, false)
		if err != nil {
			t.Fatal(err)
		}
		outputs(t, c)
		streams[i] = s
		updates[i] = append(wire(zh2.FrameWindowUpdate, 0, s.ID(), zh2.EncodeWindowUpdate(1)),
			wire(zh2.FrameWindowUpdate, 0, 0, zh2.EncodeWindowUpdate(1))...)
	}
	exhaustConnectionWindow(t, c, streams[0])
	body := make([]byte, size)
	for _, s := range streams {
		if _, err := s.SendData(body, false); err != nil {
			t.Fatal(err)
		}
	}
	i, left := 0, size
	return func() error {
		if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
			return fmt.Errorf("expected blocked output, got %v", err)
		}
		if used, err := c.Input(updates[i], 2); err != nil || used != len(updates[i]) {
			return fmt.Errorf("credit input consumed %d: %v", used, err)
		}
		out, err := c.NextOutput()
		if err != nil {
			return err
		}
		f, _, err := zh2.ParseFrame(out.Bytes())
		if err != nil || f.Type != zh2.FrameData || f.StreamID != streams[i].ID() || len(f.Payload) != 1 {
			return fmt.Errorf("expected one DATA byte on %d, got %+v, %v", streams[i].ID(), f, err)
		}
		if err = out.Accept(); err != nil {
			return err
		}
		if err = out.Advance(len(out.Bytes()), nil); err != nil {
			return err
		}
		left--
		if left == 0 {
			if _, err := streams[i].SendData(body, false); err != nil {
				return err
			}
			left = size
			i = (i + 1) % n
		}
		return nil
	}
}

func TestCoreCreditStepAllocations(t *testing.T) {
	for _, size := range []int{1, 256} {
		step := creditStep(t, 65, size)
		if got := testing.AllocsPerRun(1024, func() {
			if err := step(); err != nil {
				t.Fatal(err)
			}
		}); got != 0 {
			t.Fatalf("command size %d: %v allocs/step", size, got)
		}
	}
}

func BenchmarkCoreCreditStep(b *testing.B) {
	for _, n := range []int{1, 32, 512} {
		for _, size := range []int{1, 256} {
			b.Run(fmt.Sprintf("streams-%d/bytes-%d", n, size), func(b *testing.B) {
				step := creditStep(b, n, size)
				b.ReportAllocs()
				for b.Loop() {
					if err := step(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// BenchmarkCoreReadyOutput keeps a fixed set of commands ready. Each empty
// DATA frame goes to the back of the queue without consuming credit. The
// oldest command may need stream credit, connection credit or permission
// to open a new stream.
func BenchmarkCoreReadyOutput(b *testing.B) {
	for _, tc := range []struct {
		live, ready int
		state       string
	}{
		{1, 1, ""}, {32, 1, ""}, {32, 32, ""},
		{512, 1, ""}, {512, 512, ""},
		{512, 1, "parked"}, {512, 511, "parked"},
		{32, 31, "connection"}, {512, 1, "connection"}, {512, 511, "connection"},
		{512, 1, "opening"}, {512, 511, "opening"},
		{32, 32, "peer-end"}, {512, 512, "peer-end"},
	} {
		name := fmt.Sprintf("live-%d-ready-%d", tc.live, tc.ready)
		if tc.state != "" {
			name += "-" + tc.state
		}
		b.Run(name, func(b *testing.B) {
			c := core(b, zh2.ClientRole, zh2.Options{
				Streams: tc.live, Commands: tc.live, CommandBytes: 256, HeaderFields: 8,
				HeaderBytes: 256, HeaderBlockBytes: 256, Loans: 1, OnComplete: returning(b),
			})
			peerLimit(b, c, uint32(tc.live))
			outputs(b, c)
			var first zh2.StreamRef
			ready := make([]zh2.StreamRef, 0, tc.ready)
			for i := range tc.live {
				if i == 0 && tc.state == "opening" {
					continue // Reserve one slot for the pending request.
				}
				s, _, err := c.Request(requestFields, false)
				if err != nil {
					b.Fatal(err)
				}
				outputs(b, c)
				if i == 0 {
					first = s
				}
				if i >= tc.live-tc.ready {
					ready = append(ready, s)
				}
			}
			switch tc.state {
			case "opening":
				if _, _, err := c.Request(requestFields, false); err != nil {
					b.Fatal(err)
				}
				peerLimit(b, c, uint32(tc.live-1))
				if fs := outputs(b, c); len(fs) != 1 || fs[0].Type != zh2.FrameSettings {
					b.Fatalf("expected only SETTINGS acknowledgment, got %v", fs)
				}
			case "peer-end":
				// The peer finishes before we send either window update.
				for _, frame := range [][]byte{
					wire(zh2.FrameHeaders, zh2.FlagEndHeaders, first.ID(), []byte{0x88}),
					wire(zh2.FrameData, 0, first.ID(), []byte("x")),
					wire(zh2.FrameData, zh2.FlagEndStream, first.ID(), nil),
				} {
					if err := input(b, c, frame); err != nil {
						b.Fatal(err)
					}
				}
				if f := outputs(b, c); len(f) != 1 || f[0].Type != zh2.FrameWindowUpdate || f[0].StreamID != 0 {
					b.Fatalf("expected only connection credit, got %v", f)
				}
			case "parked", "connection":
				if tc.state == "connection" {
					exhaustConnectionWindow(b, c, first)
				} else {
					settings := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: 0}})
					if err := input(b, c, wire(zh2.FrameSettings, 0, 0, settings)); err != nil {
						b.Fatal(err)
					}
					outputs(b, c)
				}
				if _, err := first.SendData([]byte{1}, false); err != nil {
					b.Fatal(err)
				}
			}
			for _, s := range ready {
				if _, err := s.SendData(nil, false); err != nil {
					b.Fatal(err)
				}
			}
			i := 0
			b.ReportAllocs()
			for b.Loop() {
				out, err := c.NextOutput()
				if err != nil {
					b.Fatal(err)
				}
				if err := out.Advance(len(out.Bytes()), nil); err != nil {
					b.Fatal(err)
				}
				if _, err := ready[i].SendData(nil, false); err != nil {
					b.Fatal(err)
				}
				i = (i + 1) % len(ready)
			}
		})
	}
}

// BenchmarkCoreStreamAdmission keeps every slot but the last in use.
func BenchmarkCoreStreamAdmission(b *testing.B) {
	for _, n := range []int{32, 512, 4096} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			c := core(b, zh2.ClientRole, zh2.Options{
				Streams: n, Commands: 1, OnComplete: returning(b),
			})
			peerLimit(b, c, uint32(n))
			outputs(b, c)
			for range n - 1 {
				if _, _, err := c.Request(requestFields, true); err != nil {
					b.Fatal(err)
				}
				outputs(b, c)
			}
			b.ReportAllocs()
			for b.Loop() {
				s, _, err := c.Request(requestFields, true)
				if err != nil {
					b.Fatal(err)
				}
				if err := s.Reset(zh2.ErrCodeCancel); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkCoreSettingsWindow applies one SETTINGS frame and writes its ACK.
// The frame alternates the initial window after a burst of requests.
func BenchmarkCoreSettingsWindow(b *testing.B) {
	for _, tc := range []struct{ peak, live, changes int }{
		{1, 1, 1}, {32, 32, 1}, {512, 512, 1}, {512, 1, 1}, {512, 32, 1},
		{32, 32, 16}, {512, 512, 16}, {32, 32, 512}, {512, 512, 512},
	} {
		name := fmt.Sprintf("streams-%d/changes-%d", tc.live, tc.changes)
		if tc.live < tc.peak {
			name += fmt.Sprintf("/peak-%d", tc.peak)
		}
		b.Run(name, func(b *testing.B) {
			c, _ := clientAfterBurst(b, tc.peak, tc.live, 1)
			var frames [2][]byte
			for i := range frames {
				settings := make([]zh2.Setting, tc.changes)
				for j := range settings {
					settings[j] = zh2.Setting{ID: zh2.SettingsInitialWindowSize, Value: uint32(65533 + i + 2*(j%2))}
				}
				frames[i] = wire(zh2.FrameSettings, 0, 0, zh2.EncodeSettings(settings))
			}
			i := 0
			b.ReportAllocs()
			for b.Loop() {
				frame := frames[i]
				i ^= 1
				if n, err := c.Input(frame, 1); n != len(frame) || err != nil {
					b.Fatalf("consumed %d bytes: %v", n, err)
				}
				o, err := c.NextOutput()
				if err != nil {
					b.Fatal(err)
				}
				p := o.Bytes()
				if len(p) != 9 || p[3] != zh2.FrameSettings || p[4] != zh2.FlagACK {
					b.Fatal("missing SETTINGS acknowledgment")
				}
				if err := o.Advance(len(p), nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkCoreReuse includes starting the next connection and aborting it
// either immediately or with one queued opening. Provisioning is outside the loop.
func BenchmarkCoreReuse(b *testing.B) {
	for _, tc := range []struct{ streams, fields int }{
		{32, 128}, {65535, 128}, {32, 4096},
	} {
		for _, opening := range []bool{false, true} {
			name := fmt.Sprintf("streams=%d/fields=%d/open=%t", tc.streams, tc.fields, opening)
			b.Run(name, func(b *testing.B) {
				c, err := zh2.NewConn(zh2.ClientRole, zh2.Options{
					Streams: tc.streams, HeaderFields: tc.fields, Commands: 1,
					CommandBytes: 256, HeaderBytes: 256, HeaderBlockBytes: 256, Loans: 1,
					OnComplete: returning(b),
				})
				if err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				for b.Loop() {
					if err := c.Reuse(zh2.ClientRole); err != nil {
						b.Fatal(err)
					}
					if err := c.Start(); err != nil {
						b.Fatal(err)
					}
					if opening {
						if _, _, err := c.Request(requestFields, true); err != nil {
							b.Fatal(err)
						}
					}
					c.Abort(zh2.ErrClosed)
				}
			})
		}
	}
}
