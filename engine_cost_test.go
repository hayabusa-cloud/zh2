// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"encoding/binary"
	"runtime"
	"runtime/debug"
	"strconv"
	"testing"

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

// BenchmarkCoreBlockedOutput measures one service attempt with one pending
// positive DATA command per open stream and zero peer stream credit.
func BenchmarkCoreBlockedOutput(b *testing.B) {
	for _, n := range []int{1, 16, 128, 512} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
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
			b.ReportAllocs()
			for b.Loop() {
				if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
					b.Fatalf("blocked output returned %v", err)
				}
			}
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
