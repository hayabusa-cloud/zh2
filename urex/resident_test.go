// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"fmt"
	"net"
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

func TestNativeResidentReuseWithRetainedData(t *testing.T) {
	var ready *zh2.Conn
	var loan zh2.DataLoan
	rt, binding := nativeWith(t, h2urex.Options{Residents: 3, Core: zh2.Options{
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
	fields := []zh2.Header{{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
	peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders, 1, zh2.NewHpackEncoder(4096).Encode(nil, fields))
	peerInput(t, peer, zh2.FrameData, zh2.FlagEndStream, 1, []byte("held"))
	poll(t, rt, func() bool { return loan.Bytes() != nil })
	oldSecond := closeResident(second)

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
}

func BenchmarkNativeResidentWake(b *testing.B) {
	for _, tc := range []struct{ residents, peak, live int }{
		{1, 0, 0}, {1, 1, 1}, {256, 0, 0}, {256, 16, 1}, {16, 16, 16},
	} {
		b.Run(fmt.Sprintf("residents=%d/peak=%d/live=%d", tc.residents, tc.peak, tc.live), func(b *testing.B) {
			var cores []*zh2.Conn
			rt, binding := nativeWith(b, h2urex.Options{
				Residents: tc.residents, InputBytes: 8192,
				Core: zh2.Options{
					Streams: 1, Commands: 1, CommandBytes: 64, Loans: 1,
					HeaderFields: 4, HeaderBytes: 128, HeaderBlockBytes: 128,
					OnReady: func(c *zh2.Conn) { cores = append(cores, c) },
				},
			}, nil, func(o *uring.Options) { o.Entries = uring.EntriesMicro })
			if tc.peak > 0 {
				addr := listen(b, rt)
				for i := range tc.peak {
					dialResident(b, addr)
					poll(b, rt, func() bool { return len(cores) == i+1 })
				}
			}
			closed := cores[tc.live:]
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
