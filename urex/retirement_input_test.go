// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"bytes"
	"fmt"
	"net"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
)

func TestEndWithBufferedData(t *testing.T) {
	for _, tc := range []struct {
		name           string
		tail           []byte
		want           error
		outputFirst    bool
		stopOnData     bool
		stopOnComplete bool
	}{
		{name: "complete"},
		{name: "partial", tail: []byte{0, 0, 8}, want: zh2.ErrProtocolError},
		{name: "output-first/complete", outputFirst: true},
		{name: "output-first/partial", tail: []byte{0, 0, 8}, want: zh2.ErrProtocolError, outputFirst: true},
		{name: "abort-on-data/more", want: iox.ErrMore, stopOnData: true},
		{name: "abort-on-data/would-block", want: iox.ErrWouldBlock, stopOnData: true},
		{name: "abort-on-data/wrapped", want: fmt.Errorf("stop: %w", iox.ErrMore), stopOnData: true},
		{name: "abort-on-completion", stopOnComplete: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stream zh2.StreamRef
			var loan zh2.DataLoan
			var delivered []byte
			var cause error
			var resets, closes int
			var resumes, previous int
			stoppedAt := -1
			stop := func() {
				stoppedAt = len(delivered)
				stream.Connection().Abort(tc.want)
			}
			p := oneOutputRecord(t)
			check := func(e urex.Endpoint, f urex.Frontier) error {
				if stoppedAt >= 0 {
					t.Error("resume check after abort")
				}
				resumes++
				return p.Check(e, f)
			}
			rt, binding := nativeWith(t, h2urex.Options{Residents: 1, Quantum: 1, Policy: p, Check: check, Core: zh2.Options{
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
				OnComplete: func(ticket zh2.Ticket) {
					if r, ok := ticket.Observe(); !ok || !r.Done || !r.Released || r.Err != zh2.ErrClosed || r.WireWritten != 0 {
						t.Fatalf("unsent response %+v, valid=%t", r, ok)
					}
					if err := ticket.Return(); err != nil {
						t.Fatal(err)
					}
					stop()
				},
				OnData: func(_ zh2.StreamRef, chunk zh2.DataChunk, _ bool) {
					if len(delivered) != 0 && previous == resumes {
						t.Errorf("two DATA deliveries shared resume check %d with a quantum of one", resumes)
					}
					previous = resumes
					delivered = append(delivered, chunk.Bytes()...)
					if tc.stopOnData && len(delivered) == 10 {
						stop()
					}
					if len(delivered) == 1 {
						var err error
						loan, err = chunk.Retain()
						if err != nil {
							t.Fatal(err)
						}
					}
				},
				OnReset: func(_ zh2.StreamRef, code uint32) {
					if code != zh2.ErrCodeCancel {
						t.Errorf("reset code %d", code)
					}
					resets++
				},
				OnClose: func(_ *zh2.Conn, err error) { closes++; cause = err },
			}}, nil)
			peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			if _, err := peer.Write(zh2.ClientPreface); err != nil {
				t.Fatal(err)
			}
			peerInput(t, peer, zh2.FrameSettings, 0, 0, nil)
			for range 2 {
				if f := peerOutput(t, rt, peer); f.Type != zh2.FrameSettings {
					t.Fatalf("handshake frame %d", f.Type)
				}
			}
			var batch []byte
			frame := func(typ, flags uint8, id uint32, p []byte) {
				off := len(batch)
				batch = append(batch, make([]byte, zh2.FrameSize(len(p)))...)
				zh2.EncodeFrame(batch[off:], typ, flags, id, p)
			}
			fields := []zh2.Header{{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
			frame(zh2.FrameSettings, zh2.FlagACK, 0, nil)
			frame(zh2.FrameHeaders, zh2.FlagEndHeaders, 1, zh2.NewHpackEncoder(4096).Encode(nil, fields))
			want := []byte("abcdefghijklmnopqrstuvwxyz")
			for i := range want {
				frame(zh2.FrameData, 0, 1, want[i:i+1])
			}
			endOfData := len(batch)
			frame(zh2.FrameRSTStream, 0, 1, zh2.EncodeRSTStream(zh2.ErrCodeCancel))
			batch = append(batch, tc.tail...)
			write := func(p []byte) {
				t.Helper()
				if n, err := peer.Write(p); err != nil || n != len(p) {
					t.Fatalf("wrote %d/%d: %v", n, len(p), err)
				}
			}
			endInput := peer.(*net.TCPConn).CloseWrite
			if tc.outputFirst {
				write(batch[:endOfData])
			} else {
				write(batch)
				if err := endInput(); err != nil {
					t.Fatal(err)
				}
			}
			poll(t, rt, func() bool { return stream.Valid() })
			core := stream.Connection()
			e, ok := binding.Endpoint(core)
			if !ok || len(delivered) == len(want) {
				t.Fatalf("endpoint live=%t bytes delivered=%d", ok, len(delivered))
			}
			opts, err := binding.Configure(urex.DefaultRuntimeOptions())
			if err != nil {
				t.Fatal(err)
			}
			if tc.stopOnComplete {
				// OutputEnd settles this response before the first EOF parser check.
				if _, err := stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true); err != nil {
					t.Fatal(err)
				}
			}
			if err := opts.Stream.End(e, urex.Output); err != nil {
				t.Fatal(err)
			}
			if tc.outputFirst {
				// The reset and EOF arrive after the binding has consumed its backlog.
				poll(t, rt, func() bool { return len(delivered) == len(want) || closes != 0 })
				if closes != 0 {
					t.Errorf("closed before peer EOF: cause=%v, delivered=%q", cause, delivered)
				} else {
					write(batch[endOfData:])
				}
				if err := endInput(); err != nil {
					t.Fatal(err)
				}
			}
			poll(t, rt, func() bool { return closes > 0 })
			wantResets := 1
			if tc.stopOnData || tc.stopOnComplete {
				if stoppedAt < 0 || stoppedAt >= len(want) {
					t.Fatalf("expected abort with buffered input, stopped at %d", stoppedAt)
				}
				want, wantResets = want[:stoppedAt], 0
			}
			held := want[:min(1, len(want))]
			if closes != 1 || cause != tc.want || resets != wantResets || !bytes.Equal(delivered, want) || !bytes.Equal(loan.Bytes(), held) || core.Retired() != (len(held) == 0) {
				t.Errorf("close=%v calls=%d resets=%d delivered=%q held=%q retired=%t", cause, closes, resets, delivered, loan.Bytes(), core.Retired())
			}
			if len(held) != 0 {
				if err := loan.Return(); err != nil {
					t.Fatal(err)
				}
			}
			if !core.Retired() {
				t.Fatal("final loan return did not permit retirement")
			}
		})
	}
}
