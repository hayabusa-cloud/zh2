// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"errors"
	"strings"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

func TestInputEndWithFinalData(t *testing.T) {
	for _, stage := range []string{"queued", "prepared", "partial", "reset-accepted", "reset-partial", "completed-ticket-held"} {
		t.Run(stage, func(t *testing.T) {
			var stream zh2.StreamRef
			var cause error
			closes := 0
			c := rawServer(t, zh2.Options{
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
				OnClose: func(_ *zh2.Conn, err error) {
					closes++
					cause = err
				},
			})
			if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, requestFields)); err != nil {
				t.Fatal(err)
			}
			headers, err := stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false)
			if err != nil {
				t.Fatal(err)
			}
			outputs(t, c)
			if err = headers.Return(); err != nil {
				t.Fatal(err)
			}
			body, err := stream.SendData([]byte("hello"), true)
			if err != nil {
				t.Fatal(err)
			}
			var out zh2.Output
			switch stage {
			case "prepared", "partial", "reset-accepted", "reset-partial":
				out, err = c.NextOutput()
				if err != nil {
					t.Fatal(err)
				}
				if stage != "prepared" {
					if err = out.Accept(); err != nil {
						t.Fatal(err)
					}
				}
				if stage == "partial" || stage == "reset-partial" {
					if err = out.Advance(10, nil); err != iox.ErrWouldBlock {
						t.Fatalf("partial advance = %v", err)
					}
				}
			case "completed-ticket-held":
				outputs(t, c)
			}
			if stage == "reset-accepted" || stage == "reset-partial" {
				if err := input(t, c, wire(zh2.FrameRSTStream, 0, 1, zh2.EncodeRSTStream(zh2.ErrCodeCancel))); err != nil {
					t.Fatal(err)
				}
			}
			c.InputEnd()
			c.NotifyClosed()
			if stage == "prepared" {
				if err := out.Discard(); err != nil {
					t.Fatal(err)
				}
			}
			if stage == "partial" || stage == "reset-accepted" || stage == "reset-partial" {
				if err := out.Advance(0, zh2.ErrClosed); !errors.Is(err, zh2.ErrClosed) {
					t.Fatalf("settling accepted suffix = %v", err)
				}
			}
			want := error(zh2.ErrClosed)
			if stage == "completed-ticket-held" {
				want = nil
			}
			res, ok := body.Observe()
			if !ok || !res.Done || !errors.Is(res.Err, want) {
				t.Fatalf("final DATA ticket = %+v, valid = %t, want %v", res, ok, want)
			}
			wantData, wantWire := 0, 0
			switch stage {
			case "partial", "reset-partial":
				wantData, wantWire = 1, 10
			case "completed-ticket-held":
				wantData, wantWire = 5, 14
			}
			if res.Written != wantData || res.WireWritten != wantWire {
				t.Fatalf("final DATA progress = %d/%d; want %d/%d", res.Written, res.WireWritten, wantData, wantWire)
			}
			if err := body.Return(); err != nil {
				t.Fatal(err)
			}
			if closes != 1 || !errors.Is(c.Err(), want) || !errors.Is(cause, want) {
				t.Fatalf("Conn.Err = %v, OnClose = %v (%d call), DATA = %+v; want parent %v", c.Err(), cause, closes, res, want)
			}
		})
	}
}

func TestInputEndAfterResetBetweenHeaderFrames(t *testing.T) {
	for _, settle := range []bool{false, true} {
		var s zh2.StreamRef
		c := rawServer(t, zh2.Options{
			HeaderBytes: 32768, HeaderBlockBytes: 32768,
			OnHeaders: func(stream zh2.StreamRef, _ []zh2.Header, _ bool) { s = stream },
		})
		if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, requestFields)); err != nil {
			t.Fatal(err)
		}
		ticket, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}, {Name: "x-note", Value: strings.Repeat("a", 18000)}}, true)
		if err != nil {
			t.Fatal(err)
		}
		out, err := c.NextOutput()
		if err != nil {
			t.Fatal(err)
		}
		first := len(out.Bytes())
		if err = out.Advance(first, nil); err != nil {
			t.Fatal(err)
		}
		if err = input(t, c, wire(zh2.FrameRSTStream, 0, 1, zh2.EncodeRSTStream(zh2.ErrCodeCancel))); err != nil {
			t.Fatal(err)
		}
		wantParent, wantTicket := error(zh2.ErrClosed), error(zh2.ErrClosed)
		if settle {
			outputs(t, c)
			wantParent, wantTicket = nil, zh2.ErrStreamReset
		}
		r, ok := ticket.Observe()
		if !ok || r.Done != settle || !settle && r.WireWritten != first {
			t.Fatalf("before EOF with settle=%t, receipt=%+v", settle, r)
		}
		c.InputEnd()
		if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != wantTicket {
			t.Fatalf("after EOF with settle=%t, ticket=%+v, want %v", settle, r, wantTicket)
		}
		if c.Err() != wantParent || ticket.Return() != nil || !c.Retired() {
			t.Fatalf("after EOF with settle=%t, cause=%v, want %v", settle, c.Err(), wantParent)
		}
	}
}

func TestResponseAndTrailerFieldValidation(t *testing.T) {
	for _, stage := range []string{"response", "response-trailers", "trailer-announcement"} {
		t.Run(stage, func(t *testing.T) {
			var stream zh2.StreamRef
			c := rawServer(t, zh2.Options{OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s }})
			if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, requestFields)); err != nil {
				t.Fatal(err)
			}
			status := []zh2.Header{{Name: ":status", Value: "200"}}
			te := zh2.Header{Name: "te", Value: "trailers"}
			switch stage {
			case "response":
				_, err := stream.SendHeaders(append(status, te), true)
				if !errors.Is(err, zh2.ErrHeaders) {
					t.Fatalf("response admission = %v, want ErrHeaders", err)
				}
			case "response-trailers":
				if _, err := stream.SendHeaders(status, false); err != nil {
					t.Fatal(err)
				}
				if _, err := stream.SendHeaders([]zh2.Header{te}, true); !errors.Is(err, zh2.ErrHeaders) {
					t.Fatalf("response trailer admission = %v, want ErrHeaders", err)
				}
			case "trailer-announcement":
				_, err := stream.SendHeaders(append(status, zh2.Header{Name: "trailer", Value: "x-checksum"}), false)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := stream.SendHeaders([]zh2.Header{{Name: "x-checksum", Value: "abc"}}, true); err != nil {
					t.Fatal(err)
				}
				outputs(t, c)
			}
		})
	}
}

func TestPeerResponseTEAndRequestTrailers(t *testing.T) {
	t.Run("peer-response", func(t *testing.T) {
		var headers, resets int
		c := core(t, zh2.ClientRole, zh2.Options{
			OnHeaders: func(zh2.StreamRef, []zh2.Header, bool) { headers++ },
			OnReset:   func(zh2.StreamRef, uint32) { resets++ },
		})
		peerLimit(t, c, 1)
		outputs(t, c)
		s, _, err := c.Request(requestFields, true)
		if err != nil {
			t.Fatal(err)
		}
		outputs(t, c)
		fields := []zh2.Header{{Name: ":status", Value: "200"}, {Name: "te", Value: "trailers"}}
		if err := input(t, c, fieldsWire(s.ID(), zh2.FlagEndHeaders|zh2.FlagEndStream, fields)); err != nil {
			t.Fatal(err)
		}
		if headers != 0 || resets != 1 || c.Closed() {
			t.Fatalf("headers=%d resets=%d closed=%t", headers, resets, c.Closed())
		}
	})
	t.Run("request-trailers", func(t *testing.T) {
		c := core(t, zh2.ClientRole, zh2.Options{})
		peerLimit(t, c, 1)
		s, _, err := c.Request(requestFields, false)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.SendHeaders([]zh2.Header{{Name: "te", Value: "trailers"}}, true); !errors.Is(err, zh2.ErrHeaders) {
			t.Fatalf("request trailers = %v", err)
		}
	})
}
