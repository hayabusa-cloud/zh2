// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"bytes"
	"encoding/binary"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

func TestResponseTrailerPermission(t *testing.T) {
	trailer := zh2.Header{Name: "x-finish", Value: "done"}
	for _, status := range []string{"200", "204", "304"} {
		t.Run(status, func(t *testing.T) {
			var responder zh2.StreamRef
			var requestTrailers, responses, resets int
			server := core(t, zh2.ServerRole, zh2.Options{OnComplete: returning(t), OnHeaders: func(s zh2.StreamRef, h []zh2.Header, end bool) {
				responder = s
				if end && len(h) == 1 && h[0] == trailer {
					requestTrailers++
				}
			}})
			client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t), OnHeaders: func(zh2.StreamRef, []zh2.Header, bool) { responses++ },
				OnReset: func(_ zh2.StreamRef, code uint32) {
					if code != zh2.ErrCodeProtocolError {
						t.Fatalf("reset code=%d", code)
					}
					resets++
				},
			})
			stream, _, err := client.Request(requestFields, false)
			if err != nil {
				t.Fatal(err)
			}
			pump(t, client, server, 65536)
			if _, err := responder.SendHeaders([]zh2.Header{{Name: ":status", Value: status}}, false); err != nil {
				t.Fatal(err)
			}
			pump(t, client, server, 65536)
			if _, err := stream.SendHeaders([]zh2.Header{trailer}, true); err != nil {
				t.Fatal(err)
			}
			pump(t, client, server, 65536)
			if requestTrailers != 1 || responses != 1 {
				t.Fatalf("request trailers=%d responses=%d", requestTrailers, responses)
			}
			_, err = responder.SendHeaders([]zh2.Header{trailer}, true)
			if status == "200" {
				if err != nil {
					t.Fatal(err)
				}
				pump(t, client, server, 65536)
				if responses != 2 || resets != 0 {
					t.Fatalf("legal trailers: responses=%d resets=%d", responses, resets)
				}
				return
			}
			if err != zh2.ErrHeaders {
				t.Fatalf("trailer admission=%v", err)
			}
			// Encode a peer's trailer independently of local admission.
			if err := input(t, client, fieldsWire(stream.ID(), zh2.FlagEndHeaders|zh2.FlagEndStream, []zh2.Header{trailer})); err != nil {
				t.Fatal(err)
			}
			if responses != 1 || resets != 1 || client.Err() != nil {
				t.Fatalf("peer trailers: responses=%d resets=%d parent=%v", responses, resets, client.Err())
			}
		})
	}
}

func TestCoreInformationalAndTrailers(t *testing.T) {
	var sections, received int
	server := core(t, zh2.ServerRole, zh2.Options{OnComplete: returning(t), OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, end bool) {
		if !end {
			return
		}
		for _, fields := range [][]zh2.Header{{{Name: ":status", Value: "103"}}, {{Name: ":status", Value: "200"}, {Name: "content-length", Value: "3"}}} {
			if _, err := s.SendHeaders(fields, false); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := s.SendData([]byte("hey"), false); err != nil {
			t.Fatal(err)
		}
		if _, err := s.SendHeaders([]zh2.Header{{Name: "x-finish", Value: "yes"}}, true); err != nil {
			t.Fatal(err)
		}
	}})
	client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t), OnHeaders: func(zh2.StreamRef, []zh2.Header, bool) { sections++ }, OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) { received += len(d.Bytes()) }})
	s, _, err := client.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.SendData([]byte("body"), false); err != nil {
		t.Fatal(err)
	}
	if _, err = s.SendHeaders([]zh2.Header{{Name: "x-request-trailer", Value: "yes"}}, true); err != nil {
		t.Fatal(err)
	}
	pump(t, client, server, 3)
	if sections != 3 || received != 3 {
		t.Fatalf("sections=%d bytes=%d", sections, received)
	}
}

func TestRejectedResponseSectionsPreserveAdmission(t *testing.T) {
	var stream zh2.StreamRef
	c := rawServer(t, zh2.Options{Commands: 1, OnComplete: returning(t),
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
	})
	if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
		t.Fatal(err)
	}
	refuse := func(field zh2.Header, want error) {
		t.Helper()
		if ticket, err := stream.SendHeaders([]zh2.Header{field}, true); err != want || ticket != (zh2.Ticket{}) {
			t.Fatalf("field %+v returned ticket %v and error %v, want %v", field, ticket, err, want)
		}
	}
	refuse(zh2.Header{Name: ":status", Value: "101"}, zh2.ErrHeaders)
	refuse(zh2.Header{Value: "missing name"}, zh2.ErrHeaders)
	fields := []zh2.Header{{Name: ":status", Value: "200"}, {Name: "content-length", Value: "1"}}
	if _, err := stream.SendHeaders(fields, true); err != zh2.ErrHeaders {
		t.Fatalf("premature response end: %v", err)
	}
	if _, err := stream.SendHeaders(fields, false); err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	trailer := zh2.Header{Name: "x-end", Value: "yes"}
	refuse(trailer, zh2.ErrHeaders)
	if _, err := stream.SendData([]byte("x"), false); err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	refuse(zh2.Header{Name: "content-length", Value: "1"}, zh2.ErrHeaders)
	if _, err := stream.SendHeaders([]zh2.Header{trailer}, true); err != nil {
		t.Fatal(err)
	}
	refuse(trailer, zh2.ErrStreamClosed)
	if frames := outputs(t, c); len(frames) != 1 || frames[0].Type != zh2.FrameHeaders || !frames[0].HasFlag(zh2.FlagEndStream) {
		t.Fatalf("final section: %v", frames)
	}
}

func TestCoreBodylessAndRejectedEnd(t *testing.T) {
	for _, status := range []string{"200", "204", "304"} {
		t.Run(status, func(t *testing.T) {
			server := core(t, zh2.ServerRole, zh2.Options{OnComplete: returning(t), OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
				fields := []zh2.Header{{Name: ":status", Value: status}, {Name: "content-length", Value: "123"}}
				if status == "204" {
					if _, err := s.SendHeaders(fields, false); err != zh2.ErrHeaders {
						t.Fatalf("204 with Content-Length: %v", err)
					}
					fields = fields[:1]
				}
				if _, err := s.SendHeaders(fields, false); err != nil {
					t.Fatal(err)
				}
				if _, err := s.SendData([]byte("x"), true); err != zh2.ErrHeaders {
					t.Fatal(err)
				}
				if _, err := s.SendData(nil, true); err != nil {
					t.Fatal(err)
				}
			}})
			client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t)})
			fields := append([]zh2.Header(nil), requestFields...)
			fields[0].Value = "HEAD"
			if _, _, err := client.Request(fields, true); err != nil {
				t.Fatal(err)
			}
			pump(t, client, server, 20000)
		})
	}
	c := core(t, zh2.ClientRole, zh2.Options{})
	fields := append(append([]zh2.Header(nil), requestFields...), zh2.Header{Name: "content-length", Value: "3"})
	if _, _, err := c.Request(fields, true); err != zh2.ErrHeaders {
		t.Fatal(err)
	}
	s, _, err := c.Request(fields, false)
	if err != nil || s.ID() != 1 {
		t.Fatal(err)
	}
	if _, err = s.SendData([]byte("ab"), true); err != zh2.ErrHeaders {
		t.Fatal(err)
	}
	if _, err = s.SendData([]byte("abc"), true); err != nil {
		t.Fatal(err)
	}
}

func TestRepeatedRequestContentLength(t *testing.T) {
	fields := append(append([]zh2.Header(nil), requestFields...),
		zh2.Header{Name: "content-length", Value: "03"},
		zh2.Header{Name: "content-length", Value: "4"})
	client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t)})
	if _, _, err := client.Request(fields, false); err != zh2.ErrHeaders {
		t.Fatalf("conflicting lengths returned %v", err)
	}

	fields[len(fields)-1].Value = "3"
	var ended bool
	server := core(t, zh2.ServerRole, zh2.Options{
		OnData: func(_ zh2.StreamRef, d zh2.DataChunk, end bool) {
			ended = end && string(d.Bytes()) == "abc"
		},
	})
	s, _, err := client.Request(fields, false)
	if err != nil || s.ID() != 1 {
		t.Fatalf("matching lengths returned stream %d and error %v", s.ID(), err)
	}
	if _, err = s.SendData([]byte("ab"), true); err != zh2.ErrHeaders {
		t.Fatalf("short request body returned %v", err)
	}
	if _, err = s.SendData([]byte("abc"), true); err != nil {
		t.Fatal(err)
	}
	pump(t, client, server, 256)
	if !ended {
		t.Fatal("server did not deliver the complete request body")
	}
}

func TestResetContentResponse(t *testing.T) {
	response := []zh2.Header{{Name: ":status", Value: "205"}}
	t.Run("ordinary sender", func(t *testing.T) {
		var ends int
		server := core(t, zh2.ServerRole, zh2.Options{OnComplete: returning(t), OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
			if s.ID() == 1 {
				if _, err := s.SendHeaders(append(response, zh2.Header{Name: "content-length", Value: "1"}), false); err != zh2.ErrHeaders {
					t.Fatalf("positive declared length returned %v", err)
				}
				if _, err := s.SendHeaders(response, false); err != nil {
					t.Fatal(err)
				}
				if _, err := s.SendData([]byte("x"), true); err != zh2.ErrHeaders {
					t.Fatalf("positive content returned %v", err)
				}
				if _, err := s.SendData(nil, true); err != nil {
					t.Fatal(err)
				}
				return
			}
			if _, err := s.SendHeaders(append(response, zh2.Header{Name: "content-length", Value: "0"}), true); err != nil {
				t.Fatal(err)
			}
		}})
		client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t), OnHeaders: func(_ zh2.StreamRef, _ []zh2.Header, end bool) {
			if end {
				ends++
			}
		}, OnData: func(_ zh2.StreamRef, chunk zh2.DataChunk, end bool) {
			if !end || len(chunk.Bytes()) != 0 {
				t.Fatalf("terminal DATA = %q, end = %t", chunk.Bytes(), end)
			}
			ends++
		}})
		for range 2 {
			if _, _, err := client.Request(requestFields, true); err != nil {
				t.Fatal(err)
			}
			pump(t, client, server, 3)
		}
		if ends != 2 {
			t.Fatalf("observed %d terminal responses", ends)
		}
	})
	t.Run("ordinary receiver", func(t *testing.T) {
		var resets, deliveries int
		client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t), OnReset: func(_ zh2.StreamRef, code uint32) {
			if code != zh2.ErrCodeProtocolError {
				t.Fatalf("reset code = %d", code)
			}
			resets++
		}, OnData: func(zh2.StreamRef, zh2.DataChunk, bool) { deliveries++ }})
		if err := input(t, client, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
			t.Fatal(err)
		}
		s, _, err := client.Request(requestFields, true)
		if err != nil {
			t.Fatal(err)
		}
		outputs(t, client)
		if err := input(t, client, fieldsWire(s.ID(), zh2.FlagEndHeaders, response)); err != nil {
			t.Fatal(err)
		}
		if err := input(t, client, wire(zh2.FrameData, zh2.FlagEndStream, s.ID(), []byte("x"))); err != nil {
			t.Fatal(err)
		}
		if resets != 1 || deliveries != 0 || client.Err() != nil {
			t.Fatalf("resets = %d, deliveries = %d, connection = %v", resets, deliveries, client.Err())
		}
	})
	t.Run("successful CONNECT", func(t *testing.T) {
		var requestData, responseData string
		server := core(t, zh2.ServerRole, zh2.Options{OnComplete: returning(t), OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
			if _, err := s.SendConnectResponse("205", false); err != nil {
				t.Fatal(err)
			}
			if _, err := s.SendData([]byte("answer"), true); err != nil {
				t.Fatal(err)
			}
		}, OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) { requestData += string(d.Bytes()) }})
		client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t), OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
			if !s.Tunnel() {
				t.Fatal("CONNECT did not enter tunnel mode")
			}
			if _, err := s.SendData([]byte("question"), true); err != nil {
				t.Fatal(err)
			}
		}, OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) { responseData += string(d.Bytes()) }})
		connect := []zh2.Header{{Name: ":method", Value: "CONNECT"}, {Name: ":authority", Value: "example.com:443"}}
		if _, _, err := client.Request(connect, false); err != nil {
			t.Fatal(err)
		}
		pump(t, client, server, 3)
		if requestData != "question" || responseData != "answer" {
			t.Fatalf("tunnel delivered %q and %q", requestData, responseData)
		}
	})
}

func TestCorePaddedCreditAndLoanPressure(t *testing.T) {
	var loan zh2.DataLoan
	calls := 0
	c := rawServer(t, zh2.Options{Loans: 1, InitialWindow: 8, OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) {
		calls++
		if calls == 1 {
			var err error
			loan, err = d.Retain()
			if err != nil {
				t.Fatal(err)
			}
			if _, err = d.Retain(); err != zh2.ErrStale {
				t.Fatal(err)
			}
		} else if _, err := d.Retain(); err != iox.ErrWouldBlock {
			t.Fatal(err)
		}
	}})
	if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
		t.Fatal(err)
	}
	// Payload includes its pad length and three padding octets: five credits.
	if err := input(t, c, wire(zh2.FrameData, zh2.FlagPadded, 1, []byte{3, 'x', 0, 0, 0})); err != nil {
		t.Fatal(err)
	}
	if err := input(t, c, wire(zh2.FrameData, 0, 1, []byte("yz"))); err != nil {
		t.Fatal(err)
	}
	for _, f := range outputs(t, c) {
		if f.Type == zh2.FrameWindowUpdate && binary.BigEndian.Uint32(f.Payload) != 2 {
			t.Fatal("retained padding credit returned early")
		}
	}
	if string(loan.Bytes()) != "x" {
		t.Fatal("padding exposed as DATA")
	}
	if err := loan.Return(); err != nil {
		t.Fatal(err)
	}
	frames := outputs(t, c)
	if len(frames) != 2 {
		t.Fatal("missing credit updates")
	}
	for _, f := range frames {
		if f.Type != zh2.FrameWindowUpdate || binary.BigEndian.Uint32(f.Payload) != 5 {
			t.Fatal("padding not credited")
		}
	}
}

func TestCoreProtocolCapacityFailure(t *testing.T) {
	t.Run("control", func(t *testing.T) {
		c := rawServer(t, zh2.Options{})
		ping := wire(zh2.FramePing, 0, 0, make([]byte, 8))
		for range 64 {
			if err := input(t, c, ping); err != nil {
				t.Fatal(err)
			}
		}
		if err := input(t, c, ping); err != zh2.ErrCapacity || !c.Closed() {
			t.Fatal("control exhaustion was hidden", err)
		}
	})
	t.Run("compressed", func(t *testing.T) {
		c := rawServer(t, zh2.Options{HeaderBytes: 64, HeaderBlockBytes: 64})
		if err := input(t, c, wire(zh2.FrameHeaders, zh2.FlagEndHeaders, 1, make([]byte, 65))); err != zh2.ErrCapacity {
			t.Fatal(err)
		}
		outputs(t, c)
	})
	t.Run("declared-frame", func(t *testing.T) {
		c := rawServer(t, zh2.Options{})
		p := wire(zh2.FrameData, 0, 1, nil)
		p[0], p[1], p[2] = 0, 0x40, 1
		if err := input(t, c, p); err != zh2.ErrFrameTooLarge {
			t.Fatal(err)
		}
	})
}

func TestCoreResetBeforeOpeningEmitsNoIdleReset(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{})
	s, ticket, _ := c.Request(requestFields, false)
	if err := s.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	for _, f := range outputs(t, c) {
		if f.StreamID != 0 {
			t.Fatal("sent a frame for a request never opened")
		}
	}
	if r, _ := ticket.Observe(); !r.Done || r.Err != zh2.ErrStreamReset {
		t.Fatalf("result=%+v", r)
	}
	if err := ticket.Return(); err != nil {
		t.Fatal(err)
	}
}

func TestClientResetIdleUsesTransportAdmittedOpening(t *testing.T) {
	for _, mode := range []string{"queued", "prepared", "accepted"} {
		t.Run(mode, func(t *testing.T) {
			opts := zh2.Options{}
			if mode == "accepted" {
				opts.HeaderBytes, opts.HeaderBlockBytes = 32768, 65536
			}
			c := core(t, zh2.ClientRole, opts)
			if err := input(t, c, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
				t.Fatal(err)
			}
			outputs(t, c)
			skipped, ticket, err := c.Request(requestFields, false)
			if err != nil || skipped.ID() != 1 {
				t.Fatalf("first request: stream=%d err=%v", skipped.ID(), err)
			}
			if err := skipped.Reset(zh2.ErrCodeCancel); err != nil {
				t.Fatal(err)
			}
			for _, f := range outputs(t, c) {
				if f.StreamID != 0 {
					t.Fatalf("unopened request emitted stream frame: %+v", f)
				}
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
			if skipped.Valid() {
				t.Fatal("canceled opening still occupies its stream slot")
			}

			var higher zh2.StreamRef
			var higherTicket zh2.Ticket
			var out zh2.Output
			if mode != "queued" {
				fields := requestFields
				if mode == "accepted" {
					fields = append(append([]zh2.Header(nil), requestFields...), zh2.Header{Name: "x-large", Value: string(bytes.Repeat([]byte{'x'}, 20000))})
				}
				higher, higherTicket, err = c.Request(fields, false)
				if err != nil || higher.ID() != 3 {
					t.Fatalf("higher request: stream=%d err=%v", higher.ID(), err)
				}
				out, err = c.NextOutput()
				if err != nil {
					t.Fatal(err)
				}
				if ready, err := out.Ready(); err != nil || !ready {
					t.Fatalf("higher opening ready=%t err=%v", ready, err)
				}
				if mode == "accepted" {
					frame, _, err := zh2.ParseFrame(out.Bytes())
					if err != nil || frame.Type != zh2.FrameHeaders || frame.HasFlag(zh2.FlagEndHeaders) {
						t.Fatalf("expected opening HEADERS before CONTINUATION: frame=%+v err=%v", frame, err)
					}
					if err := out.Accept(); err != nil {
						t.Fatal(err)
					}
				}
			}

			err = input(t, c, wire(zh2.FrameRSTStream, 0, 1, []byte{0, 0, 0, 8}))
			if mode == "accepted" {
				if err != nil || c.Err() != nil {
					t.Fatalf("reset on implicitly closed stream: input=%v parent=%v", err, c.Err())
				}
			} else if err != zh2.ErrProtocolError || c.Err() != zh2.ErrProtocolError {
				t.Fatalf("reset on %s opening: input=%v parent=%v", mode, err, c.Err())
			}
			if mode == "prepared" {
				if err := out.Discard(); err != nil {
					t.Fatal(err)
				}
			} else if mode == "accepted" {
				if err := higher.Reset(zh2.ErrCodeCancel); err != nil {
					t.Fatal(err)
				}
				if err := out.Advance(len(out.Bytes()), nil); err != nil {
					t.Fatal(err)
				}
				outputs(t, c)
			}
			if mode != "queued" {
				if err := higherTicket.Return(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestResponseStatusPresenceIsUnique(t *testing.T) {
	duplicate := []zh2.Header{{Name: ":status"}, {Name: ":status", Value: "200"}}
	t.Run("server-admission", func(t *testing.T) {
		var stream zh2.StreamRef
		server := rawServer(t, zh2.Options{OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s }})
		if err := input(t, server, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
			t.Fatal(err)
		}
		if _, err := stream.SendHeaders(duplicate, false); err != zh2.ErrHeaders {
			t.Fatalf("duplicate response status admitted: %v", err)
		}
	})
	t.Run("peer-input", func(t *testing.T) {
		var resets int
		client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t), OnReset: func(zh2.StreamRef, uint32) { resets++ }})
		if err := input(t, client, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
			t.Fatal(err)
		}
		outputs(t, client)
		stream, _, err := client.Request(requestFields, true)
		if err != nil {
			t.Fatal(err)
		}
		out, err := client.NextOutput()
		if err != nil {
			t.Fatal(err)
		}
		if err := out.Accept(); err != nil {
			t.Fatal(err)
		}
		if err := input(t, client, fieldsWire(stream.ID(), zh2.FlagEndHeaders, duplicate)); err != nil {
			t.Fatalf("malformed response input: %v", err)
		}
		if resets != 1 || client.Err() != nil {
			t.Fatalf("stream resets=%d parent=%v", resets, client.Err())
		}
		if err := out.Advance(len(out.Bytes()), nil); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLocalResetAtOpeningAdmission(t *testing.T) {
	marker := zh2.Header{Name: "x-revision", Value: "one"}
	fields := append(append([]zh2.Header(nil), requestFields...), marker)
	fields[0].Value = "POST"
	for _, tc := range []struct {
		name     string
		accepted bool
		seen     int
	}{{"prepared", false, 0}, {"accepted-before-write-feedback", true, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			var openings, resets, siblings int
			server := core(t, zh2.ServerRole, zh2.Options{Streams: 1,
				OnHeaders: func(s zh2.StreamRef, hs []zh2.Header, _ bool) {
					if len(hs) == 0 || hs[len(hs)-1] != marker {
						t.Fatalf("decoded headers on stream %d: %v", s.ID(), hs)
					}
					switch s.ID() {
					case 1:
						openings++
					case 3:
						siblings++
					default:
						t.Fatalf("unexpected stream %d", s.ID())
					}
				},
				OnReset: func(s zh2.StreamRef, code uint32) {
					if s.ID() != 1 || code != zh2.ErrCodeCancel {
						t.Fatalf("unexpected reset on %d with code %d", s.ID(), code)
					}
					resets++
				},
			})
			client := core(t, zh2.ClientRole, zh2.Options{Streams: 1})
			pump(t, client, server, 65536)
			s, ticket, err := client.Request(fields, true)
			if err != nil {
				t.Fatal(err)
			}
			out, err := client.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			original := bytes.Clone(out.Bytes())
			if tc.accepted {
				if err := out.Accept(); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.Reset(zh2.ErrCodeCancel); err != nil {
				t.Fatal(err)
			}
			if err := s.Reset(zh2.ErrCodeInternalError); err != nil {
				t.Fatal(err)
			}
			if r, ok := ticket.Observe(); !ok || r.Done || r.WireWritten != 0 || !bytes.Equal(out.Bytes(), original) {
				t.Fatalf("outstanding opening after reset: %+v, live=%t", r, ok)
			}
			pump(t, client, server, 7)
			r, ok := ticket.Observe()
			if !ok || !r.Done || r.Err != zh2.ErrStreamReset || r.WireWritten != tc.seen*len(original) ||
				openings != tc.seen || resets != tc.seen {
				t.Fatalf("peer saw %d openings and %d resets; receipt=%+v, live=%t", openings, resets, r, ok)
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
			_, next, err := client.Request(fields, true)
			if err != nil {
				t.Fatal(err)
			}
			pump(t, client, server, 7)
			if err := next.Return(); err != nil || siblings != 1 {
				t.Fatalf("sibling openings = %d, return = %v", siblings, err)
			}
		})
	}
}

func TestStandaloneConnectResponse(t *testing.T) {
	for _, status := range []string{"200", "403"} {
		s := zh2.Stream{ID: 1}
		_ = s.RecvHeaders(false)
		if _, err := s.SendConnectResponse(status, false); err != nil {
			t.Fatal(err)
		}
		if (s.Mode == zh2.StreamModeTunnel) != (status == "200") {
			t.Fatal("incorrect tunnel transition")
		}
	}
}
