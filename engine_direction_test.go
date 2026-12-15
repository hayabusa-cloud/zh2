// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

func TestSendWindowIndependentOfRetainedReceiveLoan(t *testing.T) {
	for _, hold := range []bool{false, true} {
		t.Run(fmt.Sprintf("hold=%t", hold), func(t *testing.T) {
			var stream zh2.StreamRef
			var loan zh2.DataLoan
			client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t)})
			server := core(t, zh2.ServerRole, zh2.Options{OnComplete: returning(t), OnData: func(s zh2.StreamRef, d zh2.DataChunk, _ bool) {
				var err error
				stream = s
				loan, err = d.Retain()
				if err != nil {
					t.Fatal(err)
				}
			}})
			pump(t, client, server, 32)
			s, _, err := client.Request(requestFields, false)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = s.SendData([]byte("held"), true); err != nil {
				t.Fatal(err)
			}
			pump(t, client, server, 32)
			var increment [4]byte
			binary.BigEndian.PutUint32(increment[:], 0x7fffffff-65535)
			if err := input(t, server, wire(zh2.FrameWindowUpdate, 0, stream.ID(), increment[:])); err != nil {
				t.Fatal(err)
			}
			if _, err := stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true); err != nil {
				t.Fatal(err)
			}
			pump(t, server, client, 32)
			if !hold {
				if err := loan.Return(); err != nil {
					t.Fatal(err)
				}
			}
			setting := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: 65536}})
			if err := input(t, server, wire(zh2.FrameSettings, 0, 0, setting)); err != nil {
				t.Fatal(err)
			}
			// Collect the ACK for the setting supplied directly to this peer.
			gotACK := false
			for _, f := range outputs(t, server) {
				if f.Type == zh2.FrameSettings && f.HasFlag(zh2.FlagACK) {
					gotACK = true
				}
			}
			if !gotACK {
				t.Fatal("missing SETTINGS acknowledgment")
			}
			if hold {
				if string(loan.Bytes()) != "held" {
					t.Fatal("retained payload changed")
				}
				if err := loan.Return(); err != nil {
					t.Fatal(err)
				}
			}
			if _, _, err := client.Request(requestFields, true); err != nil {
				t.Fatal(err)
			}
			pump(t, client, server, 32)
			if client.Err() != nil || server.Err() != nil {
				t.Fatal(client.Err(), server.Err())
			}
		})
	}
}

func connectFields(extended bool) []zh2.Header {
	fields := []zh2.Header{{Name: ":method", Value: "CONNECT"}, {Name: ":authority", Value: "example.com:443"}}
	if extended {
		fields = append(fields, zh2.Header{Name: ":scheme", Value: "https"}, zh2.Header{Name: ":path", Value: "/room"}, zh2.Header{Name: ":protocol", Value: "example"})
	}
	return fields
}

func TestConnectRequestTrailers(t *testing.T) {
	for _, extended := range []bool{false, true} {
		for _, status := range []string{"200", "403"} {
			t.Run(fmt.Sprintf("extended=%t/%s", extended, status), func(t *testing.T) {
				client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t)})
				server := core(t, zh2.ServerRole, zh2.Options{EnableConnect: extended})
				pump(t, client, server, 32)
				fields := connectFields(extended)
				s, _, err := client.Request(fields, false)
				if err != nil {
					t.Fatal(err)
				}
				outputs(t, client)
				trailers := []zh2.Header{{Name: "x-end", Value: "ok"}}
				for _, code := range []string{"103", status} {
					if ticket, err := s.SendData([]byte("x"), false); err != zh2.ErrInvalidTransition || ticket != (zh2.Ticket{}) {
						t.Fatalf("pending CONNECT admitted DATA before %s: %v", code, err)
					}
					if ticket, err := s.SendHeaders(trailers, true); err != zh2.ErrInvalidTransition || ticket != (zh2.Ticket{}) {
						t.Fatalf("pending CONNECT admitted trailers before %s: %v", code, err)
					}
					if frames := outputs(t, client); len(frames) != 0 {
						t.Fatalf("refused trailers produced %v", frames)
					}
					response := []zh2.Header{{Name: ":status", Value: code}}
					if err := input(t, client, fieldsWire(s.ID(), zh2.FlagEndHeaders, response)); err != nil {
						t.Fatal(err)
					}
				}
				want := zh2.FrameHeaders
				if status == "200" {
					want = zh2.FrameData
					_, err = s.SendData(nil, true)
				} else {
					_, err = s.SendHeaders(trailers, true)
				}
				if err != nil {
					t.Fatal(err)
				}
				if frames := outputs(t, client); len(frames) != 1 || frames[0].Type != want || !frames[0].HasFlag(zh2.FlagEndStream) {
					t.Fatalf("request end after %s: %v", status, frames)
				}
			})
		}
	}
}

func TestDeclineFinalDelivery(t *testing.T) {
	for _, frontier := range []zh2.Frontier{zh2.ReceiveHeadersFrontier, zh2.ReceiveDataFrontier} {
		for _, sent := range []bool{false, true} {
			t.Run(fmt.Sprintf("frontier=%d/end-sent=%t", frontier, sent), func(t *testing.T) {
				resets := 0
				c := core(t, zh2.ClientRole, zh2.Options{
					OnComplete: returning(t),
					Check: func(e zh2.Event) error {
						if e.Frontier == frontier {
							return zh2.ErrStreamReset
						}
						return nil
					},
					OnReset: func(s zh2.StreamRef, code uint32) {
						if s.ID() != 1 || code != zh2.ErrCodeCancel {
							t.Fatal(s.ID(), code)
						}
						resets++
					},
				})
				peerLimit(t, c, 1)
				s, _, err := c.Request(requestFields, sent)
				if err != nil {
					t.Fatal(err)
				}
				outputs(t, c)
				if !sent {
					if _, err := s.SendData(nil, true); err != nil {
						t.Fatal(err)
					}
				}
				flags := uint8(zh2.FlagEndHeaders)
				if frontier == zh2.ReceiveHeadersFrontier {
					flags |= zh2.FlagEndStream
				}
				if err := input(t, c, fieldsWire(1, flags, []zh2.Header{{Name: ":status", Value: "200"}})); err != nil {
					t.Fatal(err)
				}
				if frontier == zh2.ReceiveDataFrontier {
					if err := input(t, c, wire(zh2.FrameData, zh2.FlagEndStream, 1, []byte("ok"))); err != nil {
						t.Fatal(err)
					}
				}
				_, _, err = c.Request(requestFields, true)
				if sent && err != nil || !sent && err != iox.ErrWouldBlock {
					t.Fatalf("sibling admission: %v", err)
				}
				var wireResets int
				var credit uint32
				for _, f := range outputs(t, c) {
					switch f.Type {
					case zh2.FrameRSTStream:
						wireResets++
					case zh2.FrameWindowUpdate:
						n, err := zh2.ParseWindowUpdate(f)
						if err != nil || f.StreamID != 0 {
							t.Fatal(f.StreamID, err)
						}
						credit += n
					}
				}
				if resets != 1 || sent && wireResets != 0 || !sent && wireResets != 1 {
					t.Fatalf("local resets %d, wire resets %d", resets, wireResets)
				}
				if frontier == zh2.ReceiveDataFrontier && credit != 2 {
					t.Fatalf("returned connection credit %d", credit)
				}
			})
		}
	}
}

func TestDataAdmissionAndPrefix(t *testing.T) {
	const size = 5
	settings := func(n uint32) []byte {
		return wire(zh2.FrameSettings, 0, 0, zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: n}}))
	}
	for _, accepted := range []bool{false, true} {
		for split := 0; split <= 9+size; split++ {
			t.Run(fmt.Sprintf("accepted=%t/split=%d", accepted, split), func(t *testing.T) {
				c := core(t, zh2.ClientRole, zh2.Options{})
				if err := input(t, c, settings(size)); err != nil {
					t.Fatal(err)
				}
				s, headers, err := c.Request(requestFields, false)
				if err != nil {
					t.Fatal(err)
				}
				outputs(t, c)
				if err := headers.Return(); err != nil {
					t.Fatal(err)
				}
				ticket, err := s.SendData([]byte("abcde"), true)
				if err != nil {
					t.Fatal(err)
				}
				o, err := c.NextOutput()
				if err != nil {
					t.Fatal(err)
				}
				if accepted {
					if err := o.Accept(); err != nil {
						t.Fatal(err)
					}
				}
				if err := input(t, c, settings(0)); err != nil {
					t.Fatal(err)
				}
				if got, ok := ticket.Observe(); !ok || got.Done || !got.Released || got.Written != 0 || got.WireWritten != 0 {
					t.Fatalf("before progress: %+v", got)
				}
				if ready, err := o.Ready(); ready != accepted || err != nil {
					t.Fatalf("ready=%t err=%v", ready, err)
				}
				if !accepted {
					if err := o.Discard(); err != nil {
						t.Fatal(err)
					}
					outputs(t, c)
					if err := input(t, c, wire(zh2.FrameWindowUpdate, 0, s.ID(), []byte{0, 0, 0, size})); err != nil {
						t.Fatal(err)
					}
					o, err = c.NextOutput()
					if err != nil {
						t.Fatal(err)
					}
				}
				if err := o.Accept(); err != nil {
					t.Fatal(err)
				}
				if err := o.Advance(split, nil); (split < 9+size && err != iox.ErrWouldBlock) || (split == 9+size && err != nil) {
					t.Fatal(err)
				}
				got, ok := ticket.Observe()
				if !ok || got.Written != max(0, split-9) || got.WireWritten != split {
					t.Fatalf("prefix: %+v", got)
				}
				if split < 9+size {
					if err := o.Advance(9+size-split, nil); err != nil {
						t.Fatal(err)
					}
				}
				if got, _ := ticket.Observe(); !got.Done || got.Err != nil || got.Written != size || got.WireWritten != 9+size {
					t.Fatalf("completion: %+v", got)
				}
				if err := ticket.Return(); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestDataResumeGuardWaitsForCredit(t *testing.T) {
	const payload = "abcde"
	for _, credit := range []byte{0, 2} {
		t.Run(fmt.Sprintf("credit=%d", credit), func(t *testing.T) {
			var allow bool
			var checks int
			c := core(t, zh2.ClientRole, zh2.Options{Check: func(e zh2.Event) error {
				if e.Frontier == zh2.ResumeFrontier && len(e.Data) > 0 {
					checks++
					if !allow {
						return errors.New("DATA resume denied")
					}
				}
				return nil
			}})
			if err := input(t, c, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
				t.Fatal(err)
			}
			s, headers, err := c.Request(requestFields, false)
			if err != nil {
				t.Fatal(err)
			}
			outputs(t, c)
			if err := headers.Return(); err != nil {
				t.Fatal(err)
			}
			body, err := s.SendData([]byte(payload), true)
			if err != nil {
				t.Fatal(err)
			}
			held, err := c.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			setting := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: uint32(credit)}})
			if err := input(t, c, wire(zh2.FrameSettings, 0, 0, setting)); err != nil {
				t.Fatal(err)
			}
			if ready, err := held.Ready(); ready || err != nil {
				t.Fatalf("DATA exceeds window: ready=%t err=%v connection=%v", ready, err, c.Err())
			}
			if err := held.Discard(); err != nil {
				t.Fatal(err)
			}
			if r, ok := body.Observe(); !ok || r != (zh2.Result{Released: true}) || checks != 0 {
				t.Fatalf("discarded preparation: ticket=%+v valid=%t guard calls=%d", r, ok, checks)
			}

			allow = true
			frames := outputs(t, c)
			if len(frames) == 0 || frames[0].Type != zh2.FrameSettings || !frames[0].HasFlag(zh2.FlagACK) {
				t.Fatalf("missing SETTINGS acknowledgement: %+v", frames)
			}
			frames = frames[1:]
			if credit == 0 {
				if len(frames) != 0 {
					t.Fatalf("sent DATA with zero credit: %+v", frames)
				}
			} else if len(frames) != 1 || frames[0].Type != zh2.FrameData || frames[0].Flags != 0 || string(frames[0].Payload) != payload[:credit] {
				t.Fatalf("DATA under reduced window: %+v", frames)
			}
			if err := input(t, c, wire(zh2.FrameWindowUpdate, 0, s.ID(), []byte{0, 0, 0, byte(len(payload)) - credit})); err != nil {
				t.Fatal(err)
			}
			tail := outputs(t, c)
			if len(tail) != 1 || tail[0].Type != zh2.FrameData || tail[0].Flags != zh2.FlagEndStream || string(tail[0].Payload) != payload[credit:] {
				t.Fatalf("DATA after WINDOW_UPDATE: %+v", tail)
			}
			n := len(frames) + len(tail)
			want := zh2.Result{Done: true, Released: true, Written: len(payload), WireWritten: len(payload) + 9*n}
			if r, ok := body.Observe(); !ok || r != want || checks != n {
				t.Fatalf("completed DATA: ticket=%+v valid=%t guard calls=%d", r, ok, checks)
			}
			if err := body.Return(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestConnectResponseHalfClosesOneDirection(t *testing.T) {
	for _, extended := range []bool{false, true} {
		t.Run(fmt.Sprintf("extended=%t", extended), func(t *testing.T) {
			var received string
			server := core(t, zh2.ServerRole, zh2.Options{EnableConnect: extended, OnComplete: returning(t), OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
				if _, err := s.SendConnectResponse("200", true); err != nil {
					t.Fatal(err)
				}
				if !s.Tunnel() {
					t.Error("successful response did not establish the tunnel at the server")
				}
			}, OnData: func(_ zh2.StreamRef, d zh2.DataChunk, end bool) {
				if end {
					received = string(d.Bytes())
				}
			}})
			client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t)})
			pump(t, client, server, 32)
			fields := connectFields(extended)
			s, _, err := client.Request(fields, false)
			if err != nil {
				t.Fatal(err)
			}
			pump(t, client, server, 4)
			if !s.Tunnel() {
				t.Fatal("response FIN removed the client's tunnel")
			}
			if _, err := s.SendHeaders([]zh2.Header{{Name: "x-trailer", Value: "end"}}, true); err == nil {
				t.Fatal("tunnel admitted trailers")
			}
			if _, err := s.SendData([]byte("last"), true); err != nil {
				t.Fatal(err)
			}
			pump(t, client, server, 3)
			if received != "last" {
				t.Fatalf("final request DATA = %q", received)
			}
		})
	}
}

func TestContentLengthAfterRefusalAndPadding(t *testing.T) {
	var received string
	var ended bool
	c := core(t, zh2.ClientRole, zh2.Options{Commands: 1, OnComplete: returning(t),
		OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) {
			received += string(d.Bytes())
		},
		OnHeaders: func(_ zh2.StreamRef, _ []zh2.Header, end bool) { ended = end },
	})
	peerLimit(t, c, 1)
	length := zh2.Header{Name: "content-length", Value: "3"}
	s, _, err := c.Request(append(requestFields, length), false)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	if _, err := s.SendData([]byte("ab"), false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SendData([]byte("c"), true); err != iox.ErrWouldBlock {
		t.Fatalf("busy command slot: %v", err)
	}
	outputs(t, c)
	trailers := []zh2.Header{{Name: "x-done", Value: "yes"}}
	if _, err := s.SendHeaders(trailers, true); err != zh2.ErrHeaders {
		t.Fatalf("premature trailers: %v", err)
	}
	if _, err := s.SendData([]byte("cd"), true); err != zh2.ErrHeaders {
		t.Fatalf("excess content: %v", err)
	}
	if _, err := s.SendData([]byte("c"), true); err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	for _, p := range [][]byte{
		fieldsWire(s.ID(), zh2.FlagEndHeaders, []zh2.Header{{Name: ":status", Value: "200"}, length}),
		wire(zh2.FrameData, zh2.FlagPadded, s.ID(), []byte{2, 'a', 'b', 0, 0}),
		wire(zh2.FrameData, 0, s.ID(), []byte("c")),
		fieldsWire(s.ID(), zh2.FlagEndHeaders|zh2.FlagEndStream, trailers),
	} {
		if err := input(t, c, p); err != nil {
			t.Fatal(err)
		}
	}
	if received != "abc" || !ended {
		t.Fatalf("response content=%q trailers=%t", received, ended)
	}
}

func TestConnectRequestLength(t *testing.T) {
	for _, extended := range []bool{false, true} {
		t.Run(fmt.Sprintf("extended=%t", extended), func(t *testing.T) {
			client := core(t, zh2.ClientRole, zh2.Options{Commands: 1, OnComplete: returning(t)})
			server := core(t, zh2.ServerRole, zh2.Options{
				Streams: 1, EnableConnect: extended, OnComplete: returning(t),
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
					if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "403"}}, true); err != nil {
						t.Fatal(err)
					}
				},
			})
			pump(t, client, server, 32)
			fields := append(connectFields(extended), zh2.Header{Name: "content-length", Value: "1"})
			s, ticket, err := client.Request(fields, false)
			if err != zh2.ErrHeaders || s != (zh2.StreamRef{}) || ticket != (zh2.Ticket{}) {
				t.Fatalf("positive CONNECT length returned stream %d and error %v", s.ID(), err)
			}
			fields[len(fields)-1].Value = "0"
			s, _, err = client.Request(fields, false)
			if err != nil || s.ID() != 1 {
				t.Fatal(s.ID(), err)
			}
			pump(t, client, server, 32)
			if _, err := s.SendData(nil, true); err != nil {
				t.Fatal(err)
			}
			pump(t, client, server, 32)
			next, _, err := client.Request(requestFields, true)
			if err != nil || next.ID() != 3 {
				t.Fatalf("next request got stream %d and error %v", next.ID(), err)
			}
			pump(t, client, server, 32)
			if s.Valid() || next.Valid() || client.Err() != nil || server.Err() != nil {
				t.Fatal("request streams did not close cleanly")
			}
		})
	}
}

func TestConnectContentLengthEndsWithTheHTTPMessage(t *testing.T) {
	connect := []zh2.Header{{Name: ":method", Value: "CONNECT"}, {Name: ":authority", Value: "example.com:443"}, {Name: "content-length", Value: "0"}}
	var delivered string
	client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t), OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) {
		delivered = string(d.Bytes())
	}})
	if err := input(t, client, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
		t.Fatal(err)
	}
	s, _, err := client.Request(connect, false)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, client)
	fields := []zh2.Header{{Name: ":status", Value: "200"}, {Name: "content-length", Value: "unknown"}}
	if err := input(t, client, fieldsWire(s.ID(), zh2.FlagEndHeaders, fields)); err != nil {
		t.Fatal(err)
	}
	if !s.Tunnel() {
		t.Fatal("successful CONNECT did not establish the tunnel")
	}
	if err := input(t, client, wire(zh2.FrameData, zh2.FlagEndStream, s.ID(), []byte("from server"))); err != nil || delivered != "from server" {
		t.Fatalf("received %q, error %v", delivered, err)
	}
	if _, err := s.SendData([]byte("from client"), true); err != nil {
		t.Fatal(err)
	}
	var sent string
	for _, frame := range outputs(t, client) {
		if frame.Type == zh2.FrameData && frame.StreamID == s.ID() && frame.HasFlag(zh2.FlagEndStream) {
			sent = string(frame.Payload)
		}
	}
	if sent != "from client" {
		t.Fatalf("sent %q", sent)
	}

	server := rawServer(t, zh2.Options{OnComplete: returning(t), OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
		for _, status := range []string{"103", "200", "204"} {
			fields := []zh2.Header{{Name: ":status", Value: status}, {Name: "content-length", Value: "0"}}
			if _, err := s.SendHeaders(fields, false); err != zh2.ErrHeaders || s.Tunnel() {
				t.Fatalf("status %s: err=%v tunnel=%t", status, err, s.Tunnel())
			}
		}
		if _, err := s.SendConnectResponse("200", true); err != nil {
			t.Fatal(err)
		}
	}})
	if err := input(t, server, fieldsWire(1, zh2.FlagEndHeaders, connect)); err != nil {
		t.Fatal(err)
	}
	outputs(t, server)
}

func TestTunnelResetPreservesSiblingHeadersAndRetainedData(t *testing.T) {
	var loan zh2.DataLoan
	var tunnel zh2.StreamRef
	var update, snapshot zh2.Ticket
	entry := zh2.Header{Name: "x-room-version", Value: "one"}
	sibling := false
	server := rawServer(t, zh2.Options{Streams: 2, OnComplete: func(ticket zh2.Ticket) {
		if ticket != snapshot && ticket != update {
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
		}
	}, OnHeaders: func(s zh2.StreamRef, fields []zh2.Header, _ bool) {
		switch s.ID() {
		case 1:
			tunnel = s
			_, err := s.SendConnectResponse("200", false)
			if err != nil {
				t.Fatal(err)
			}
		case 3:
			sibling = fields[len(fields)-1] == entry
			_, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false)
			if err != nil {
				t.Fatal(err)
			}
			snapshot, err = s.SendData([]byte("snapshot"), true)
			if err != nil {
				t.Fatal(err)
			}
		}
	}, OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) {
		var err error
		loan, err = d.Retain()
		if err != nil {
			t.Fatal(err)
		}
	}})
	encoder := zh2.NewHpackEncoder(4096)
	headers := func(id uint32, flags uint8, fields []zh2.Header) {
		t.Helper()
		if err := input(t, server, wire(zh2.FrameHeaders, flags|zh2.FlagEndHeaders, id, encoder.Encode(nil, fields))); err != nil {
			t.Fatal(err)
		}
	}
	headers(1, 0, []zh2.Header{{Name: ":method", Value: "CONNECT"}, {Name: ":authority", Value: "example.com:443"}})
	outputs(t, server)
	if err := input(t, server, wire(zh2.FrameData, zh2.FlagPadded, 1, []byte{2, 'v', 0, 0})); err != nil {
		t.Fatal(err)
	}
	update, err := tunnel.SendData([]byte("ack"), false)
	if err != nil {
		t.Fatal(err)
	}
	o, err := server.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	if err := o.Accept(); err != nil {
		t.Fatal(err)
	}
	if err := o.Advance(10, nil); err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
	// The stream rejects the trailers. Their dynamic table entry is still
	// referenced by the next request on the same connection.
	headers(1, zh2.FlagEndStream, []zh2.Header{entry})
	headers(3, zh2.FlagEndStream, append(append([]zh2.Header(nil), requestFields...), entry))
	if pending, err := server.NextOutput(); err != nil || pending != o {
		t.Fatal("sibling overtook the partially written frame", err)
	}
	if r, ok := update.Observe(); !ok || r.Done || r.Written != 1 || r.WireWritten != 10 {
		t.Fatalf("pending tunnel receipt %+v", r)
	}
	if r, ok := snapshot.Observe(); !ok || r.Done || r.WireWritten != 0 {
		t.Fatalf("pending sibling receipt %+v", r)
	}
	if err := o.Advance(len(o.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	if r, ok := update.Observe(); !ok || !r.Done || r.Err != zh2.ErrStreamReset || r.Written != 3 || r.WireWritten != 12 {
		t.Fatalf("settled tunnel receipt %+v", r)
	}
	if err := update.Return(); err != nil {
		t.Fatal(err)
	}
	resets := 0
	for _, f := range outputs(t, server) {
		switch f.Type {
		case zh2.FrameRSTStream:
			if f.StreamID != 1 || binary.BigEndian.Uint32(f.Payload) != zh2.ErrCodeProtocolError {
				t.Fatalf("unexpected reset on stream %d", f.StreamID)
			}
			resets++
		case zh2.FrameWindowUpdate:
			t.Fatal("returned padded DATA credit while loan was held")
		}
	}
	if !sibling || resets != 1 || string(loan.Bytes()) != "v" {
		t.Fatalf("sibling=%t resets=%d loan=%q", sibling, resets, loan.Bytes())
	}
	if r, ok := snapshot.Observe(); !ok || !r.Done || r.Err != nil || r.Written != len("snapshot") {
		t.Fatalf("sibling ticket %+v", r)
	}
	if err := snapshot.Return(); err != nil {
		t.Fatal(err)
	}
	if err := loan.Return(); err != nil {
		t.Fatal(err)
	}
	frames := outputs(t, server)
	if len(frames) != 1 || frames[0].Type != zh2.FrameWindowUpdate || frames[0].StreamID != 0 || binary.BigEndian.Uint32(frames[0].Payload) != 4 {
		t.Fatalf("returned padded credit %+v", frames)
	}
}
