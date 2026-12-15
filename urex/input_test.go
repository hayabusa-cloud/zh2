// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"bytes"
	"errors"
	"net"
	"slices"
	"testing"
	"time"

	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
)

func peerRequests(t *testing.T, peer net.Conn, first, last uint32) {
	t.Helper()
	fields := []zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
	encoder := zh2.NewHpackEncoder(4096)
	var wire []byte
	for id := first; id <= last; id += 2 {
		block := encoder.Encode(nil, fields)
		off := len(wire)
		wire = append(wire, make([]byte, zh2.FrameSize(len(block)))...)
		zh2.EncodeFrame(wire[off:], zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, id, block)
	}
	if n, err := peer.Write(wire); err != nil || n != len(wire) {
		t.Fatalf("peer wrote %d/%d: %v", n, len(wire), err)
	}
}

func TestNativeInputAfterCleanAbort(t *testing.T) {
	var core *zh2.Conn
	var requests, closes int
	p := oneOutputRecord(t)
	rt, binding := nativeWith(t, h2urex.Options{
		Residents: 1, Quantum: 1, Policy: p,
		Check: func(e urex.Endpoint, f urex.Frontier) error {
			if f == urex.ResumeFrontier && core != nil && core.Closed() {
				t.Error("resume check on closed parser")
			}
			return p.Check(e, f)
		},
		Core: zh2.Options{
			OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
				core = s.Connection()
				requests++
			},
			OnClose: func(_ *zh2.Conn, err error) {
				closes++
				if err != nil {
					t.Errorf("close cause %v", err)
				}
			},
		},
	}, nil)
	peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	peerGET(t, rt, peer)
	// Leave no receipt to settle. The next poll can deliver a borrowed span
	// before the driver detaches the already closed core.
	poll(t, rt, func() bool { return requests == 1 && p.Stats().Used.Records == 0 })
	peerRequests(t, peer, 3, 3)
	core.Abort(nil)
	if _, ok := binding.Endpoint(core); !ok || !core.Closed() {
		t.Fatal("expected closed core with attached endpoint")
	}
	poll(t, rt, func() bool { return closes != 0 })
	if requests != 1 || closes != 1 || !core.Retired() {
		t.Fatalf("requests=%d closes=%d retired=%t", requests, closes, core.Retired())
	}
}

// Hold one prepared PING reply outside the full FIFO. Repeated borrow
// refusals must leave the first 64 wire positions for PING replies.
func TestNativePingService(t *testing.T) {
	p := oneOutputRecord(t)
	var conn *zh2.Conn
	var queued bool
	var response zh2.Result
	rt, binding := nativeWith(t, h2urex.Options{Residents: 1, Policy: p, Check: p.Check, Core: zh2.Options{
		OnReady: func(c *zh2.Conn) { conn = c },
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
			if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true); err != nil {
				t.Fatal(err)
			}
			queued = true
		},
		OnComplete: func(ticket zh2.Ticket) {
			response, _ = ticket.Observe()
			if err := ticket.Return(); err != nil {
				t.Error(err)
			}
		},
	}}, nil)
	peer := dialResident(t, listen(t, rt))
	for range 2 {
		if f := peerOutput(t, rt, peer); f.Type != zh2.FrameSettings {
			t.Fatal(f)
		}
	}
	peerInput(t, peer, zh2.FrameSettings, zh2.FlagACK, 0, nil)
	release := holdOutputRecord(t, rt, binding, p, conn)
	pressure := p.Stats().Pressure
	peerInput(t, peer, zh2.FramePing, 0, 0, make([]byte, 8))
	poll(t, rt, func() bool { return p.Stats().Pressure > pressure })
	for i := range 64 {
		peerInput(t, peer, zh2.FramePing, 0, 0, []byte{byte(i + 1), 0, 0, 0, 0, 0, 0, 0})
	}
	peerRequests(t, peer, 1, 1)
	poll(t, rt, func() bool { return queued })
	release()
	for i := range 65 {
		if i == 64 {
			f := peerOutput(t, rt, peer)
			if f.Type != zh2.FrameHeaders || f.StreamID != 1 || !f.HasFlag(zh2.FlagEndStream) {
				t.Fatalf("expected response before last PING reply, got %+v", f)
			}
		}
		f := peerOutput(t, rt, peer)
		if f.Type != zh2.FramePing || !f.HasFlag(zh2.FlagACK) || len(f.Payload) != 8 || f.Payload[0] != byte(i) {
			t.Fatalf("PING reply %d = %+v", i, f)
		}
	}
	if !response.Done || response.Err != nil || response.WireWritten == 0 {
		t.Fatal(response)
	}
}

func TestNativeBufferedReplyBeforeRequest(t *testing.T) {
	fields := []zh2.Header{
		{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"},
	}
	var client *zh2.Conn
	var replies []uint32
	var writes []zh2.Result
	rt, _ := nativeWith(t, h2urex.Options{Residents: 1, Quantum: 1, Core: zh2.Options{
		OnReady: func(c *zh2.Conn) { client = c },
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
			replies = append(replies, s.ID())
			if s.ID() == 1 {
				if _, _, err := client.Request(fields, true); err != nil {
					t.Error(err)
				}
			}
		},
		OnComplete: func(ticket zh2.Ticket) {
			r, _ := ticket.Observe()
			writes = append(writes, r)
			if err := ticket.Return(); err != nil {
				t.Error(err)
			}
		},
	}}, nil)
	peer := clientPeer(t, rt, 2)
	if _, _, err := client.Request(fields, true); err != nil {
		t.Fatal(err)
	}
	if f := peerOutput(t, rt, peer); f.Type != zh2.FrameHeaders || f.StreamID != 1 {
		t.Fatalf("first request: %+v", f)
	}
	poll(t, rt, func() bool { return len(writes) == 1 })

	// One peer write supplies both replies. Ignored extension frames leave
	// the second in the backlog while the first callback opens stream 3.
	const flags = zh2.FlagEndStream | zh2.FlagEndHeaders
	var span [10 + 32*9 + 10]byte
	n := zh2.EncodeFrame(span[:], zh2.FrameHeaders, flags, 1, []byte{0x88})
	for range 32 {
		n += zh2.EncodeFrame(span[n:], 0xee, 0, 0, nil)
	}
	n += zh2.EncodeFrame(span[n:], zh2.FrameHeaders, flags, 3, []byte{0x88})
	if sent, err := peer.Write(span[:n]); sent != n || err != nil {
		t.Fatalf("peer wrote %d/%d: %v", sent, n, err)
	}
	if f := peerOutput(t, rt, peer); f.Type != zh2.FrameHeaders || f.StreamID != 3 {
		t.Fatalf("second request: %+v", f)
	}
	poll(t, rt, func() bool { return len(replies) > 1 || client.Err() != nil })
	if client.Err() != zh2.ErrProtocolError || !slices.Equal(replies, []uint32{1}) {
		t.Fatalf("responses=%v err=%v", replies, client.Err())
	}
	if f := peerOutput(t, rt, peer); f.Type != zh2.FrameGoAway {
		t.Fatalf("expected GOAWAY, got %+v", f)
	}
	if len(writes) != 2 || writes[1].WireWritten == 0 {
		t.Fatalf("write results: %+v", writes)
	}
}

func TestNativeDataBeforeLoanReturn(t *testing.T) {
	var client *zh2.Conn
	var held zh2.DataLoan
	var deliveries, calls int
	var reset uint32
	policy := outputPolicy(t, 6, urex.PolicyRule[struct{}]{At: urex.DeliveryFrontier,
		Check: func(urex.PolicyView[struct{}]) bool { deliveries++; return true },
	})
	rt, _ := nativeWith(t, h2urex.Options{Residents: 1, Quantum: 1, Policy: policy, Check: policy.Check,
		Core: zh2.Options{InitialWindow: 1, Streams: 1,
			OnReady: func(c *zh2.Conn) { client = c },
			OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) {
				calls++
				if calls == 1 {
					var err error
					held, err = d.Retain()
					if err != nil {
						t.Error(err)
					}
				}
			},
			OnReset: func(_ zh2.StreamRef, code uint32) { reset = code },
			OnComplete: func(ticket zh2.Ticket) {
				if err := ticket.Return(); err != nil {
					t.Error(err)
				}
			},
		}}, nil)
	peer := clientPeer(t, rt, 1)
	fields := []zh2.Header{
		{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"},
	}
	if _, _, err := client.Request(fields, true); err != nil {
		t.Fatal(err)
	}
	if f := peerOutput(t, rt, peer); f.Type != zh2.FrameHeaders || f.StreamID != 1 {
		t.Fatal(f)
	}
	peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders, 1, []byte{0x88})
	peerInput(t, peer, zh2.FrameData, 0, 1, []byte("a"))
	poll(t, rt, func() bool { return calls != 0 })

	// Wait for the owner's delivery of the next frame's first byte.
	// The peer's successful Write alone cannot establish that order.
	var next [10]byte
	zh2.EncodeFrame(next[:], zh2.FrameData, 0, 1, []byte("b"))
	before := deliveries
	if n, err := peer.Write(next[:1]); err != nil || n != 1 {
		t.Fatalf("prefix: %d, %v", n, err)
	}
	poll(t, rt, func() bool { return deliveries > before })
	if err := held.Return(); err != nil {
		t.Fatal(err)
	}
	for _, id := range []uint32{0, 1} {
		f := peerOutput(t, rt, peer)
		if n, err := zh2.ParseWindowUpdate(f); f.Type != zh2.FrameWindowUpdate || f.StreamID != id || n != 1 || err != nil {
			t.Fatalf("update on %d: %+v, %v", id, f, err)
		}
	}
	if n, err := peer.Write(next[1:]); err != nil || n != 9 {
		t.Fatalf("suffix: %d, %v", n, err)
	}
	poll(t, rt, func() bool { return calls > 1 || reset != 0 || client.Err() != nil })
	if calls != 1 || reset != zh2.ErrCodeFlowControlError || client.Err() != nil {
		t.Fatalf("callbacks=%d reset=%d err=%v", calls, reset, client.Err())
	}
}

func TestNativeInputResumeCheck(t *testing.T) {
	for _, path := range []string{"borrowed", "buffered"} {
		t.Run(path, func(t *testing.T) {
			refusal := errors.New("request delivery declined")
			allow := true
			policy := oneOutputRecord(t)
			var requests []uint32
			var closes []error
			rt, _ := nativeWith(t, h2urex.Options{
				Residents: 1, Quantum: 1, Policy: policy,
				Check: func(e urex.Endpoint, f urex.Frontier) error {
					if !allow && f == urex.ResumeFrontier {
						return refusal
					}
					return policy.Check(e, f)
				},
				Core: zh2.Options{
					OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
						requests = append(requests, s.ID())
						if path == "buffered" {
							allow = false
						}
					},
					OnClose: func(_ *zh2.Conn, err error) { closes = append(closes, err) },
				},
			}, nil)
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
			peerInput(t, peer, zh2.FrameSettings, zh2.FlagACK, 0, nil)
			if path == "buffered" {
				peerRequests(t, peer, 1, 3)
			} else {
				peerRequests(t, peer, 1, 1)
				poll(t, rt, func() bool { return len(requests) > 0 })
				allow = false
				peerRequests(t, peer, 3, 3)
			}
			poll(t, rt, func() bool { return len(closes) > 0 })
			if !slices.Equal(requests, []uint32{1}) || len(closes) != 1 || closes[0] != refusal {
				t.Fatalf("requests %v, close %v; want stream 1 and the resume refusal", requests, closes)
			}
		})
	}
}

func TestNativeInputAfterWriteCallback(t *testing.T) {
	t.Run("policy-refusal", func(t *testing.T) { testInputAfterWriteCallback(t, false) })
	t.Run("clean-close", func(t *testing.T) { testInputAfterWriteCallback(t, true) })
}

func testInputAfterWriteCallback(t *testing.T, closeInCallback bool) {
	refusal := errors.New("write completion closed request admission")
	policy := oneOutputRecord(t)
	var core *zh2.Conn
	var received, atCompletion, resumeChecks int
	var closed bool
	var cause error
	rt, _ := nativeWith(t, h2urex.Options{
		Residents: 1, Quantum: 1, Policy: policy,
		Check: func(e urex.Endpoint, f urex.Frontier) error {
			if atCompletion > 0 && f == urex.ResumeFrontier {
				resumeChecks++
				return refusal
			}
			return policy.Check(e, f)
		},
		Core: zh2.Options{
			OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
				received++
				if s.ID() == 3 {
					core = s.Connection()
					if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, true); err != nil {
						t.Fatal(err)
					}
				}
			},
			OnComplete: func(ticket zh2.Ticket) {
				if err := ticket.Return(); err != nil {
					t.Fatal(err)
				}
				atCompletion = received
				if closeInCallback {
					core.Abort(nil)
				}
			},
			OnClose: func(_ *zh2.Conn, err error) { closed, cause = true, err },
		},
	}, nil)
	peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	peerGET(t, rt, peer)
	poll(t, rt, func() bool { return received == 1 })
	const count = 32
	peerRequests(t, peer, 3, 2*count-1)
	poll(t, rt, func() bool { return closed })
	if atCompletion < 2 || atCompletion >= count || received != atCompletion {
		t.Fatalf("requests at completion %d, at close %d, sent %d", atCompletion, received, count)
	}
	wantChecks, wantCause := 1, refusal
	if closeInCallback {
		wantChecks, wantCause = 0, nil
	}
	if resumeChecks != wantChecks || cause != wantCause {
		t.Fatalf("resume checks %d, close cause %v; want %d, %v", resumeChecks, cause, wantChecks, wantCause)
	}
}

func TestNativeInputCapacityAndReuse(t *testing.T) {
	var ready *zh2.Conn
	var cause error
	var closes int
	p := oneOutputRecord(t)
	rt, _ := nativeWith(t, h2urex.Options{Residents: 1, Quantum: 1, InputBytes: 8192, Policy: p, Check: p.Check, Core: zh2.Options{
		OnReady: func(c *zh2.Conn) { ready = c },
		OnClose: func(_ *zh2.Conn, err error) { cause = err; closes++ },
	}}, nil)
	addr := listen(t, rt)
	peer := dialResident(t, addr)
	poll(t, rt, func() bool { return ready != nil })
	first := ready
	if err := peer.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	// Queue a burst of empty extension frames before the next owner turn.
	// One frame per turn leaves almost all of each receive in the backlog.
	frame := make([]byte, zh2.FrameSize(0))
	zh2.EncodeFrame(frame, 0xee, 0, 0, nil)
	burst := bytes.Repeat(frame, 4096)
	if n, err := peer.Write(burst); err != nil || n != len(burst) {
		t.Fatalf("burst: sent %d bytes, err=%v", n, err)
	}
	poll(t, rt, func() bool { return closes != 0 })
	if cause != zh2.ErrCapacity || closes != 1 || !first.Closed() {
		t.Fatalf("overflow: cause=%v closes=%d closed=%t", cause, closes, first.Closed())
	}
	// Close notification can precede release of an outstanding SETTINGS write.
	poll(t, rt, func() bool { return first.Retired() && p.Stats().Residents == 0 })
	ready = nil
	dialResident(t, addr)
	poll(t, rt, func() bool { return ready != nil })
	if ready != first || ready.Err() != nil {
		t.Fatal("reused core retained the previous backlog or cause")
	}
}

func TestNativeQueuedDataBeforeEOF(t *testing.T) {
	const frameBytes, frames = 64, 640
	const burstFrames, queuedFrames = 16, 80
	wire := make([]byte, frames*frameBytes)
	for i := range frames {
		var flags uint8
		if i == frames-1 {
			flags = zh2.FlagEndStream
		}
		payload := bytes.Repeat([]byte{byte(i)}, frameBytes-9)
		zh2.EncodeFrame(wire[i*frameBytes:], zh2.FrameData, flags, 1, payload)
	}

	for _, tc := range []struct {
		name     string
		capacity int
		truncate int
		wantErr  error
	}{
		{"complete", 8193, 0, nil},
		{"partial-final-frame", 8249, 1, zh2.ErrProtocolError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var received int
			var responded, closed bool
			var closeErr error
			rt, _ := nativeWith(t, h2urex.Options{Residents: 1, Quantum: 1, InputBytes: tc.capacity, Core: zh2.Options{
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
					if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, true); err != nil {
						t.Error(err)
					}
				},
				OnComplete: func(ticket zh2.Ticket) {
					if err := ticket.Return(); err != nil {
						t.Error(err)
					}
					responded = true
				},
				OnData: func(_ zh2.StreamRef, chunk zh2.DataChunk, end bool) {
					if received >= frames || !bytes.Equal(chunk.Bytes(), wire[received*frameBytes+9:(received+1)*frameBytes]) || end != (received == frames-1) {
						t.Errorf("unexpected DATA at frame %d, length %d, end %t", received, len(chunk.Bytes()), end)
					}
					received++
				},
				OnClose: func(_ *zh2.Conn, err error) { closed, closeErr = true, err },
			}}, nil)
			peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			if _, err := peer.Write([]byte(zh2.ClientPreface)); err != nil {
				t.Fatal(err)
			}
			peerInput(t, peer, zh2.FrameSettings, 0, 0, nil)
			headers := []zh2.Header{{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
			peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders, 1, zh2.NewHpackEncoder(4096).Encode(nil, headers))
			poll(t, rt, func() bool { return responded || closed })

			// Add another burst while earlier frames are still queued. Half-close
			// immediately after the last write, with a full or partial last frame.
			for first := 0; first < frames; first += burstFrames {
				next := first + burstFrames
				limit := min(next*frameBytes, len(wire)-tc.truncate)
				if _, err := peer.Write(wire[first*frameBytes : limit]); err != nil {
					t.Fatal(err)
				}
				if next < frames {
					poll(t, rt, func() bool { return received >= next-queuedFrames || closed })
					if closed {
						t.Fatalf("closed after %d frames: %v", received, closeErr)
					}
				}
			}
			if err := peer.(*net.TCPConn).CloseWrite(); err != nil {
				t.Fatal(err)
			}
			poll(t, rt, func() bool { return closed })
			wantFrames := (len(wire) - tc.truncate) / frameBytes
			if received != wantFrames || !errors.Is(closeErr, tc.wantErr) {
				t.Fatalf("delivered %d frames, close %v; want %d, %v", received, closeErr, wantFrames, tc.wantErr)
			}
		})
	}
}
