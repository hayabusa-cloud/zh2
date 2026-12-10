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
