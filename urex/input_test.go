// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"bytes"
	"errors"
	"net"
	"testing"
	"time"

	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
)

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
