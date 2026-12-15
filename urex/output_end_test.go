// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"slices"
	"testing"
	"time"

	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
)

func TestNativeOutputEndSettlesCommands(t *testing.T) {
	policy := oneOutputRecord(t)
	streams := make(map[uint32]zh2.StreamRef)
	var resets []uint32
	var deliveries int
	completed := make(map[zh2.Ticket]zh2.Result)
	rt, binding := nativeWith(t, h2urex.Options{Residents: 1, Policy: policy, Check: policy.Check, Core: zh2.Options{
		Check: func(e zh2.Event) error {
			if e.Stream.ID() == 7 && e.Frontier == zh2.ReceiveDataFrontier {
				return context.Canceled
			}
			return nil
		},
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { streams[s.ID()] = s },
		OnReset: func(s zh2.StreamRef, code uint32) {
			resets = append(resets, s.ID())
			if code != zh2.ErrCodeCancel {
				t.Errorf("stream %d reset code %d", s.ID(), code)
			}
		},
		OnData: func(s zh2.StreamRef, d zh2.DataChunk, end bool) {
			deliveries++
			if s.ID() != 5 || string(d.Bytes()) != "part" || !end {
				t.Errorf("stream %d received %q, end=%t", s.ID(), d.Bytes(), end)
			}
		},
		OnComplete: func(ticket zh2.Ticket) {
			result, ok := ticket.Observe()
			if !ok || !result.Done {
				t.Errorf("invalid completion: %+v %t", result, ok)
			}
			if _, duplicate := completed[ticket]; duplicate {
				t.Error("duplicate completion")
			}
			completed[ticket] = result
			if err := ticket.Return(); err != nil {
				t.Error(err)
			}
		},
	}}, nil)
	peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if err := peer.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	peerGET(t, rt, peer)
	fields := []zh2.Header{
		{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/upload"},
	}
	encoder := zh2.NewHpackEncoder(4096)
	for _, id := range []uint32{3, 5, 7} {
		peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders, id, encoder.Encode(nil, fields))
	}
	poll(t, rt, func() bool { return len(streams) == 4 })
	stream := streams[1]
	core := stream.Connection()
	endpoint, ok := binding.Endpoint(core)
	if !ok {
		t.Fatal("missing endpoint")
	}
	opts, err := binding.Configure(urex.DefaultRuntimeOptions())
	if err != nil {
		t.Fatal(err)
	}
	release := holdOutputRecord(t, rt, binding, policy, core)
	pressure := policy.Stats().Pressure
	info, err := stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "103"}}, false)
	if err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool { return policy.Stats().Pressure > pressure })
	if err := opts.Stream.End(endpoint, urex.Output); err != nil {
		t.Fatal(err)
	}
	wire := pollPeer(t, rt, func() (int64, error) { return io.Copy(io.Discard, peer) })
	if wire != 0 || core.Closed() {
		t.Fatalf("after local FIN: wire=%d closed=%t err=%v", wire, core.Closed(), core.Err())
	}
	if r, ok := completed[info]; !ok || !r.Done || r.Err != zh2.ErrClosed || r.WireWritten != 0 {
		t.Errorf("prepared response after local FIN: present=%t result=%+v", ok, r)
	}
	if ticket, err := stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true); err != zh2.ErrClosed || ticket != (zh2.Ticket{}) {
		t.Errorf("new response after local FIN: returned ticket=%t err=%v", ticket != (zh2.Ticket{}), err)
	}
	release()
	peerInput(t, peer, zh2.FrameRSTStream, 0, 1, zh2.EncodeRSTStream(zh2.ErrCodeCancel))
	poll(t, rt, func() bool { return len(resets) != 0 || core.Closed() })
	if !slices.Equal(resets, []uint32{1}) || core.Closed() {
		t.Errorf("peer reset after local FIN: streams=%v closed=%t err=%v", resets, core.Closed(), core.Err())
	}
	if err := streams[3].Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	peerInput(t, peer, zh2.FrameData, zh2.FlagEndStream, 3, []byte("last"))
	peerInput(t, peer, zh2.FrameData, zh2.FlagEndStream, 7, []byte("canceled upload"))
	peerInput(t, peer, zh2.FrameData, zh2.FlagEndStream, 5, []byte("part"))
	poll(t, rt, func() bool { return deliveries != 0 || core.Closed() })
	if !slices.Equal(resets, []uint32{1, 3, 7}) || deliveries != 1 || core.Closed() || core.Err() != nil {
		t.Fatalf("after local cancel: reset streams=%v deliveries=%d parent=%v", resets, deliveries, core.Err())
	}
}

func TestNativeOutputEndFromHeaderCompletion(t *testing.T) {
	var stream zh2.StreamRef
	var headers, body zh2.Ticket
	var endOutput func() error
	var completed int
	rt, binding := native(t, zh2.Options{
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
		OnComplete: func(ticket zh2.Ticket) {
			if ticket == headers {
				if err := endOutput(); err != nil {
					t.Fatal(err)
				}
			}
			completed++
		},
	})
	peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	peerGET(t, rt, peer)
	poll(t, rt, func() bool { return stream.Valid() })
	endpoint, ok := binding.Endpoint(stream.Connection())
	if !ok {
		t.Fatal("missing endpoint")
	}
	opts, err := binding.Configure(urex.DefaultRuntimeOptions())
	if err != nil {
		t.Fatal(err)
	}
	// The transport refuses new writes before its end notification arrives.
	endOutput = func() error { return opts.Stream.End(endpoint, urex.Output) }
	headers, err = stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false)
	if err != nil {
		t.Fatal(err)
	}
	body, err = stream.SendData([]byte("queued"), true)
	if err != nil {
		t.Fatal(err)
	}
	response := peerOutput(t, rt, peer)
	if response.Type != zh2.FrameHeaders || response.StreamID != 1 {
		t.Fatalf("expected response HEADERS, got %+v", response)
	}
	if n := pollPeer(t, rt, func() (int64, error) { return io.Copy(io.Discard, peer) }); n != 0 {
		t.Fatalf("received %d bytes after HEADERS", n)
	}
	if r, ok := headers.Observe(); !ok || !r.Done || r.Err != nil || r.WireWritten != zh2.FrameSize(len(response.Payload)) {
		t.Fatalf("headers: %+v", r)
	}
	if r, ok := body.Observe(); !ok || !r.Done || r.Err != zh2.ErrClosed || r.WireWritten != 0 || completed != 2 {
		t.Fatalf("body: %+v, completions=%d", r, completed)
	}
	if headers.Return() != nil || body.Return() != nil {
		t.Fatal("unsettled tickets")
	}
}

func TestNativePeerDrainAfterOutputEnd(t *testing.T) {
	var stream zh2.StreamRef
	var closeCause error
	var resets, closes int
	rt, binding := nativeWith(t, h2urex.Options{Residents: 1, DrainTimeout: time.Second, Core: zh2.Options{
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
		OnReset: func(s zh2.StreamRef, code uint32) {
			resets++
			if s != stream || code != zh2.ErrCodeCancel {
				t.Errorf("reset stream %d with code %d", s.ID(), code)
			}
		},
		OnClose: func(_ *zh2.Conn, err error) {
			closes++
			closeCause = err
		},
	}}, nil)
	peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	peerGET(t, rt, peer)
	poll(t, rt, func() bool { return stream.Valid() })
	core := stream.Connection()
	endpoint, ok := binding.Endpoint(core)
	if !ok {
		t.Fatal("missing endpoint")
	}
	opts, err := binding.Configure(urex.DefaultRuntimeOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := opts.Stream.End(endpoint, urex.Output); err != nil {
		t.Fatal(err)
	}
	trailing := pollPeer(t, rt, func() (int64, error) { return io.Copy(io.Discard, peer) })
	if trailing != 0 || core.Closed() {
		t.Fatalf("local FIN: trailing bytes=%d closed=%t", trailing, core.Closed())
	}

	peerInput(t, peer, zh2.FrameGoAway, 0, 0, zh2.EncodeGoAway(0, zh2.ErrCodeNoError))
	poll(t, rt, func() bool { return core.Draining() || core.Closed() })
	if core.Closed() || core.Drained() || !stream.Valid() {
		t.Fatal("peer GOAWAY retired an outstanding request")
	}
	peerInput(t, peer, zh2.FrameRSTStream, 0, stream.ID(), zh2.EncodeRSTStream(zh2.ErrCodeCancel))
	poll(t, rt, func() bool { return closes != 0 })
	if resets != 1 || closes != 1 || closeCause != nil || !core.Retired() {
		t.Fatalf("after last stream: resets=%d closes=%d cause=%v retired=%t", resets, closes, closeCause, core.Retired())
	}
}

func TestNativeOutputEndAccountsLastReceipt(t *testing.T) {
	for _, tc := range []struct {
		name  string
		size  int
		reset bool
		want  error
	}{
		{"whole frame", 100, false, nil},
		{"one block of frame", 16384, false, zh2.ErrClosed},
		{"one block after reset", 16384, true, zh2.ErrStreamReset},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var core *zh2.Conn
			policy := outputPolicy(t, 1, urex.PolicyRule[struct{}]{
				At: urex.ResumeFrontier,
				Check: func(urex.PolicyView[struct{}]) bool {
					if core != nil && core.Closed() {
						t.Error("resume check after output end closed the core")
					}
					return true
				},
			})
			var stream zh2.StreamRef
			rt, binding := nativeWith(t, h2urex.Options{Residents: 1, Policy: policy, Check: policy.Check,
				Core: zh2.Options{OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s }},
			}, nil)
			peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			if err := peer.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}
			peerGET(t, rt, peer)
			poll(t, rt, func() bool { return stream.Valid() })
			head, err := stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false)
			if err != nil {
				t.Fatal(err)
			}
			if f := peerOutput(t, rt, peer); f.Type != zh2.FrameHeaders {
				t.Fatalf("response frame %d", f.Type)
			}
			poll(t, rt, func() bool { return policy.Stats().Used.Records == 0 })
			if err := head.Return(); err != nil {
				t.Fatal(err)
			}
			core = stream.Connection()
			ep, ok := binding.Endpoint(core)
			if !ok {
				t.Fatal("missing native endpoint")
			}
			opts, err := binding.Configure(urex.DefaultRuntimeOptions())
			if err != nil {
				t.Fatal(err)
			}
			data := bytes.Repeat([]byte("a"), tc.size)
			body, err := stream.SendData(data, false)
			if err != nil {
				t.Fatal(err)
			}
			poll(t, rt, func() bool { return policy.Stats().Used.Records == 1 })
			if r, ok := body.Observe(); !ok || r.Done {
				t.Fatalf("expected an outstanding receipt: %+v", r)
			}
			if tc.reset {
				if err := stream.Reset(zh2.ErrCodeCancel); err != nil {
					t.Fatal(err)
				}
			}
			if err := opts.Stream.End(ep, urex.Output); err != nil {
				t.Fatal(err)
			}
			received := pollPeer(t, rt, func() ([]byte, error) { return io.ReadAll(peer) })
			frame := make([]byte, zh2.FrameSize(len(data)))
			zh2.EncodeFrame(frame, zh2.FrameData, 0, stream.ID(), data)
			count := min(len(frame), 8192)
			if !bytes.Equal(received, frame[:count]) {
				t.Fatalf("peer received %d bytes, want frame prefix of %d", len(received), count)
			}
			want := zh2.Result{Done: true, Released: true, Written: count - 9, WireWritten: count, Err: tc.want}
			if r, ok := body.Observe(); !ok || r != want || core.Closed() != tc.reset || policy.Stats().Used.Records != 0 {
				t.Errorf("receipt=%+v want=%+v closed=%t outstanding records=%d", r, want, core.Closed(), policy.Stats().Used.Records)
			}
			if tc.reset && core.Err() != zh2.ErrClosed {
				t.Errorf("parent close cause = %v", core.Err())
			}
			if err := body.Return(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
