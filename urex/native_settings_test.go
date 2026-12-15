// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"bytes"
	"io"
	"net"
	"slices"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
)

func oneOutputRecord(t *testing.T) *urex.Policy[struct{}] {
	t.Helper()
	return outputPolicy(t, 6)
}

func outputPolicy(t *testing.T, outputBlocks int, rules ...urex.PolicyRule[struct{}]) *urex.Policy[struct{}] {
	t.Helper()
	p, err := urex.NewPolicy(urex.PolicyOptions[struct{}]{
		Residents: 1, Inbound: 1, Outbound: 1, Reservations: 16, ControlReservations: 4,
		Budget:         urex.Resources{Bytes: 65536, Blocks: 2 + outputBlocks, Records: 1, Spans: 8, Requests: 8, Receipts: 4, Waiters: 4},
		ControlReserve: urex.Resources{Requests: 2}, Observations: 32, Rules: rules,
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func holdOutputRecord(t *testing.T, rt *urex.Runtime, b *h2urex.Binding, p *urex.Policy[struct{}], c *zh2.Conn) func() {
	t.Helper()
	poll(t, rt, func() bool { return p.Stats().Used.Records == 0 })
	e, ok := b.Endpoint(c)
	if !ok {
		t.Fatal("missing native endpoint")
	}
	r, err := p.Reserve(e, urex.Resources{Records: 1})
	if err != nil {
		t.Fatal(err)
	}
	release := func() {
		if r == (urex.Reservation{}) {
			return
		}
		if err := r.Return(); err != nil {
			t.Error(err)
		}
		r = urex.Reservation{}
		b.Wake()
	}
	t.Cleanup(release)
	return release
}

// Complete a blocking peer operation while its native counterpart is serviced
// on the test's runtime owner.
func pollPeer[T any](t *testing.T, rt *urex.Runtime, read func() (T, error)) T {
	t.Helper()
	type result struct {
		value T
		err   error
	}
	done := make(chan result, 1)
	go func() {
		v, err := read()
		done <- result{v, err}
	}()
	var r result
	poll(t, rt, func() bool {
		select {
		case r = <-done:
			return true
		default:
			return false
		}
	})
	if r.err != nil {
		t.Fatal(r.err)
	}
	return r.value
}

func peerOutput(t *testing.T, rt *urex.Runtime, peer net.Conn) zh2.Frame {
	t.Helper()
	return pollPeer(t, rt, func() (zh2.Frame, error) {
		var header [9]byte
		if _, err := io.ReadFull(peer, header[:]); err != nil {
			return zh2.Frame{}, err
		}
		n := int(header[0])<<16 | int(header[1])<<8 | int(header[2])
		frame := make([]byte, 9+n)
		copy(frame, header[:])
		if _, err := io.ReadFull(peer, frame[9:]); err != nil {
			return zh2.Frame{}, err
		}
		f, _, err := zh2.ParseFrame(frame)
		return f, err
	})
}

func peerInput(t *testing.T, peer net.Conn, typ, flags uint8, id uint32, payload []byte) {
	t.Helper()
	p := make([]byte, 9+len(payload))
	zh2.EncodeFrame(p, typ, flags, id, payload)
	n, err := peer.Write(p)
	if err != nil || n != len(p) {
		t.Fatalf("peer wrote %d/%d: %v", n, len(p), err)
	}
}

func peerGET(t *testing.T, rt *urex.Runtime, peer net.Conn) {
	t.Helper()
	if _, err := peer.Write(zh2.ClientPreface); err != nil {
		t.Fatal(err)
	}
	peerInput(t, peer, zh2.FrameSettings, 0, 0, nil)
	for range 2 {
		if f := peerOutput(t, rt, peer); f.Type != zh2.FrameSettings {
			t.Fatalf("opening frame type %d", f.Type)
		}
	}
	peerInput(t, peer, zh2.FrameSettings, zh2.FlagACK, 0, nil)
	fields := []zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
	peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, 1, zh2.NewHpackEncoder(4096).Encode(nil, fields))
}

// Hold the only output record until we have observed the peer's first
// request or error. The runtime can still deliver input in the meantime.
func beforeSettings(t *testing.T, opts zh2.Options) (*urex.Runtime, *zh2.Conn, net.Conn, func()) {
	t.Helper()
	policy := oneOutputRecord(t)
	var held urex.Reservation
	var core *zh2.Conn
	opts.OnReady = func(c *zh2.Conn) { core = c }
	rt, b := nativeWith(t, h2urex.Options{
		Residents: 1, Quantum: 1, Policy: policy, Core: opts,
		Check: func(e urex.Endpoint, f urex.Frontier) error {
			if f == urex.ResumeFrontier && core == nil && held == (urex.Reservation{}) {
				// Keep the initial SETTINGS private while servicing peer input.
				var err error
				held, err = policy.Reserve(e, urex.Resources{Records: 1})
				if err != nil {
					t.Fatal(err)
				}
			}
			return policy.Check(e, f)
		},
	}, nil)
	release := func() {
		if held != (urex.Reservation{}) {
			if err := held.Return(); err != nil {
				t.Error(err)
			}
			held = urex.Reservation{}
			b.Wake()
		}
	}
	t.Cleanup(release)
	peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { peer.Close() })
	if _, err := peer.Write(zh2.ClientPreface); err != nil {
		t.Fatal(err)
	}
	peerInput(t, peer, zh2.FrameSettings, 0, 0, nil)
	poll(t, rt, func() bool { return core != nil && policy.Stats().Pressure > 0 })
	return rt, core, peer, release
}

func TestNativeSettingsACKBeforeAdmission(t *testing.T) {
	var requests, closed int
	rt, core, peer, release := beforeSettings(t, zh2.Options{
		OnHeaders: func(zh2.StreamRef, []zh2.Header, bool) { requests++ },
		OnClose: func(_ *zh2.Conn, err error) {
			closed++
			if err != zh2.ErrProtocolError {
				t.Errorf("close: %v", err)
			}
		},
	})
	peerInput(t, peer, zh2.FrameSettings, zh2.FlagACK, 0, nil)
	fields := []zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
	peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, 1, zh2.NewHpackEncoder(4096).Encode(nil, fields))
	poll(t, rt, func() bool { return core.Err() != nil || requests != 0 })
	release()
	if core.Err() != zh2.ErrProtocolError || requests != 0 {
		t.Fatalf("early ACK: err=%v requests=%d", core.Err(), requests)
	}
	for _, ack := range []bool{false, true} {
		if f := peerOutput(t, rt, peer); f.Type != zh2.FrameSettings || f.HasFlag(zh2.FlagACK) != ack {
			t.Fatalf("expected SETTINGS ack=%t, got %+v", ack, f)
		}
	}
	f := peerOutput(t, rt, peer)
	if _, code, _, err := zh2.ParseGoAway(f); f.Type != zh2.FrameGoAway || err != nil || code != zh2.ErrCodeProtocolError {
		t.Fatalf("GOAWAY: type=%d code=%d err=%v", f.Type, code, err)
	}
	poll(t, rt, func() bool { return closed > 0 })
	if closed != 1 || !core.Retired() {
		t.Fatalf("closed=%d retired=%t", closed, core.Retired())
	}
}

func TestNativeConnectBeforeAdmission(t *testing.T) {
	var requests []uint32
	var reset uint32
	rt, core, peer, release := beforeSettings(t, zh2.Options{
		EnableConnect: true,
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
			requests = append(requests, s.ID())
		},
		OnReset: func(_ zh2.StreamRef, code uint32) { reset = code },
	})
	fields := []zh2.Header{
		{Name: ":method", Value: "CONNECT"}, {Name: ":protocol", Value: "test"},
		{Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"},
		{Name: ":path", Value: "/"},
	}
	enc := zh2.NewHpackEncoder(4096)
	peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders, 1, enc.Encode(nil, fields))
	poll(t, rt, func() bool { return reset != 0 || len(requests) > 0 || core.Err() != nil })
	if reset != zh2.ErrCodeProtocolError || len(requests) != 0 || core.Err() != nil {
		t.Fatalf("early CONNECT: reset=%d requests=%v err=%v", reset, requests, core.Err())
	}
	release()
	for _, ack := range []bool{false, true} {
		if f := peerOutput(t, rt, peer); f.Type != zh2.FrameSettings || f.HasFlag(zh2.FlagACK) != ack {
			t.Fatalf("expected SETTINGS ack=%t, got %+v", ack, f)
		}
	}
	f := peerOutput(t, rt, peer)
	if code, err := zh2.ParseRSTStream(f); f.Type != zh2.FrameRSTStream || f.StreamID != 1 || code != zh2.ErrCodeProtocolError || err != nil {
		t.Fatalf("expected reset of stream 1: %+v", f)
	}
	peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders, 3, enc.Encode(nil, fields))
	poll(t, rt, func() bool { return len(requests) > 0 || core.Err() != nil })
	if !slices.Equal(requests, []uint32{3}) {
		t.Fatalf("requests after advertisement: %v, err=%v", requests, core.Err())
	}
}

func TestNativeDataRecordCapacity(t *testing.T) {
	for _, tc := range []struct {
		name     string
		blocks   int
		releases []uint64
	}{{"one block", 1, []uint64{1, 1, 1}}, {"two blocks", 2, []uint64{2, 1}}} {
		t.Run(tc.name, func(t *testing.T) {
			policy := outputPolicy(t, tc.blocks)
			var stream zh2.StreamRef
			var body zh2.Ticket
			var result zh2.Result
			completions := 0
			rt, binding := nativeWith(t, h2urex.Options{Residents: 1, Policy: policy, Check: policy.Check, Core: zh2.Options{
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
				OnComplete: func(tk zh2.Ticket) {
					if tk == body {
						result, _ = tk.Observe()
						completions++
					}
					if err := tk.Return(); err != nil {
						t.Error(err)
					}
				},
			}}, nil)
			peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			peerGET(t, rt, peer)
			poll(t, rt, func() bool { return stream.Valid() })
			if _, err := stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false); err != nil {
				t.Fatal(err)
			}
			if f := peerOutput(t, rt, peer); f.Type != zh2.FrameHeaders {
				t.Fatalf("response frame type %d", f.Type)
			}
			poll(t, rt, func() bool { return policy.Stats().Used.Records == 0 })
			endpoint, ok := binding.Endpoint(stream.Connection())
			if !ok {
				t.Fatal("missing endpoint")
			}
			hold, err := policy.Reserve(endpoint, urex.Resources{Blocks: tc.blocks})
			if err != nil {
				t.Fatal(err)
			}
			payload := make([]byte, 16<<10)
			for i := range payload {
				payload[i] = byte(i ^ (i >> 8))
			}
			pressure := policy.Stats().Pressure
			body, err = stream.SendData(payload, true)
			if err != nil {
				t.Fatal(err)
			}
			poll(t, rt, func() bool { return policy.Stats().Pressure > pressure })
			if r, live := body.Observe(); !live || r.Done || r.Written != 0 || r.WireWritten != 0 {
				t.Fatalf("blocked DATA receipt %+v, valid=%t", r, live)
			}
			var observations [32]urex.Observation
			policy.DrainObservations(observations[:])
			if err := hold.Return(); err != nil {
				t.Fatal(err)
			}
			binding.Wake()
			frame := peerOutput(t, rt, peer)
			if frame.Type != zh2.FrameData || frame.StreamID != 1 || frame.Flags != zh2.FlagEndStream || !bytes.Equal(frame.Payload, payload) {
				t.Fatalf("DATA on wire: type=%d stream=%d flags=%x bytes=%d", frame.Type, frame.StreamID, frame.Flags, len(frame.Payload))
			}
			poll(t, rt, func() bool { return completions != 0 })
			if completions != 1 || result != (zh2.Result{Done: true, Released: true, Written: len(payload), WireWritten: len(payload) + 9}) {
				t.Fatalf("%d DATA receipts, result %+v", completions, result)
			}
			var releases []uint64
			for _, observation := range observations[:policy.DrainObservations(observations[:])] {
				if observation.Kind == urex.ReleaseObservation {
					releases = append(releases, observation.Count)
				}
			}
			if !slices.Equal(releases, tc.releases) {
				t.Fatalf("released blocks by record %v, want %v", releases, tc.releases)
			}
		})
	}
}

func clientPeer(t *testing.T, rt *urex.Runtime, limit uint32) net.Conn {
	t.Helper()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if err := ln.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Connect("tcp4", ln.Addr().String()); err != nil {
		t.Fatal(err)
	}
	peer := pollPeer(t, rt, ln.Accept)
	t.Cleanup(func() { peer.Close() })
	if err = peer.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	peerLimit(t, peer, limit)
	preface := make([]byte, len(zh2.ClientPreface))
	pollPeer(t, rt, func() (int, error) { return io.ReadFull(peer, preface) })
	if !bytes.Equal(preface, zh2.ClientPreface) {
		t.Fatalf("client preface %q", preface)
	}
	if f := peerOutput(t, rt, peer); f.Type != zh2.FrameSettings || f.HasFlag(zh2.FlagACK) {
		t.Fatalf("initial settings: %+v", f)
	}
	peerInput(t, peer, zh2.FrameSettings, zh2.FlagACK, 0, nil)
	if f := peerOutput(t, rt, peer); f.Type != zh2.FrameSettings || !f.HasFlag(zh2.FlagACK) {
		t.Fatalf("initial ACK: %+v", f)
	}
	return peer
}

func peerLimit(t *testing.T, peer net.Conn, limit uint32) {
	t.Helper()
	peerInput(t, peer, zh2.FrameSettings, 0, 0, zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsMaxConcurrentStreams, Value: limit}}))
}

func TestNativeHeaderTable(t *testing.T) {
	var c *zh2.Conn
	var replies int
	response := []zh2.Header{{Name: ":status", Value: "204"}, {Name: "x-version"}}
	rt, binding := native(t, zh2.Options{
		OnReady:    func(core *zh2.Conn) { c = core },
		OnComplete: returnTicket(t),
		OnHeaders: func(_ zh2.StreamRef, h []zh2.Header, end bool) {
			if !end || !slices.Equal(h, response) {
				t.Fatal("unexpected response fields")
			}
			replies++
		},
	})
	peer := clientPeer(t, rt, 1)
	endpoint, ok := binding.Endpoint(c)
	if !ok {
		t.Fatal("client missing after handshake")
	}

	request := []zh2.Header{
		{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}, {Name: "x-version"},
	}
	var decoded []zh2.Header
	decoder := zh2.NewHpackDecoder(4096, func(h zh2.Header) { decoded = append(decoded, h) })
	encoder := zh2.NewHpackEncoder(4096)
	// Each new value is indexed on the next stream. Both directions
	// wrap their field storage while the same endpoint stays live.
	for i := range 12 {
		value := string(bytes.Repeat([]byte{byte('a' + i/2)}, 1024))
		request[4].Value, response[1].Value = value, value
		s, _, err := binding.Request(endpoint, request, true)
		if err != nil {
			t.Fatal(err)
		}
		f := peerOutput(t, rt, peer)
		if f.Type != zh2.FrameHeaders || f.StreamID != s.ID() {
			t.Fatalf("expected opening for stream %d", s.ID())
		}
		decoded = decoded[:0]
		if err := decoder.Decode(f.Payload); err != nil || !slices.Equal(decoded, request) {
			t.Fatalf("stream %d: incorrect request fields, %v", s.ID(), err)
		}
		peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, f.StreamID, encoder.Encode(nil, response))
		poll(t, rt, func() bool { return replies == i+1 })
	}
}

func TestNativeHeadersBeforeOpening(t *testing.T) {
	p := oneOutputRecord(t)
	var c *zh2.Conn
	var closed int
	rt, b := nativeWith(t, h2urex.Options{Residents: 1, Policy: p, Check: p.Check, Core: zh2.Options{
		OnReady:   func(core *zh2.Conn) { c = core },
		OnHeaders: func(zh2.StreamRef, []zh2.Header, bool) { t.Error("unsolicited response") },
		OnClose: func(_ *zh2.Conn, err error) {
			closed++
			if err != zh2.ErrProtocolError {
				t.Errorf("close cause: %v", err)
			}
		},
	}}, nil)
	peer := clientPeer(t, rt, 1)
	release := holdOutputRecord(t, rt, b, p, c)
	pressure := p.Stats().Pressure
	s, ticket, err := c.Request([]zh2.Header{
		{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"},
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool { return p.Stats().Pressure > pressure })
	// No CONTINUATION is needed to reject a reply to a private request.
	peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndStream, s.ID(), nil)
	poll(t, rt, func() bool { return c.Err() != nil })
	release()
	f := peerOutput(t, rt, peer)
	if _, code, _, err := zh2.ParseGoAway(f); f.Type != zh2.FrameGoAway || err != nil || code != zh2.ErrCodeProtocolError {
		t.Fatalf("first frame: type=%d code=%d err=%v", f.Type, code, err)
	}
	if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != zh2.ErrProtocolError || r.WireWritten != 0 {
		t.Fatalf("opening result: %+v valid=%t", r, ok)
	}
	if err := ticket.Return(); err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool { return closed > 0 })
	if closed != 1 || !c.Retired() {
		t.Fatalf("close count=%d retired=%t", closed, c.Retired())
	}
}

func TestNativePreparedOpeningWaitsForPeerCapacity(t *testing.T) {
	p := oneOutputRecord(t)
	var c *zh2.Conn
	var waiting zh2.Ticket
	var receipt zh2.Result
	var receipts int
	var firstResponse bool
	rt, b := nativeWith(t, h2urex.Options{Residents: 1, Quantum: 4, Policy: p, Check: p.Check, Core: zh2.Options{
		OnReady: func(core *zh2.Conn) { c = core },
		OnComplete: func(ticket zh2.Ticket) {
			if ticket == waiting {
				receipt, _ = ticket.Observe()
				receipts++
			}
			if err := ticket.Return(); err != nil {
				t.Error(err)
			}
		},
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, end bool) {
			if s.ID() == 1 && end {
				firstResponse = true
			}
		},
	}}, nil)
	peer := clientPeer(t, rt, 2)
	fields := []zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/first"}}
	first, _, err := c.Request(fields, true)
	if err != nil {
		t.Fatal(err)
	}
	if f := peerOutput(t, rt, peer); f.Type != zh2.FrameHeaders || f.StreamID != first.ID() {
		t.Fatalf("first opening: %+v", f)
	}
	release := holdOutputRecord(t, rt, b, p, c)
	pressure := p.Stats().Pressure
	fields[3].Value = "/parked"
	second, ticket, err := c.Request(fields, true)
	if err != nil {
		t.Fatal(err)
	}
	waiting = ticket
	poll(t, rt, func() bool { return p.Stats().Pressure > pressure })
	peerLimit(t, peer, 0)
	// The response on stream 1 proves the preceding SETTINGS was processed.
	encoder := zh2.NewHpackEncoder(4096)
	reply := []zh2.Header{{Name: ":status", Value: "204"}}
	peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, first.ID(), encoder.Encode(nil, reply))
	marker := []byte("settings")
	peerInput(t, peer, zh2.FramePing, 0, 0, marker)
	poll(t, rt, func() bool { return firstResponse })
	release()
	if f := peerOutput(t, rt, peer); f.Type != zh2.FrameSettings || !f.HasFlag(zh2.FlagACK) {
		t.Fatalf("first output under zero stream limit: type=%d stream=%d", f.Type, f.StreamID)
	}
	if f := peerOutput(t, rt, peer); f.Type != zh2.FramePing || !f.HasFlag(zh2.FlagACK) || !bytes.Equal(f.Payload, marker) {
		t.Fatalf("service marker: %+v", f)
	}
	if r, ok := waiting.Observe(); !ok || r.Done || r.WireWritten != 0 {
		t.Fatalf("parked ticket: %+v, valid=%t", r, ok)
	}
	peerLimit(t, peer, 1)
	if f := peerOutput(t, rt, peer); f.Type != zh2.FrameSettings || !f.HasFlag(zh2.FlagACK) {
		t.Fatalf("restored-limit ACK: %+v", f)
	}
	f := peerOutput(t, rt, peer)
	if f.Type != zh2.FrameHeaders || f.StreamID != second.ID() || !f.HasFlag(zh2.FlagEndStream) {
		t.Fatalf("resumed opening: %+v", f)
	}
	poll(t, rt, func() bool { return receipts > 0 })
	if receipts != 1 || receipt.Err != nil || receipt.WireWritten != 9+len(f.Payload) {
		t.Fatalf("resumed ticket: %+v, deliveries=%d", receipt, receipts)
	}
}

// The two reset codes and the peer limit stay the same. Only the peer end
// on the locally canceled stream should let another request open.
func TestNativePeerEndBeforeResetAdmission(t *testing.T) {
	p := oneOutputRecord(t)
	var c *zh2.Conn
	var markers int
	var resets []uint32
	rt, b := nativeWith(t, h2urex.Options{Residents: 1, Policy: p, Check: p.Check, Core: zh2.Options{
		OnReady: func(v *zh2.Conn) { c = v },
		OnComplete: func(ticket zh2.Ticket) {
			if err := ticket.Return(); err != nil {
				t.Error(err)
			}
		},
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, end bool) {
			if s.ID() != 5 || end {
				t.Errorf("unexpected delivery on %d, end=%t", s.ID(), end)
			}
			markers++
		},
		OnReset: func(s zh2.StreamRef, code uint32) {
			if code != zh2.ErrCodeFrameSizeError {
				t.Errorf("stream %d reset code %d", s.ID(), code)
			}
			resets = append(resets, s.ID())
		},
	}}, nil)
	peer := clientPeer(t, rt, 3)
	fields := []zh2.Header{
		{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"},
	}
	request := func(id uint32) zh2.StreamRef {
		t.Helper()
		s, _, err := c.Request(fields, true)
		if err != nil || s.ID() != id {
			t.Fatalf("request %d got %d, %v", id, s.ID(), err)
		}
		return s
	}
	opening := func(id uint32) {
		t.Helper()
		if f := peerOutput(t, rt, peer); f.Type != zh2.FrameHeaders || f.StreamID != id || !f.HasFlag(zh2.FlagEndStream) {
			t.Fatalf("expected opening on %d, got %+v", id, f)
		}
	}
	local := request(1)
	request(3)
	request(5)
	opening(1)
	opening(3)
	opening(5)

	release := holdOutputRecord(t, rt, b, p, c)
	pressure := p.Stats().Pressure
	if err := local.Reset(zh2.ErrCodeFrameSizeError); err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool { return p.Stats().Pressure > pressure })
	peerInput(t, peer, zh2.FramePriority, 0, 3, []byte{0})

	// Deliver a response on stream 5 after each end as an input fence.
	encoder := zh2.NewHpackEncoder(4096)
	for i, id := range []uint32{3, 1} {
		peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, id, []byte{0x88})
		status := []string{"103", "200"}[i]
		block := encoder.Encode(nil, []zh2.Header{{Name: ":status", Value: status}})
		peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders, 5, block)
		poll(t, rt, func() bool { return markers > i })
		if id == 1 {
			request(7)
		}
		if _, _, err := c.Request(fields, true); err != iox.ErrWouldBlock {
			t.Fatalf("extra opening after peer end on %d: %v", id, err)
		}
	}
	release()
	f := peerOutput(t, rt, peer)
	if code, err := zh2.ParseRSTStream(f); err != nil || f.Type != zh2.FrameRSTStream || f.StreamID != 3 || code != zh2.ErrCodeFrameSizeError {
		t.Fatalf("expected frame-size error on 3, got %+v", f)
	}
	opening(7)
	if !slices.Equal(resets, []uint32{1, 3}) {
		t.Fatalf("reset callbacks %v", resets)
	}
}

func TestNativeGoAwayDuringGracefulWrite(t *testing.T) {
	p := oneOutputRecord(t)
	var core *zh2.Conn
	var closeCause error
	var closes int
	rt, b := nativeWith(t, h2urex.Options{Residents: 1, Policy: p, Check: p.Check, Core: zh2.Options{
		OnReady: func(c *zh2.Conn) { core = c },
		OnClose: func(_ *zh2.Conn, err error) { closes++; closeCause = err },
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
			t.Fatalf("unexpected opening frame %d", f.Type)
		}
	}
	poll(t, rt, func() bool { return core != nil })
	release := holdOutputRecord(t, rt, b, p, core)
	pressure := p.Stats().Pressure
	if err := core.Drain(time.Time{}); err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool { return p.Stats().Pressure > pressure })
	const code = zh2.ErrCodeInternalError
	peerInput(t, peer, zh2.FrameGoAway, 0, 0, zh2.EncodeGoAway(0, code))
	poll(t, rt, func() bool { return core.Err() != nil })
	release()
	for _, want := range []uint32{zh2.ErrCodeNoError, code} {
		f := peerOutput(t, rt, peer)
		last, reason, _, err := zh2.ParseGoAway(f)
		if err != nil || f.Type != zh2.FrameGoAway || last != 0 || reason != want {
			t.Fatalf("GOAWAY: type=%d last=%d code=%d, want code=%d", f.Type, last, reason, want)
		}
		t.Logf("peer received GOAWAY last=%d code=%d", last, reason)
	}
	poll(t, rt, func() bool { return closes > 0 })
	if closes != 1 || closeCause != zh2.GoAwayError(code) || !core.Retired() {
		t.Fatalf("after error GOAWAY: callbacks=%d cause=%v retired=%t", closes, closeCause, core.Retired())
	}
}

func TestNativePeerErrorBeforeResponseAdmission(t *testing.T) {
	t.Run("HEADERS", func(t *testing.T) { testPeerErrorBeforeResponse(t, false) })
	t.Run("DATA", func(t *testing.T) { testPeerErrorBeforeResponse(t, true) })
}

func testPeerErrorBeforeResponse(t *testing.T, body bool) {
	t.Helper()
	const code = zh2.ErrCodeInternalError
	p := oneOutputRecord(t)
	var stream zh2.StreamRef
	var ticket zh2.Ticket
	var denyResume bool
	rt, b := nativeWith(t, h2urex.Options{Residents: 1, Policy: p, Check: p.Check, Core: zh2.Options{
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
		OnComplete: func(done zh2.Ticket) {
			if done == ticket {
				return
			}
			if r, _ := done.Observe(); r.Err == zh2.GoAwayError(code) {
				denyResume = true
				// Cleanup in the callback must preserve the borrowed frame's cause.
				if err := stream.Reset(zh2.ErrCodeCancel); err != nil {
					t.Error(err)
				}
			}
			if err := done.Return(); err != nil {
				t.Error(err)
			}
		},
		Check: func(e zh2.Event) error {
			if denyResume && e.Frontier == zh2.ResumeFrontier {
				return zh2.ErrClosed
			}
			return nil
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
	headers := []zh2.Header{{Name: ":status", Value: "200"}}
	if body {
		if _, err := stream.SendHeaders(headers, false); err != nil {
			t.Fatal(err)
		}
		if f := peerOutput(t, rt, peer); f.Type != zh2.FrameHeaders || f.StreamID != 1 {
			t.Fatalf("response HEADERS: %+v", f)
		}
	}
	release := holdOutputRecord(t, rt, b, p, core)
	pressure := p.Stats().Pressure
	if body {
		ticket, err = stream.SendData([]byte("body"), false)
	} else {
		ticket, err = stream.SendHeaders(headers, false)
	}
	if err != nil {
		t.Fatal(err)
	}
	// Failing the queued end of the response closes the application guard
	// before the driver revisits the prepared frame.
	if _, err := stream.SendData(nil, true); err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool { return p.Stats().Pressure > pressure })
	peerInput(t, peer, zh2.FrameGoAway, 0, 0, zh2.EncodeGoAway(0, code))
	poll(t, rt, func() bool { return denyResume })
	release()

	poll(t, rt, func() bool { r, ok := ticket.Observe(); return ok && r.Done })
	if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != zh2.GoAwayError(code) || r.WireWritten != 0 {
		t.Errorf("response=%+v valid=%t", r, ok)
	}
	if err := ticket.Return(); err != nil {
		t.Fatal(err)
	}
	f := peerOutput(t, rt, peer)
	if last, reason, _, err := zh2.ParseGoAway(f); f.Type != zh2.FrameGoAway || err != nil || last != 1 || reason != code {
		t.Errorf("first frame after peer error: type=%d last=%d code=%d err=%v", f.Type, last, reason, err)
	}
}

func TestNativeEOFWithPendingFinalResponse(t *testing.T) {
	p := oneOutputRecord(t)
	var s zh2.StreamRef
	var cause error
	var closed int
	rt, b := nativeWith(t, h2urex.Options{Residents: 1, Quantum: 4, Policy: p, Check: p.Check, Core: zh2.Options{
		OnHeaders: func(stream zh2.StreamRef, _ []zh2.Header, end bool) {
			if end {
				s = stream
			}
		},
		OnClose: func(_ *zh2.Conn, err error) { closed++; cause = err },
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
	e := zh2.NewHpackEncoder(4096)
	fields := []zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
	peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, 1, e.Encode(nil, fields))
	poll(t, rt, func() bool { return s.Valid() })
	response, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false)
	if err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool { r, ok := response.Observe(); return ok && r.Done })
	if err := response.Return(); err != nil {
		t.Fatal(err)
	}
	release := holdOutputRecord(t, rt, b, p, s.Connection())
	pressure := p.Stats().Pressure
	body, err := s.SendData([]byte("hello"), true)
	if err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool { return p.Stats().Pressure > pressure })
	if err := peer.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool { return closed > 0 })
	r, ok := body.Observe()
	if err := body.Return(); err != nil {
		t.Fatal(err)
	}
	release()
	if !ok || !r.Done || r.Written != 0 || r.WireWritten != 0 || r.Err != zh2.ErrClosed || closed != 1 || cause != zh2.ErrClosed {
		t.Fatalf("close=%v (%d), final command=%+v, valid=%t", cause, closed, r, ok)
	}
}

func TestNativePeerResetBeforeResponseAdmission(t *testing.T) {
	testNativeResetBeforeResponseAdmission(t, false)
}

func TestNativeLocalResetBeforeResponseAdmission(t *testing.T) {
	testNativeResetBeforeResponseAdmission(t, true)
}

func testNativeResetBeforeResponseAdmission(t *testing.T, local bool) {
	t.Helper()
	p := oneOutputRecord(t)
	var stream zh2.StreamRef
	var resets, completions int
	rt, b := nativeWith(t, h2urex.Options{Residents: 1, Policy: p, Check: p.Check, Core: zh2.Options{
		OnHeaders:  func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
		OnReset:    func(zh2.StreamRef, uint32) { resets++ },
		OnComplete: func(zh2.Ticket) { completions++ },
	}}, nil)
	peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if err := peer.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Write(zh2.ClientPreface); err != nil {
		t.Fatal(err)
	}
	peerInput(t, peer, zh2.FrameSettings, 0, 0, nil)
	for _, ack := range []bool{false, true} {
		if f := peerOutput(t, rt, peer); f.Type != zh2.FrameSettings || f.HasFlag(zh2.FlagACK) != ack {
			t.Fatalf("handshake: %+v", f)
		}
	}
	peerInput(t, peer, zh2.FrameSettings, zh2.FlagACK, 0, nil)
	fields := []zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
	peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, 1, zh2.NewHpackEncoder(4096).Encode(nil, fields))
	poll(t, rt, func() bool { return stream.Valid() })
	release := holdOutputRecord(t, rt, b, p, stream.Connection())
	pressure := p.Stats().Pressure
	ticket, err := stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, true)
	if err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool { return p.Stats().Pressure > pressure })
	marker := []byte("rst-seen")
	if local {
		if err := stream.Reset(zh2.ErrCodeCancel); err != nil {
			t.Fatal(err)
		}
	} else {
		peerInput(t, peer, zh2.FrameRSTStream, 0, 1, zh2.EncodeRSTStream(zh2.ErrCodeCancel))
		peerInput(t, peer, zh2.FramePing, 0, 0, marker)
	}
	poll(t, rt, func() bool { return resets == 1 })
	release()
	f := peerOutput(t, rt, peer)
	if local {
		if code, err := zh2.ParseRSTStream(f); f.Type != zh2.FrameRSTStream || f.StreamID != 1 || err != nil || code != zh2.ErrCodeCancel {
			t.Errorf("first wire frame after local reset: %+v", f)
		}
	} else if f.Type != zh2.FramePing || !f.HasFlag(zh2.FlagACK) || !bytes.Equal(f.Payload, marker) {
		t.Errorf("first wire frame after reset: %+v", f)
	}
	poll(t, rt, func() bool { return completions == 1 })
	if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != zh2.ErrStreamReset || r.WireWritten != 0 {
		t.Errorf("receipt=%+v valid=%t", r, ok)
	}
	if err := ticket.Return(); err != nil {
		t.Fatal(err)
	}
}
