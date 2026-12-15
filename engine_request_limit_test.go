// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"bytes"
	"slices"
	"strings"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

func TestExtendedConnectAdvertisement(t *testing.T) {
	for _, role := range []zh2.Role{zh2.ClientRole, zh2.ServerRole} {
		for _, enabled := range []bool{false, true} {
			c := core(t, role, zh2.Options{EnableConnect: enabled})
			frames := outputs(t, c)
			if len(frames) != 1 || frames[0].Type != zh2.FrameSettings {
				t.Fatalf("role=%d enabled=%t: initial frames %v", role, enabled, frames)
			}
			settings, err := zh2.ParseSettings(frames[0].Payload)
			if err != nil {
				t.Fatal(err)
			}
			var offers []uint32
			for _, s := range settings {
				if s.ID == zh2.SettingsEnableConnectProtocol {
					offers = append(offers, s.Value)
				}
			}
			if role == zh2.ServerRole && enabled {
				if !slices.Equal(offers, []uint32{1}) {
					t.Fatalf("enabled server advertised %v", offers)
				}
			} else if len(offers) != 0 {
				t.Fatalf("role=%d enabled=%t advertised %v", role, enabled, offers)
			}
		}
	}
}

func TestWithdrawnResetSlot(t *testing.T) {
	for _, slots := range []int{1, 2} {
		wakes := 0
		c := core(t, zh2.ClientRole, zh2.Options{
			Streams: slots, Commands: 1, OnComplete: returning(t),
			Wake: func() { wakes++ },
		})
		peerLimit(t, c, 1)
		s, _, err := c.Request(requestFields, true)
		if err != nil {
			t.Fatal(err)
		}
		outputs(t, c)
		if err := s.Reset(zh2.ErrCodeCancel); err != nil {
			t.Fatal(err)
		}
		out, err := c.NextOutput()
		if err != nil {
			t.Fatal(err)
		}
		frame := bytes.Clone(out.Bytes())
		if err := input(t, c, wire(zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, s.ID(), []byte{0x88})); err != nil {
			t.Fatal(err)
		}
		// Peer capacity has returned. The output borrow still owns the old slot.
		next, _, err := c.Request(requestFields, true)
		if slots == 1 && err != iox.ErrWouldBlock || slots == 2 && err != nil {
			t.Fatalf("admission with %d slots: %v", slots, err)
		}
		if ready, err := out.Ready(); ready || err != zh2.ErrStreamReset || !bytes.Equal(out.Bytes(), frame) {
			t.Fatal("reset borrow changed")
		}
		wakes = 0
		if err := out.Discard(); err != nil || wakes == 0 || s.Valid() {
			t.Fatalf("discard: %v, wakes %d, old stream valid %t", err, wakes, s.Valid())
		}
		if slots == 1 {
			next, _, err = c.Request(requestFields, true)
		}
		if err != nil || next.ID() != 3 || !next.Valid() {
			t.Fatalf("sibling after discard: %d, %v", next.ID(), err)
		}
		if frames := outputs(t, c); len(frames) != 1 || frames[0].Type != zh2.FrameHeaders || frames[0].StreamID != 3 {
			t.Fatalf("unexpected wire output %v", frames)
		}
	}
}

func TestPreparedOpeningLosesPeerCapacity(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{})
	peerLimit(t, c, 1)
	outputs(t, c)
	_, ticket, err := c.Request(requestFields, true)
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	first, _, err := zh2.ParseFrame(out.Bytes())
	if err != nil || first.Type != zh2.FrameHeaders || first.StreamID != 1 {
		t.Fatalf("expected opening HEADERS, got %v, %v", first, err)
	}
	peerLimit(t, c, 0)
	ready, err := out.Ready()
	if err != nil {
		t.Fatal(err)
	}
	if ready {
		if err := out.Accept(); err != nil {
			t.Fatal(err)
		}
		t.Fatalf("first HEADERS accepted after the peer limit fell to zero")
	}
	if err := out.Discard(); err != nil {
		t.Fatal(err)
	}
	for _, f := range outputs(t, c) {
		if f.Type != zh2.FrameSettings || !f.HasFlag(zh2.FlagACK) {
			t.Fatalf("output while limit is zero: %v", f)
		}
	}
	peerLimit(t, c, 1)
	ids := requestFrames(outputs(t, c))
	if len(ids) != 1 || ids[0] != 1 {
		t.Fatalf("openings after resumption: %v", ids)
	}
	if result, ok := ticket.Observe(); !ok || !result.Done || result.Err != nil {
		t.Fatalf("resumed ticket: %+v, %t", result, ok)
	}
}

func TestPreparedOpeningInLastCommandSlot(t *testing.T) {
	const slots = 65535
	c := core(t, zh2.ClientRole, zh2.Options{
		Streams: 2, Commands: slots, CommandBytes: 1, Loans: 1,
		HeaderFields: 4, HeaderBytes: 192, HeaderBlockBytes: 256,
	})
	peerLimit(t, c, 1)
	outputs(t, c)
	// Keep every ticket except the last one after withdrawing an
	// unopened request and its queued DATA.
	first, _, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	for range slots - 2 {
		if _, err := first.SendData(nil, false); err != nil {
			t.Fatal(err)
		}
	}
	if err := first.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	next, ticket, err := c.Request(requestFields, true)
	if err != nil {
		t.Fatal(err)
	}
	out := borrowScheduledFrame(t, c, zh2.FrameHeaders, next.ID(), 0)
	peerLimit(t, c, 0)
	if ready, err := out.Ready(); ready || err != nil {
		t.Fatalf("withdrawn opening: ready=%t err=%v", ready, err)
	}
	if err := out.Discard(); err != nil {
		t.Fatal(err)
	}
	admitScheduledFrame(t, c, zh2.FrameSettings, 0, 0)
	peerLimit(t, c, 1)
	admitScheduledFrame(t, c, zh2.FrameSettings, 0, 0)
	admitScheduledFrame(t, c, zh2.FrameHeaders, next.ID(), 0)
	if result, ok := ticket.Observe(); !ok || !result.Done || result.Err != nil {
		t.Fatalf("resumed ticket: %+v, %t", result, ok)
	}
}

func TestRequestTETokenCase(t *testing.T) {
	for _, value := range []string{"trailers", "Trailers", "TRAILERS"} {
		fields := append(append([]zh2.Header(nil), requestFields...), zh2.Header{Name: "te", Value: value})
		t.Run("client/"+value, func(t *testing.T) {
			client := core(t, zh2.ClientRole, zh2.Options{})
			if _, _, err := client.Request(fields, true); err != nil {
				t.Fatalf("valid request rejected: %v", err)
			}
		})
		t.Run("server/"+value, func(t *testing.T) {
			calls := 0
			server := rawServer(t, zh2.Options{OnHeaders: func(_ zh2.StreamRef, _ []zh2.Header, _ bool) { calls++ }})
			if err := input(t, server, fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, fields)); err != nil {
				t.Fatal(err)
			}
			frames := outputs(t, server)
			if calls != 1 {
				t.Fatalf("request reached %d handlers, emitted %v", calls, frames)
			}
		})
	}
}

func TestGeneralConnectAndWebSocketHelper(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{})
	settings := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsEnableConnectProtocol, Value: 1}})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, settings)); err != nil {
		t.Fatal(err)
	}
	fields := []zh2.Header{
		{Name: ":method", Value: "CONNECT"}, {Name: ":protocol", Value: "connect-udp"},
		{Name: ":scheme", Value: "https"}, {Name: ":authority", Value: "proxy.example"},
		{Name: ":path", Value: "/.well-known/masque/udp/example.org/443/"},
		{Name: "capsule-protocol", Value: "?1"},
	}
	if _, _, err := c.Request(fields, false); err != nil {
		t.Fatal(err)
	}
	if _, err := zh2.ValidateConnectRequest(fields, true); err != zh2.ErrConnectInvalidField {
		t.Fatalf("expected WebSocket-only helper to reject another protocol, got %v", err)
	}
	fields[2].Value = "coap"
	if _, _, err := c.Request(fields, false); err != nil {
		t.Fatalf("general negotiated target: %v", err)
	}
}

func TestPeerHeaderListLimitAtAdmission(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t)})
	s, _, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	apply := func(id uint16, value uint32) {
		t.Helper()
		settings := zh2.EncodeSettings([]zh2.Setting{{ID: id, Value: value}})
		if err := input(t, c, wire(zh2.FrameSettings, 0, 0, settings)); err != nil {
			t.Fatal(err)
		}
	}
	apply(zh2.SettingsMaxHeaderListSize, 0)
	apply(zh2.SettingsHeaderTableSize, 4096)
	if s, ticket, err := c.Request(requestFields, true); err != zh2.ErrCapacity || s.ID() != 0 || ticket != (zh2.Ticket{}) {
		t.Fatalf("request at zero limit: stream=%d, err=%v", s.ID(), err)
	}
	if _, err := s.SendHeaders([]zh2.Header{{Name: "x-end"}}, true); err != zh2.ErrCapacity {
		t.Fatalf("nonempty trailers at zero limit: %v", err)
	}
	if _, err := s.SendHeaders(nil, true); err != nil {
		t.Fatalf("empty trailers at zero limit: %v", err)
	}
	outputs(t, c)
	var size uint32
	for _, h := range requestFields {
		size += uint32(32 + len(h.Name) + len(h.Value))
	}
	apply(zh2.SettingsMaxHeaderListSize, size-1)
	if _, _, err := c.Request(requestFields, true); err != zh2.ErrCapacity {
		t.Fatalf("one byte over the limit: %v", err)
	}
	apply(zh2.SettingsMaxHeaderListSize, size)
	if s, _, err := c.Request(requestFields, true); err != nil || s.ID() != 3 {
		t.Fatalf("exact limit after refusals: stream=%d, err=%v", s.ID(), err)
	}
	apply(zh2.SettingsMaxHeaderListSize, 0)
	c.Abort(nil)
	if err := c.Reuse(zh2.ClientRole); err != nil {
		t.Fatal(err)
	}
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	if s, _, err := c.Request(requestFields, true); err != nil || s.ID() != 1 {
		t.Fatalf("fresh peer default: stream=%d, err=%v", s.ID(), err)
	}
}

func TestParkedOpeningYieldsToEstablishedStream(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{})
	peerLimit(t, c, 2)
	outputs(t, c)
	sibling, first, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	var seen []zh2.Header
	decoder := zh2.NewHpackDecoder(4096, func(h zh2.Header) { seen = append(seen, h) })
	decode := func(f zh2.Frame) {
		t.Helper()
		seen = seen[:0]
		if !f.HasFlag(zh2.FlagEndHeaders) {
			t.Fatal("unexpected fragmented field block")
		}
		if err := decoder.Decode(f.Payload); err != nil {
			t.Fatal(err)
		}
	}
	initial := outputs(t, c)
	if len(initial) != 1 || initial[0].Type != zh2.FrameHeaders || initial[0].StreamID != sibling.ID() {
		t.Fatalf("first request frames = %+v", initial)
	}
	decode(initial[0])
	if err := first.Return(); err != nil {
		t.Fatal(err)
	}

	field := zh2.Header{Name: "x-origin", Value: "second-request"}
	fields := append(slices.Clone(requestFields), field)
	waiting, ticket, err := c.Request(fields, true)
	if err != nil {
		t.Fatal(err)
	}
	held, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	borrowed := bytes.Clone(held.Bytes())
	peerLimit(t, c, 1)
	size := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsHeaderTableSize, Value: 128}})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, size)); err != nil {
		t.Fatal(err)
	}
	if ready, err := held.Ready(); ready || err != nil || !bytes.Equal(borrowed, held.Bytes()) {
		t.Fatalf("draft after peer settings: ready=%v err=%v", ready, err)
	}
	if err := held.Accept(); err != iox.ErrWouldBlock {
		t.Fatalf("parked admission = %v", err)
	}
	if err := held.Discard(); err != nil {
		t.Fatal(err)
	}
	if _, err := sibling.SendHeaders([]zh2.Header{field}, true); err != nil {
		t.Fatal(err)
	}
	before := outputs(t, c)
	if len(before) != 3 || before[0].Type != zh2.FrameSettings || !before[0].HasFlag(zh2.FlagACK) ||
		before[1].Type != zh2.FrameSettings || !before[1].HasFlag(zh2.FlagACK) ||
		before[2].Type != zh2.FrameHeaders || before[2].StreamID != sibling.ID() {
		t.Fatalf("while stream limit is occupied: %+v", before)
	}
	decode(before[2])
	if !slices.Equal(seen, []zh2.Header{field}) {
		t.Fatalf("sibling trailers = %+v", seen)
	}
	if r, live := ticket.Observe(); !live || r.Done || r.WireWritten != 0 {
		t.Fatalf("parked ticket = %+v, live=%t", r, live)
	}
	response := []zh2.Header{{Name: ":status", Value: "204"}}
	if err := input(t, c, fieldsWire(sibling.ID(), zh2.FlagEndHeaders|zh2.FlagEndStream, response)); err != nil {
		t.Fatal(err)
	}
	after := outputs(t, c)
	if len(after) != 1 || after[0].Type != zh2.FrameHeaders || after[0].StreamID != waiting.ID() {
		t.Fatalf("after sibling closed: %+v", after)
	}
	decode(after[0])
	if !slices.Equal(seen, fields) {
		t.Fatalf("reopened fields = %+v, want %+v", seen, fields)
	}
	if r, live := ticket.Observe(); !live || !r.Done || r.Err != nil || r.WireWritten != 9+len(after[0].Payload) {
		t.Fatalf("resumed ticket = %+v, live=%t", r, live)
	}
	if err := ticket.Return(); err != nil {
		t.Fatal(err)
	}
}

func TestParkedOpeningRetiresOnce(t *testing.T) {
	for _, disposition := range []string{"goaway-held", "goaway-discarded", "reset-held", "reset-discarded", "reset-before-reduction"} {
		t.Run(disposition, func(t *testing.T) {
			resets := 0
			c := core(t, zh2.ClientRole, zh2.Options{OnReset: func(zh2.StreamRef, uint32) { resets++ }})
			peerLimit(t, c, 1)
			outputs(t, c)
			s, ticket, err := c.Request(requestFields, true)
			if err != nil {
				t.Fatal(err)
			}
			held, err := c.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			if disposition == "reset-before-reduction" {
				if err := s.Reset(zh2.ErrCodeCancel); err != nil {
					t.Fatal(err)
				}
			}
			peerLimit(t, c, 0)
			discarded := strings.HasSuffix(disposition, "discarded")
			if discarded {
				if err := held.Discard(); err != nil {
					t.Fatal(err)
				}
			}
			switch disposition {
			case "goaway-held", "goaway-discarded":
				peerGoAway(t, c, 0x7fffffff)
			case "reset-held", "reset-discarded":
				if err := s.Reset(zh2.ErrCodeCancel); err != nil {
					t.Fatal(err)
				}
			}
			if !discarded {
				if ok, err := held.Ready(); ok || err != zh2.ErrStreamReset {
					t.Fatalf("ready=%v err=%v", ok, err)
				}
				if err := held.Accept(); err != zh2.ErrStreamReset {
					t.Fatalf("accept=%v", err)
				}
				if err := held.Discard(); err != nil {
					t.Fatal(err)
				}
			}
			for _, f := range outputs(t, c) {
				if f.Type != zh2.FrameSettings && f.Type != zh2.FrameGoAway {
					t.Fatalf("unexpected wire output %+v", f)
				}
			}
			if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != zh2.ErrStreamReset || r.WireWritten != 0 || resets != 1 {
				t.Fatalf("ticket=%+v valid=%t resets=%d", r, ok, resets)
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestParkedOpeningProvisionedAllocations(t *testing.T) {
	c, err := zh2.NewConn(zh2.ClientRole, zh2.Options{OnComplete: func(t zh2.Ticket) { _ = t.Return() }})
	if err != nil {
		t.Fatal(err)
	}
	setLimit := func(n uint32) []byte {
		return wire(zh2.FrameSettings, 0, 0, zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsMaxConcurrentStreams, Value: n}}))
	}
	one, zero := setLimit(1), setLimit(0)
	advance := func() error {
		o, err := c.NextOutput()
		if err != nil {
			return err
		}
		return o.Advance(len(o.Bytes()), nil)
	}
	checkProvisionedAllocations(t, func() error {
		if err := c.Start(); err != nil {
			return err
		}
		if _, err := c.Input(one, 1); iox.IsFailure(err) {
			return err
		}
		for range 3 {
			if err := advance(); err != nil {
				return err
			}
		}
		if _, _, err := c.Request(requestFields, true); err != nil {
			return err
		}
		held, err := c.NextOutput()
		if err != nil {
			return err
		}
		if _, err := c.Input(zero, 1); iox.IsFailure(err) {
			return err
		}
		if err := held.Discard(); err != nil {
			return err
		}
		if _, err := c.Input(one, 1); iox.IsFailure(err) {
			return err
		}
		// Send each SETTINGS acknowledgment and the restored request.
		for range 3 {
			if err := advance(); err != nil {
				return err
			}
		}
		c.Abort(nil)
		return c.Reuse(zh2.ClientRole)
	})
}
