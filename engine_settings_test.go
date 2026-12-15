// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"bytes"
	"slices"
	"testing"

	"code.hybscloud.com/zh2"
)

// initialPeer sends the peer preface while our own SETTINGS are still queued.
func initialPeer(t *testing.T, role zh2.Role, opts zh2.Options) *zh2.Conn {
	t.Helper()
	c := core(t, role, opts)
	p := wire(zh2.FrameSettings, 0, 0, nil)
	if role == zh2.ServerRole {
		p = append(bytes.Clone(zh2.ClientPreface), p...)
	} else {
		pre, err := c.NextOutput()
		if err != nil || !bytes.Equal(pre.Bytes(), zh2.ClientPreface) {
			t.Fatalf("client preface: %v", err)
		}
		if err := pre.Advance(len(pre.Bytes()), nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := input(t, c, p); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestFrameSizeAcrossSettingsAdmission(t *testing.T) {
	const limit = zh2.DefaultMaxFrameSize + 1
	large := wire(0xee, 0, 0, make([]byte, limit))
	for _, role := range []zh2.Role{zh2.ClientRole, zh2.ServerRole} {
		for _, tc := range []struct {
			name            string
			parsed, pending int
			admit, reject   bool
		}{
			{"queued", 0, 0, false, true},
			{"partial header", 1, 0, true, true},
			{"buffered header", 0, 1, true, true},
			{"after admission", 0, 0, true, false},
		} {
			c := initialPeer(t, role, zh2.Options{MaxFrameSize: limit})
			if err := input(t, c, large[:tc.parsed]); err != nil {
				t.Fatal(err)
			}
			out, err := c.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			if tc.admit {
				if err := acceptOpening(out, tc.pending); err != nil {
					t.Fatal(err)
				}
			}
			n, err := c.Input(large[tc.parsed:], 1)
			if tc.reject {
				if n != 9-tc.parsed || err != zh2.ErrFrameTooLarge {
					t.Fatalf("%s role=%v: n=%d err=%v", tc.name, role, n, err)
				}
			} else if n != len(large) || err != nil {
				t.Fatalf("later frame role=%v: n=%d err=%v", role, n, err)
			}
			if err := out.Advance(len(out.Bytes()), nil); err != nil {
				t.Fatal(err)
			}
			if tc.reject {
				frames := outputs(t, c)
				if len(frames) == 0 || frames[len(frames)-1].Type != zh2.FrameGoAway {
					t.Fatal("missing GOAWAY")
				}
				if _, code, _, err := zh2.ParseGoAway(frames[len(frames)-1]); err != nil || code != zh2.ErrCodeFrameSizeError {
					t.Fatalf("GOAWAY: code=%d err=%v", code, err)
				}
			}
		}
	}
}

func TestSettingsWindowAfterRetirement(t *testing.T) {
	// Reuse slot zero. A whole word of vacancies separates it from slot 128.
	c, last := clientAfterBurst(t, 129, 1, 2)
	first, _, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	window := func(n uint32) {
		t.Helper()
		p := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: n}})
		if err := input(t, c, wire(zh2.FrameSettings, 0, 0, p)); err != nil {
			t.Fatal(err)
		}
	}
	window(0)
	outputs(t, c)
	for _, s := range []zh2.StreamRef{last, first} {
		if _, err := s.SendData([]byte("x"), false); err != nil {
			t.Fatal(err)
		}
	}
	if fs := outputs(t, c); len(fs) != 0 {
		t.Fatalf("DATA at zero credit: %+v", fs)
	}
	window(1)
	fs := outputs(t, c)
	if len(fs) != 3 || fs[0].Type != zh2.FrameSettings || !fs[0].HasFlag(zh2.FlagACK) ||
		fs[1].Type != zh2.FrameData || fs[1].StreamID != last.ID() ||
		fs[2].Type != zh2.FrameData || fs[2].StreamID != first.ID() {
		t.Fatalf("expected ACK then DATA in command order, got %+v", fs)
	}

	// A zero increment closes just the recycled stream. The next update
	// must still reach the survivor beyond both vacant words.
	if err := input(t, c, wire(zh2.FrameWindowUpdate, 0, first.ID(), []byte{0, 0, 0, 0})); err != nil {
		t.Fatal(err)
	}
	fs = outputs(t, c)
	if len(fs) != 1 || fs[0].Type != zh2.FrameRSTStream || fs[0].StreamID != first.ID() ||
		!bytes.Equal(fs[0].Payload, zh2.EncodeRSTStream(zh2.ErrCodeProtocolError)) {
		t.Fatalf("expected a reset on the recycled stream, got %+v", fs)
	}

	// Only the high slot overflows, and only at the intermediate peak.
	if err := input(t, c, wire(zh2.FrameWindowUpdate, 0, last.ID(), zh2.EncodeWindowUpdate(2))); err != nil {
		t.Fatal(err)
	}
	p := zh2.EncodeSettings([]zh2.Setting{
		{ID: zh2.SettingsInitialWindowSize, Value: 1<<31 - 1},
		{ID: zh2.SettingsInitialWindowSize, Value: 1},
	})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, p)); err != zh2.ErrFlowControlOverflow {
		t.Fatalf("peak on surviving stream: %v", err)
	}
}

func TestSettingsWindowFirstError(t *testing.T) {
	const maxWindow = 1<<31 - 1
	peak := zh2.Setting{ID: zh2.SettingsInitialWindowSize, Value: maxWindow}
	zero := zh2.Setting{ID: zh2.SettingsInitialWindowSize}
	badWindow := zh2.Setting{ID: zh2.SettingsInitialWindowSize, Value: maxWindow + 1}
	badFrame := zh2.Setting{ID: zh2.SettingsMaxFrameSize, Value: 1}
	connect := zh2.Setting{ID: zh2.SettingsEnableConnectProtocol, Value: 1}
	disable := zh2.Setting{ID: zh2.SettingsEnableConnectProtocol}
	for _, tc := range []struct {
		name     string
		settings []zh2.Setting
		want     error
		code     uint32
	}{
		{"temporary overflow", []zh2.Setting{zero, peak, zero}, zh2.ErrFlowControlOverflow, zh2.ErrCodeFlowControlError},
		{"overflow first", []zh2.Setting{peak, badFrame}, zh2.ErrFlowControlOverflow, zh2.ErrCodeFlowControlError},
		{"invalid frame size first", []zh2.Setting{badFrame, peak}, zh2.ErrProtocolError, zh2.ErrCodeProtocolError},
		{"invalid window", []zh2.Setting{zero, badWindow}, zh2.ErrFlowControlError, zh2.ErrCodeFlowControlError},
		{"reversal first", []zh2.Setting{connect, zero, disable, peak}, zh2.ErrProtocolError, zh2.ErrCodeProtocolError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := core(t, zh2.ClientRole, zh2.Options{Streams: 2, OnComplete: returning(t)})
			peerLimit(t, c, 2)
			outputs(t, c)
			for range 2 {
				if _, _, err := c.Request(requestFields, false); err != nil {
					t.Fatal(err)
				}
				outputs(t, c)
			}
			// Only the second stream would overflow at the peak.
			if err := input(t, c, wire(zh2.FrameWindowUpdate, 0, 3, []byte{0, 0, 0, 1})); err != nil {
				t.Fatal(err)
			}
			if err := input(t, c, wire(zh2.FrameSettings, 0, 0, zh2.EncodeSettings(tc.settings))); err != tc.want || c.Err() != tc.want {
				t.Fatalf("input=%v connection=%v, want %v", err, c.Err(), tc.want)
			}
			frames := outputs(t, c)
			if len(frames) != 1 || frames[0].Type != zh2.FrameGoAway {
				t.Fatalf("expected only GOAWAY, got %+v", frames)
			}
			if _, code, _, err := zh2.ParseGoAway(frames[0]); err != nil || code != tc.code {
				t.Fatalf("GOAWAY code=%d err=%v", code, err)
			}
		})
	}
}

func TestSettingsWindowAndTable(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{Streams: 2, OnComplete: returning(t)})
	peerLimit(t, c, 2)
	outputs(t, c)
	s, _, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	// This stream would overflow at the peak if it still had a send direction.
	if err := input(t, c, wire(zh2.FrameWindowUpdate, 0, s.ID(), []byte{0, 0, 0, 1})); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SendData(nil, true); err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	settings := []zh2.Setting{
		{ID: zh2.SettingsHeaderTableSize, Value: 128},
		{ID: zh2.SettingsInitialWindowSize, Value: 1<<31 - 1},
		{ID: zh2.SettingsHeaderTableSize, Value: 0},
		{ID: zh2.SettingsInitialWindowSize, Value: 1},
		{ID: zh2.SettingsHeaderTableSize, Value: 8192},
	}
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, zh2.EncodeSettings(settings))); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Request(requestFields, true); err != nil {
		t.Fatal(err)
	}
	frames := outputs(t, c)
	if len(frames) != 2 || frames[0].Type != zh2.FrameSettings || !frames[0].HasFlag(zh2.FlagACK) || frames[1].Type != zh2.FrameHeaders {
		t.Fatalf("expected one ACK followed by HEADERS, got %+v", frames)
	}
	// The zero must evict the previous request. The final size is capped at 4096.
	var got []zh2.Header
	d := zh2.NewHpackDecoder(4096, func(h zh2.Header) { got = append(got, h) })
	block := frames[1].Payload
	if !bytes.HasPrefix(block, []byte{0x20, 0x3f, 0xe1, 0x1f}) {
		t.Fatalf("table size updates: %x", block)
	}
	if err := d.Decode(block); err != nil || !slices.Equal(got, requestFields) {
		t.Fatalf("fields=%v err=%v", got, err)
	}
}

func TestExtendedConnectAcrossSettingsAdmission(t *testing.T) {
	fields := []zh2.Header{
		{Name: ":method", Value: "CONNECT"}, {Name: ":protocol", Value: "test"},
		{Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "example.test"},
		{Name: ":path", Value: "/"},
	}
	first := wire(zh2.FrameHeaders, 0, 1, nil)
	for _, arrived := range []int{0, 1, len(first)} {
		for parsed := 0; parsed <= arrived; parsed++ {
			var delivered []uint32
			c := initialPeer(t, zh2.ServerRole, zh2.Options{
				EnableConnect: true,
				OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
					delivered = append(delivered, s.ID())
				},
			})
			if err := input(t, c, first[:parsed]); err != nil {
				t.Fatal(err)
			}
			out, err := c.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			if err := acceptOpening(out, arrived-parsed); err != nil {
				t.Fatal(err)
			}
			// All fields arrive later, but the request started at HEADERS.
			enc := zh2.NewHpackEncoder(4096)
			if err := input(t, c, first[parsed:]); err != nil {
				t.Fatal(err)
			}
			if err := input(t, c, wire(zh2.FrameContinuation, zh2.FlagEndHeaders, 1, enc.Encode(nil, fields))); err != nil {
				t.Fatal(err)
			}
			// The next stream indexes fields from the first, even after a reset.
			if err := input(t, c, wire(zh2.FrameHeaders, zh2.FlagEndHeaders, 3, enc.Encode(nil, fields))); err != nil {
				t.Fatal(err)
			}
			if err := out.Advance(len(out.Bytes()), nil); err != nil {
				t.Fatal(err)
			}
			var reset bool
			for _, f := range outputs(t, c) {
				if f.Type == zh2.FrameRSTStream {
					if code, err := zh2.ParseRSTStream(f); err != nil || code != zh2.ErrCodeProtocolError || f.StreamID != 1 || reset {
						t.Fatalf("reset: %+v", f)
					}
					reset = true
				}
			}
			want := []uint32{1, 3}
			if arrived != 0 {
				want = want[1:]
			}
			if reset != (arrived != 0) || !slices.Equal(delivered, want) {
				t.Fatalf("arrived=%d parsed=%d delivered=%v reset=%t", arrived, parsed, delivered, reset)
			}
		}
	}
}
