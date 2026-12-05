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

func expectPanic(t *testing.T, want any, fn func()) {
	t.Helper()
	defer func() {
		got := recover()
		if got == nil {
			t.Fatal("expected panic")
		}
		if got != want {
			t.Fatalf("panic=%v, want %v", got, want)
		}
	}()
	fn()
}

func TestParseFrameData(t *testing.T) {
	payload := []byte("hello h2")
	buf := make([]byte, 9+len(payload))
	zh2.EncodeFrame(buf, zh2.FrameData, zh2.FlagEndStream, 1, payload)

	frame, consumed, err := zh2.ParseFrame(buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if consumed != 9+len(payload) {
		t.Fatalf("consumed=%d, want %d", consumed, 9+len(payload))
	}
	if frame.Type != zh2.FrameData {
		t.Fatalf("type=%d, want DATA", frame.Type)
	}
	if !frame.HasFlag(zh2.FlagEndStream) {
		t.Fatal("expected END_STREAM flag")
	}
	if frame.StreamID != 1 {
		t.Fatalf("streamID=%d, want 1", frame.StreamID)
	}
	if string(frame.Payload) != "hello h2" {
		t.Fatalf("payload=%q", frame.Payload)
	}
}

func TestParseFrameIncomplete(t *testing.T) {
	_, _, err := zh2.ParseFrame([]byte{0, 0, 0, 0})
	if err != iox.ErrWouldBlock {
		t.Fatalf("err=%v, want ErrWouldBlock", err)
	}
}

func TestParseFrameIncompletePayload(t *testing.T) {
	buf := make([]byte, 9+5)
	buf[0], buf[1], buf[2] = 0, 0, 10 // length = 10
	_, _, err := zh2.ParseFrame(buf)
	if err != iox.ErrWouldBlock {
		t.Fatalf("err=%v, want ErrWouldBlock", err)
	}
}

func TestEncodeParseRoundTrip(t *testing.T) {
	payload := []byte("round trip test data")
	sz := zh2.FrameSize(len(payload))
	buf := make([]byte, sz)
	n := zh2.EncodeFrame(buf, zh2.FrameHeaders, zh2.FlagEndHeaders, 3, payload)
	if n != sz {
		t.Fatalf("encoded=%d, want %d", n, sz)
	}

	frame, consumed, err := zh2.ParseFrame(buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if consumed != sz {
		t.Fatalf("consumed=%d, want %d", consumed, sz)
	}
	if frame.Type != zh2.FrameHeaders {
		t.Fatalf("type=%d, want HEADERS", frame.Type)
	}
	if !frame.HasFlag(zh2.FlagEndHeaders) {
		t.Fatal("expected END_HEADERS")
	}
	if frame.StreamID != 3 {
		t.Fatalf("streamID=%d, want 3", frame.StreamID)
	}
	if string(frame.Payload) != "round trip test data" {
		t.Fatalf("payload=%q", frame.Payload)
	}
}

func TestEncodeFrameOverlappingPayload(t *testing.T) {
	const body = "a complete HTTP/2 body"
	const start = 12
	for _, tc := range []struct {
		name   string
		offset int // payload start relative to the destination
	}{
		{"before-header", -4},
		{"at-header", 0},
		{"inside-header", 5},
		{"at-wire-payload", 9},
		{"after-wire-payload-start", 13},
		{"disjoint", 9 + len(body)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var storage [96]byte
			for i := range storage {
				storage[i] = byte(i)
			}
			pos := start + tc.offset
			payload := storage[pos : pos+len(body)]
			copy(payload, body)
			before := storage
			n := zh2.EncodeFrame(storage[start:], zh2.FrameData, zh2.FlagEndStream, 3, payload)
			if n != zh2.FrameSize(len(body)) {
				t.Fatalf("encoded %d bytes, want %d", n, zh2.FrameSize(len(body)))
			}
			frame, used, err := zh2.ParseFrame(storage[start : start+n])
			if err != nil || used != n || frame.Type != zh2.FrameData || frame.Flags != zh2.FlagEndStream || frame.StreamID != 3 {
				t.Fatalf("decoded %+v, consumed %d, err %v", frame, used, err)
			}
			if string(frame.Payload) != body {
				t.Fatalf("decoded payload %q, want %q", frame.Payload, body)
			}
			if !bytes.Equal(storage[:start], before[:start]) || !bytes.Equal(storage[start+n:], before[start+n:]) {
				t.Fatal("encoding changed bytes outside the frame")
			}
		})
	}
}

func TestFrameHasFlag(t *testing.T) {
	f := zh2.Frame{Flags: zh2.FlagEndStream | zh2.FlagPadded}
	if !f.HasFlag(zh2.FlagEndStream) {
		t.Fatal("expected END_STREAM")
	}
	if !f.HasFlag(zh2.FlagPadded) {
		t.Fatal("expected PADDED")
	}
	if f.HasFlag(zh2.FlagEndHeaders) {
		t.Fatal("unexpected END_HEADERS")
	}
}

func TestStreamIDMask(t *testing.T) {
	buf := make([]byte, 9)
	zh2.EncodeFrame(buf, zh2.FramePing, 0, 0xFFFFFFFF, nil)
	frame, _, err := zh2.ParseFrame(buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if frame.StreamID&0x80000000 != 0 {
		t.Fatalf("reserved bit should be masked: streamID=0x%08X", frame.StreamID)
	}
}

func TestParseSettings(t *testing.T) {
	settings := []zh2.Setting{
		{zh2.SettingsMaxFrameSize, 32768},
		{zh2.SettingsInitialWindowSize, 65535},
	}
	payload := zh2.EncodeSettings(settings)
	if len(payload) != 12 {
		t.Fatalf("payload length=%d, want 12", len(payload))
	}

	parsed, err := zh2.ParseSettings(payload)
	if err != nil {
		t.Fatalf("ParseSettings: %v", err)
	}
	if len(parsed) != 2 {
		t.Fatalf("parsed %d settings, want 2", len(parsed))
	}
	if parsed[0].ID != zh2.SettingsMaxFrameSize || parsed[0].Value != 32768 {
		t.Fatalf("setting[0]={%d,%d}", parsed[0].ID, parsed[0].Value)
	}
	if parsed[1].ID != zh2.SettingsInitialWindowSize || parsed[1].Value != 65535 {
		t.Fatalf("setting[1]={%d,%d}", parsed[1].ID, parsed[1].Value)
	}
}

func TestEncodeGoAway(t *testing.T) {
	payload := zh2.EncodeGoAway(5, zh2.ErrCodeProtocolError)
	if len(payload) != 8 {
		t.Fatalf("payload length=%d, want 8", len(payload))
	}
	lastStreamID := binary.BigEndian.Uint32(payload[:4])
	errCode := binary.BigEndian.Uint32(payload[4:])
	if lastStreamID != 5 {
		t.Fatalf("lastStreamID=%d, want 5", lastStreamID)
	}
	if errCode != zh2.ErrCodeProtocolError {
		t.Fatalf("errCode=%d, want %d", errCode, zh2.ErrCodeProtocolError)
	}
}

func TestEncodeWindowUpdate(t *testing.T) {
	payload := zh2.EncodeWindowUpdate(1024)
	if len(payload) != 4 {
		t.Fatalf("payload length=%d, want 4", len(payload))
	}
	inc := binary.BigEndian.Uint32(payload)
	if inc != 1024 {
		t.Fatalf("increment=%d, want 1024", inc)
	}
}

func TestEncodeWindowUpdateRejectsZero(t *testing.T) {
	expectPanic(t, zh2.ErrWindowUpdateZero, func() {
		zh2.EncodeWindowUpdate(0)
	})
}

func TestEncodeWindowUpdateRejectsReservedBit(t *testing.T) {
	expectPanic(t, zh2.ErrFlowControlError, func() {
		zh2.EncodeWindowUpdate(0x80000000)
	})
}

func TestEncodeRSTStream(t *testing.T) {
	payload := zh2.EncodeRSTStream(zh2.ErrCodeCancel)
	if len(payload) != 4 {
		t.Fatalf("payload length=%d, want 4", len(payload))
	}
	code := binary.BigEndian.Uint32(payload)
	if code != zh2.ErrCodeCancel {
		t.Fatalf("code=%d, want %d", code, zh2.ErrCodeCancel)
	}
}

func TestFrameSize(t *testing.T) {
	if zh2.FrameSize(0) != 9 {
		t.Fatalf("FrameSize(0)=%d, want 9", zh2.FrameSize(0))
	}
	if zh2.FrameSize(100) != 109 {
		t.Fatalf("FrameSize(100)=%d, want 109", zh2.FrameSize(100))
	}
}

func TestClientPreface(t *testing.T) {
	expected := "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
	if string(zh2.ClientPreface) != expected {
		t.Fatalf("preface=%q", zh2.ClientPreface)
	}
}

func TestParseMultipleFrames(t *testing.T) {
	p1 := []byte("frame1")
	p2 := []byte("frame2data")
	buf := make([]byte, 9+len(p1)+9+len(p2))
	n1 := zh2.EncodeFrame(buf, zh2.FrameData, 0, 1, p1)
	zh2.EncodeFrame(buf[n1:], zh2.FrameData, zh2.FlagEndStream, 1, p2)

	f1, c1, err := zh2.ParseFrame(buf)
	if err != nil {
		t.Fatalf("frame1: %v", err)
	}
	if string(f1.Payload) != "frame1" {
		t.Fatalf("frame1 payload=%q", f1.Payload)
	}
	checkFrameView(t, f1.Payload, buf[9:n1])
	if extended := append(f1.Payload, '!'); string(extended) != "frame1!" {
		t.Fatalf("extended payload=%q", extended)
	}

	f2, _, err := zh2.ParseFrame(buf[c1:])
	if err != nil {
		t.Fatalf("frame2: %v", err)
	}
	if string(f2.Payload) != "frame2data" {
		t.Fatalf("frame2 payload=%q", f2.Payload)
	}
	if !f2.HasFlag(zh2.FlagEndStream) {
		t.Fatal("frame2: expected END_STREAM")
	}
}

func checkFrameView(t *testing.T, view, source []byte) {
	t.Helper()
	if len(view) != len(source) || cap(view) != len(source) {
		t.Fatalf("view length=%d capacity=%d, want both %d", len(view), cap(view), len(source))
	}
	if (view == nil) != (source == nil) || len(view) > 0 && &view[0] != &source[0] {
		t.Fatal("view does not borrow the original field")
	}
}

func TestFrameFieldViews(t *testing.T) {
	for _, tc := range []struct {
		name       string
		typ, flags uint8
		payload    []byte
		start, end int
	}{
		{"data", zh2.FrameData, 0, []byte{'d'}, 0, 1},
		{"padded-data", zh2.FrameData, zh2.FlagPadded, []byte{1, 'd', 0}, 1, 2},
		{"empty-padded-data", zh2.FrameData, zh2.FlagPadded, []byte{1, 0}, 1, 1},
		{"headers", zh2.FrameHeaders, 0, []byte{0x82}, 0, 1},
		{"padded-priority-headers", zh2.FrameHeaders, zh2.FlagPadded | zh2.FlagPriority, []byte{1, 0, 0, 0, 0, 15, 0x82, 0}, 6, 7},
		{"continuation", zh2.FrameContinuation, 0, []byte{0x84}, 0, 1},
		{"empty-continuation", zh2.FrameContinuation, zh2.FlagEndHeaders, nil, 0, 0},
		{"goaway-debug", zh2.FrameGoAway, 0, []byte{0, 0, 0, 1, 0, 0, 0, 0, 'x'}, 8, 9},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := make([]byte, len(tc.payload), len(tc.payload)+8)
			copy(buf, tc.payload)
			f := zh2.Frame{Type: tc.typ, Flags: tc.flags, Payload: buf}
			var view []byte
			var err error
			switch f.Type {
			case zh2.FrameData:
				var p zh2.DataPayload
				p, err = zh2.ParseDataPayload(f)
				view = p.Data
			case zh2.FrameHeaders:
				var p zh2.HeadersPayload
				p, err = zh2.ParseHeadersPayload(f)
				view = p.Fragment
			case zh2.FrameContinuation:
				view, _, err = zh2.ParseContinuationPayload(f)
			case zh2.FrameGoAway:
				_, _, view, err = zh2.ParseGoAway(f)
			}
			if err != nil {
				t.Fatal(err)
			}
			checkFrameView(t, view, buf[tc.start:tc.end])
		})
	}
}

func TestEncodePing(t *testing.T) {
	data := [8]byte{1, 2, 3, 4, 5, 6, 7, 8}
	payload := zh2.EncodePing(data)
	if len(payload) != 8 {
		t.Fatalf("ping payload length=%d, want 8", len(payload))
	}
	for i := range 8 {
		if payload[i] != data[i] {
			t.Fatalf("payload[%d]=%d, want %d", i, payload[i], data[i])
		}
	}
}

func TestSettingsRoundTrip(t *testing.T) {
	original := []zh2.Setting{
		{zh2.SettingsHeaderTableSize, 4096},
		{zh2.SettingsEnablePush, 0},
		{zh2.SettingsMaxConcurrentStreams, 256},
	}
	encoded := zh2.EncodeSettings(original)
	decoded, err := zh2.ParseSettings(encoded)
	if err != nil {
		t.Fatalf("ParseSettings: %v", err)
	}
	if len(decoded) != len(original) {
		t.Fatalf("decoded %d, want %d", len(decoded), len(original))
	}
	for i := range original {
		if decoded[i].ID != original[i].ID || decoded[i].Value != original[i].Value {
			t.Fatalf("setting[%d]: got {%d,%d}, want {%d,%d}",
				i, decoded[i].ID, decoded[i].Value, original[i].ID, original[i].Value)
		}
	}
}

func TestParseDataPayload(t *testing.T) {
	data := []byte("test data payload")
	buf := make([]byte, zh2.FrameSize(len(data)))
	zh2.EncodeFrame(buf, zh2.FrameData, zh2.FlagEndStream, 1, data)

	frame, _, err := zh2.ParseFrame(buf)
	if err != nil {
		t.Fatal(err)
	}

	dp, err := zh2.ParseDataPayload(frame)
	if err != nil {
		t.Fatal(err)
	}
	if string(dp.Data) != "test data payload" {
		t.Fatalf("data=%q", dp.Data)
	}
	if !dp.EndStream {
		t.Fatal("expected EndStream")
	}
}

func TestParseDataPayloadPadded(t *testing.T) {
	// Build padded DATA frame:
	// [pad_length=3][data="hello"][pad 0x00 x 3]
	data := []byte("hello")
	padLen := byte(3)
	payload := make([]byte, 1+len(data)+int(padLen))
	payload[0] = padLen
	copy(payload[1:], data)

	buf := make([]byte, zh2.FrameSize(len(payload)))
	zh2.EncodeFrame(buf, zh2.FrameData, zh2.FlagPadded, 1, payload)

	frame, _, err := zh2.ParseFrame(buf)
	if err != nil {
		t.Fatal(err)
	}
	dp, err := zh2.ParseDataPayload(frame)
	if err != nil {
		t.Fatal(err)
	}
	if string(dp.Data) != "hello" {
		t.Fatalf("data=%q, want hello", dp.Data)
	}
}

func TestParseDataPayloadPaddingOverflow(t *testing.T) {
	// padLen = 200 but only 5 bytes of data
	payload := []byte{200, 'h', 'e', 'l', 'l', 'o'}
	frame := zh2.Frame{Type: zh2.FrameData, Flags: zh2.FlagPadded, Payload: payload}
	_, err := zh2.ParseDataPayload(frame)
	if err != zh2.ErrInvalidPadding {
		t.Fatalf("err=%v, want ErrInvalidPadding", err)
	}
}

func TestParseWindowUpdate(t *testing.T) {
	payload := zh2.EncodeWindowUpdate(4096)
	frame := zh2.Frame{Type: zh2.FrameWindowUpdate, Payload: payload}
	inc, err := zh2.ParseWindowUpdate(frame)
	if err != nil {
		t.Fatal(err)
	}
	if inc != 4096 {
		t.Fatalf("increment=%d, want 4096", inc)
	}
}

func TestParseWindowUpdateZero(t *testing.T) {
	payload := make([]byte, 4)
	binary.BigEndian.PutUint32(payload, 0)
	frame := zh2.Frame{Type: zh2.FrameWindowUpdate, Payload: payload}
	_, err := zh2.ParseWindowUpdate(frame)
	if err != zh2.ErrWindowUpdateZero {
		t.Fatalf("err=%v, want ErrWindowUpdateZero", err)
	}
}

func TestParseWindowUpdateBadLen(t *testing.T) {
	frame := zh2.Frame{Type: zh2.FrameWindowUpdate, Payload: []byte{1, 2, 3}}
	_, err := zh2.ParseWindowUpdate(frame)
	if err != zh2.ErrInvalidWindowUpdateLen {
		t.Fatalf("err=%v, want ErrInvalidWindowUpdateLen", err)
	}
}

func TestParsePriorityPayload(t *testing.T) {
	payload := make([]byte, 5)
	binary.BigEndian.PutUint32(payload[:4], 0x80000007)
	payload[4] = 31
	frame := zh2.Frame{Type: zh2.FramePriority, Payload: payload}
	pp, err := zh2.ParsePriorityPayload(frame)
	if err != nil {
		t.Fatal(err)
	}
	if !pp.Exclusive {
		t.Fatal("exclusive=false, want true")
	}
	if pp.StreamDependency != 7 {
		t.Fatalf("dependency=%d, want 7", pp.StreamDependency)
	}
	if pp.Weight != 31 {
		t.Fatalf("weight=%d, want 31", pp.Weight)
	}
}

func TestParsePriorityPayloadBadLen(t *testing.T) {
	frame := zh2.Frame{Type: zh2.FramePriority, Payload: []byte{1, 2, 3, 4}}
	_, err := zh2.ParsePriorityPayload(frame)
	if err != zh2.ErrInvalidPriorityLen {
		t.Fatalf("err=%v, want ErrInvalidPriorityLen", err)
	}
}

func TestParseGoAway(t *testing.T) {
	payload := zh2.EncodeGoAway(7, zh2.ErrCodeProtocolError)
	frame := zh2.Frame{Type: zh2.FrameGoAway, Payload: payload}
	last, code, debug, err := zh2.ParseGoAway(frame)
	if err != nil {
		t.Fatal(err)
	}
	if last != 7 {
		t.Fatalf("lastStreamID=%d, want 7", last)
	}
	if code != zh2.ErrCodeProtocolError {
		t.Fatalf("code=%d", code)
	}
	if debug != nil {
		t.Fatalf("debug=%v, want nil", debug)
	}
}

func TestParseGoAwayWithDebug(t *testing.T) {
	base := zh2.EncodeGoAway(1, zh2.ErrCodeInternalError)
	debugData := []byte("oops")
	payload := append(base, debugData...)
	frame := zh2.Frame{Type: zh2.FrameGoAway, Payload: payload}
	last, code, debug, err := zh2.ParseGoAway(frame)
	if err != nil {
		t.Fatal(err)
	}
	if last != 1 || code != zh2.ErrCodeInternalError {
		t.Fatalf("last=%d code=%d", last, code)
	}
	if string(debug) != "oops" {
		t.Fatalf("debug=%q", debug)
	}
}

func TestParseGoAwayShort(t *testing.T) {
	frame := zh2.Frame{Type: zh2.FrameGoAway, Payload: []byte{1, 2, 3}}
	_, _, _, err := zh2.ParseGoAway(frame)
	if err != zh2.ErrInvalidGoAwayLen {
		t.Fatalf("err=%v, want ErrInvalidGoAwayLen", err)
	}
}

func TestParseRSTStream(t *testing.T) {
	payload := zh2.EncodeRSTStream(zh2.ErrCodeCancel)
	frame := zh2.Frame{Type: zh2.FrameRSTStream, Payload: payload}
	code, err := zh2.ParseRSTStream(frame)
	if err != nil {
		t.Fatal(err)
	}
	if code != zh2.ErrCodeCancel {
		t.Fatalf("code=%d, want %d", code, zh2.ErrCodeCancel)
	}
}

func TestParseRSTStreamBadLen(t *testing.T) {
	frame := zh2.Frame{Type: zh2.FrameRSTStream, Payload: []byte{1}}
	_, err := zh2.ParseRSTStream(frame)
	if err != zh2.ErrInvalidRSTStreamLen {
		t.Fatalf("err=%v, want ErrInvalidRSTStreamLen", err)
	}
}

func TestParsePing(t *testing.T) {
	data := [8]byte{10, 20, 30, 40, 50, 60, 70, 80}
	payload := zh2.EncodePing(data)
	frame := zh2.Frame{Type: zh2.FramePing, Payload: payload}
	got, err := zh2.ParsePing(frame)
	if err != nil {
		t.Fatal(err)
	}
	if got != data {
		t.Fatalf("ping data=%v, want %v", got, data)
	}
}

func TestParsePingBadLen(t *testing.T) {
	frame := zh2.Frame{Type: zh2.FramePing, Payload: []byte{1, 2, 3}}
	_, err := zh2.ParsePing(frame)
	if err != zh2.ErrInvalidPingLen {
		t.Fatalf("err=%v, want ErrInvalidPingLen", err)
	}
}

func TestParseHeadersPayload(t *testing.T) {
	fragment := []byte{0x82, 0x86, 0x84} // some HPACK-encoded bytes
	buf := make([]byte, zh2.FrameSize(len(fragment)))
	zh2.EncodeFrame(buf, zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, 1, fragment)

	frame, _, err := zh2.ParseFrame(buf)
	if err != nil {
		t.Fatal(err)
	}
	hp, err := zh2.ParseHeadersPayload(frame)
	if err != nil {
		t.Fatal(err)
	}
	if !hp.EndHeaders {
		t.Fatal("expected EndHeaders")
	}
	if !hp.EndStream {
		t.Fatal("expected EndStream")
	}
	if len(hp.Fragment) != 3 {
		t.Fatalf("fragment len=%d, want 3", len(hp.Fragment))
	}
}

func TestParseHeadersPayloadPadded(t *testing.T) {
	// [pad_length=2][fragment: 0x82, 0x86, 0x84][pad: 0x00 x 2]
	fragment := []byte{0x82, 0x86, 0x84}
	padLen := byte(2)
	payload := make([]byte, 1+len(fragment)+int(padLen))
	payload[0] = padLen
	copy(payload[1:], fragment)

	buf := make([]byte, zh2.FrameSize(len(payload)))
	zh2.EncodeFrame(buf, zh2.FrameHeaders, zh2.FlagPadded|zh2.FlagEndHeaders, 1, payload)

	frame, _, err := zh2.ParseFrame(buf)
	if err != nil {
		t.Fatal(err)
	}
	hp, err := zh2.ParseHeadersPayload(frame)
	if err != nil {
		t.Fatal(err)
	}
	if !hp.Padded {
		t.Fatal("expected Padded")
	}
	if !hp.EndHeaders {
		t.Fatal("expected EndHeaders")
	}
	if len(hp.Fragment) != 3 {
		t.Fatalf("fragment len=%d, want 3", len(hp.Fragment))
	}
}

func TestParseHeadersPayloadPriority(t *testing.T) {
	// [4-byte stream dep][1-byte weight][fragment]
	fragment := []byte{0x82, 0x86}
	priority := make([]byte, 5)
	binary.BigEndian.PutUint32(priority, 0) // stream dependency
	priority[4] = 15                        // weight
	payload := append(priority, fragment...)

	buf := make([]byte, zh2.FrameSize(len(payload)))
	zh2.EncodeFrame(buf, zh2.FrameHeaders, zh2.FlagPriority|zh2.FlagEndHeaders, 3, payload)

	frame, _, err := zh2.ParseFrame(buf)
	if err != nil {
		t.Fatal(err)
	}
	hp, err := zh2.ParseHeadersPayload(frame)
	if err != nil {
		t.Fatal(err)
	}
	if !hp.PrioritySet {
		t.Fatal("expected PrioritySet")
	}
	if len(hp.Fragment) != 2 {
		t.Fatalf("fragment len=%d, want 2", len(hp.Fragment))
	}
}

func TestParseHeadersPayloadPaddedPriority(t *testing.T) {
	// [pad_length=1][4-byte dep][1-byte weight][fragment][pad 0x00 x 1]
	fragment := []byte{0x82}
	padLen := byte(1)
	priority := make([]byte, 5)
	payload := make([]byte, 1+5+len(fragment)+int(padLen))
	payload[0] = padLen
	copy(payload[1:], priority)
	copy(payload[6:], fragment)

	buf := make([]byte, zh2.FrameSize(len(payload)))
	zh2.EncodeFrame(buf, zh2.FrameHeaders, zh2.FlagPadded|zh2.FlagPriority|zh2.FlagEndHeaders, 5, payload)

	frame, _, err := zh2.ParseFrame(buf)
	if err != nil {
		t.Fatal(err)
	}
	hp, err := zh2.ParseHeadersPayload(frame)
	if err != nil {
		t.Fatal(err)
	}
	if !hp.Padded || !hp.PrioritySet || !hp.EndHeaders {
		t.Fatal("flags mismatch")
	}
	if len(hp.Fragment) != 1 {
		t.Fatalf("fragment len=%d, want 1", len(hp.Fragment))
	}
}

func TestParseHeadersPayloadPaddingOverflow(t *testing.T) {
	payload := []byte{200, 0x82} // padLen=200, only 1 byte data
	frame := zh2.Frame{Type: zh2.FrameHeaders, Flags: zh2.FlagPadded, Payload: payload}
	_, err := zh2.ParseHeadersPayload(frame)
	if err != zh2.ErrInvalidPadding {
		t.Fatalf("err=%v, want ErrInvalidPadding", err)
	}
}

func TestParseHeadersPayloadPaddedEmpty(t *testing.T) {
	frame := zh2.Frame{Type: zh2.FrameHeaders, Flags: zh2.FlagPadded, Payload: nil}
	_, err := zh2.ParseHeadersPayload(frame)
	if err != zh2.ErrInvalidPadding {
		t.Fatalf("err=%v, want ErrInvalidPadding", err)
	}
}

func TestParseHeadersPayloadPriorityTooShort(t *testing.T) {
	// PRIORITY flag but only 3 bytes of data
	frame := zh2.Frame{Type: zh2.FrameHeaders, Flags: zh2.FlagPriority, Payload: []byte{1, 2, 3}}
	_, err := zh2.ParseHeadersPayload(frame)
	if err != zh2.ErrInvalidPriorityLen {
		t.Fatalf("err=%v, want ErrInvalidPriorityLen", err)
	}
}

func TestParseDataPayloadPaddedEmpty(t *testing.T) {
	frame := zh2.Frame{Type: zh2.FrameData, Flags: zh2.FlagPadded, Payload: nil}
	_, err := zh2.ParseDataPayload(frame)
	if err != zh2.ErrInvalidPadding {
		t.Fatalf("err=%v, want ErrInvalidPadding", err)
	}
}

func TestParseContinuationPayload(t *testing.T) {
	fragment := []byte{0x82, 0x86, 0x84}
	buf := make([]byte, zh2.FrameSize(len(fragment)))
	zh2.EncodeFrame(buf, zh2.FrameContinuation, zh2.FlagEndHeaders, 1, fragment)

	frame, _, err := zh2.ParseFrame(buf)
	if err != nil {
		t.Fatal(err)
	}
	frag, endHeaders, err := zh2.ParseContinuationPayload(frame)
	if err != nil {
		t.Fatal(err)
	}
	if !endHeaders {
		t.Fatal("expected endHeaders")
	}
	if len(frag) != 3 {
		t.Fatalf("fragment len=%d, want 3", len(frag))
	}
}

func TestParseContinuationPayloadNoEnd(t *testing.T) {
	frame := zh2.Frame{Type: zh2.FrameContinuation, Payload: []byte{0x82}}
	frag, endHeaders, err := zh2.ParseContinuationPayload(frame)
	if err != nil {
		t.Fatal(err)
	}
	if endHeaders {
		t.Fatal("unexpected endHeaders")
	}
	if len(frag) != 1 {
		t.Fatalf("fragment len=%d", len(frag))
	}
}

func TestParseSettingsInvalidLen(t *testing.T) {
	_, err := zh2.ParseSettings([]byte{1, 2, 3, 4, 5})
	if err != zh2.ErrInvalidSettingsLen {
		t.Fatalf("err=%v, want ErrInvalidSettingsLen", err)
	}
}

func TestParseSettingsEmpty(t *testing.T) {
	settings, err := zh2.ParseSettings(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(settings) != 0 {
		t.Fatalf("len=%d, want 0", len(settings))
	}
}

func TestSettingsEnableConnectProtocol(t *testing.T) {
	if zh2.SettingsEnableConnectProtocol != 0x8 {
		t.Fatalf("SettingsEnableConnectProtocol=0x%x, want 0x8", zh2.SettingsEnableConnectProtocol)
	}
}

func TestAllFrameTypes(t *testing.T) {
	types := []struct {
		ft   uint8
		name string
	}{
		{zh2.FrameData, "DATA"},
		{zh2.FrameHeaders, "HEADERS"},
		{zh2.FramePriority, "PRIORITY"},
		{zh2.FrameRSTStream, "RST_STREAM"},
		{zh2.FrameSettings, "SETTINGS"},
		{zh2.FramePushPromise, "PUSH_PROMISE"},
		{zh2.FramePing, "PING"},
		{zh2.FrameGoAway, "GOAWAY"},
		{zh2.FrameWindowUpdate, "WINDOW_UPDATE"},
		{zh2.FrameContinuation, "CONTINUATION"},
	}
	for i, tt := range types {
		if tt.ft != uint8(i) {
			t.Fatalf("%s: type=0x%x, want 0x%x", tt.name, tt.ft, i)
		}
	}
}

func TestAllErrorCodes(t *testing.T) {
	codes := []uint32{
		zh2.ErrCodeNoError, zh2.ErrCodeProtocolError,
		zh2.ErrCodeInternalError, zh2.ErrCodeFlowControlError,
		zh2.ErrCodeSettingsTimeout, zh2.ErrCodeStreamClosed,
		zh2.ErrCodeFrameSizeError, zh2.ErrCodeRefusedStream,
		zh2.ErrCodeCancel, zh2.ErrCodeCompressionError,
		zh2.ErrCodeConnectError, zh2.ErrCodeEnhanceYourCalm,
		zh2.ErrCodeInadequateSecurity, zh2.ErrCodeHTTP11Required,
	}
	for i, code := range codes {
		if code != uint32(i) {
			t.Fatalf("error code[%d]=%d", i, code)
		}
	}
}

func TestDefaultValues(t *testing.T) {
	if zh2.DefaultHeaderTableSize != 4096 {
		t.Fatalf("DefaultHeaderTableSize=%d", zh2.DefaultHeaderTableSize)
	}
	if zh2.DefaultInitialWindowSize != 65535 {
		t.Fatalf("DefaultInitialWindowSize=%d", zh2.DefaultInitialWindowSize)
	}
	if zh2.DefaultMaxFrameSize != 16384 {
		t.Fatalf("DefaultMaxFrameSize=%d", zh2.DefaultMaxFrameSize)
	}
}

func TestZeroCopyPayload(t *testing.T) {
	data := []byte("zero copy verification")
	buf := make([]byte, zh2.FrameSize(len(data)))
	zh2.EncodeFrame(buf, zh2.FrameData, 0, 1, data)

	frame, _, err := zh2.ParseFrame(buf)
	if err != nil {
		t.Fatal(err)
	}
	// Verify payload shares underlying buffer (zero-copy).
	if &frame.Payload[0] != &buf[9] {
		t.Fatal("payload not sharing buffer with input (not zero-copy)")
	}
}
