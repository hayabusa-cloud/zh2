// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

func wire(typ, flags uint8, id uint32, p []byte) []byte {
	b := make([]byte, 9+len(p))
	zh2.EncodeFrame(b, typ, flags, id, p)
	return b
}

func fieldsWire(id uint32, flags uint8, fields []zh2.Header) []byte {
	e := zh2.NewHpackEncoder(4096)
	return wire(zh2.FrameHeaders, flags, id, e.Encode(nil, fields))
}

func input(t testing.TB, c *zh2.Conn, p []byte) error {
	t.Helper()
	for len(p) > 0 {
		n, err := c.Input(p, 2)
		if n < 0 || n > len(p) {
			t.Fatal("invalid input count")
		}
		p = p[n:]
		if err != nil && err != iox.ErrWouldBlock && err != iox.ErrMore {
			return err
		}
		if n == 0 {
			t.Fatal("input made no progress")
		}
	}
	return nil
}

func outputs(t testing.TB, c *zh2.Conn) []zh2.Frame {
	t.Helper()
	var frames []zh2.Frame
	for range 1000 {
		o, err := c.NextOutput()
		if err == iox.ErrWouldBlock || err == zh2.ErrClosed {
			return frames
		}
		if err != nil {
			t.Fatal(err)
		}
		ready, err := o.Ready()
		if err != nil || !ready {
			if err := o.Discard(); err != nil {
				t.Fatal(err)
			}
			continue
		}
		p := append([]byte(nil), o.Bytes()...)
		if !bytes.Equal(p, []byte(zh2.ClientPreface)) {
			f, _, err := zh2.ParseFrame(p)
			if err != nil {
				t.Fatal(err)
			}
			frames = append(frames, f)
		}
		if err = o.Accept(); err != nil {
			t.Fatal(err)
		}
		if err = o.Advance(len(p), nil); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("output did not quiesce")
	return nil
}

func rawServer(t testing.TB, opts zh2.Options) *zh2.Conn {
	t.Helper()
	c := core(t, zh2.ServerRole, opts)
	if err := input(t, c, append([]byte(zh2.ClientPreface), wire(zh2.FrameSettings, 0, 0, nil)...)); err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	if err := input(t, c, wire(zh2.FrameSettings, zh2.FlagACK, 0, nil)); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestServerPrefaceFailurePreservesConsumedPrefix(t *testing.T) {
	c := core(t, zh2.ServerRole, zh2.Options{})
	if err := c.Start(); err != zh2.ErrInvalidTransition {
		t.Fatalf("second Start returned %v", err)
	}
	p := bytes.Clone(zh2.ClientPreface)
	if n, err := c.Input(p, 0); n != 0 || err != zh2.ErrOptions {
		t.Fatalf("zero frame budget: consumed=%d err=%v", n, err)
	}
	p[5] = '!'
	if n, err := c.Input(p, 1); n != 5 || err != zh2.ErrProtocolError || !c.Closed() {
		t.Fatalf("bad preface: consumed=%d err=%v closed=%t", n, err, c.Closed())
	}
	if n, err := c.Input(p[5:], 1); n != 0 || err != zh2.ErrClosed || c.Err() != zh2.ErrProtocolError {
		t.Fatalf("closed input: consumed=%d err=%v cause=%v", n, err, c.Err())
	}
	if err := c.Drain(time.Time{}); err != zh2.ErrClosed || !c.Retired() {
		t.Fatalf("drain after refusal: err=%v retired=%t", err, c.Retired())
	}
}

func TestContinuationRequiredAcrossInputCalls(t *testing.T) {
	c := rawServer(t, zh2.Options{})
	if err := input(t, c, fieldsWire(1, 0, requestFields)); err != nil {
		t.Fatal(err)
	}
	if err := input(t, c, wire(zh2.FramePing, 0, 0, []byte("abcdefgh"))); err != zh2.ErrFieldBlockInterleave {
		t.Fatalf("interleaved PING: %v", err)
	}
	if frames := outputs(t, c); len(frames) != 1 || frames[0].Type != zh2.FrameGoAway || !c.Closed() {
		t.Fatalf("expected only GOAWAY, got %v", frames)
	}
}

func TestCoreWireErrors(t *testing.T) {
	for _, tc := range []struct {
		name       string
		typ, flags uint8
		id         uint32
		data       []byte
		code       uint32
	}{
		{"settings-stream", zh2.FrameSettings, zh2.FlagACK, 1, nil, zh2.ErrCodeProtocolError},
		{"settings-length", zh2.FrameSettings, 0, 0, []byte{0}, zh2.ErrCodeFrameSizeError},
		{"settings-ack-data", zh2.FrameSettings, zh2.FlagACK, 0, []byte{0}, zh2.ErrCodeFrameSizeError},
		{"settings-extra-ack", zh2.FrameSettings, zh2.FlagACK, 0, nil, zh2.ErrCodeProtocolError},
		{"data-idle", zh2.FrameData, 0, 1, nil, zh2.ErrCodeProtocolError},
		{"data-zero", zh2.FrameData, 0, 0, nil, zh2.ErrCodeProtocolError},
		{"data-even", zh2.FrameData, 0, 2, nil, zh2.ErrCodeProtocolError},
		{"window-idle", zh2.FrameWindowUpdate, 0, 1, []byte{0, 0, 0, 1}, zh2.ErrCodeProtocolError},
		{"window-short", zh2.FrameWindowUpdate, 0, 0, nil, zh2.ErrCodeFrameSizeError},
		{"window-zero", zh2.FrameWindowUpdate, 0, 0, []byte{0, 0, 0, 0}, zh2.ErrCodeProtocolError},
		{"reset-idle", zh2.FrameRSTStream, 0, 1, []byte{0, 0, 0, 0}, zh2.ErrCodeProtocolError},
		{"reset-even", zh2.FrameRSTStream, 0, 2, []byte{0, 0, 0, 0}, zh2.ErrCodeProtocolError},
		{"reset-zero", zh2.FrameRSTStream, 0, 0, []byte{0, 0, 0, 0}, zh2.ErrCodeProtocolError},
		{"reset-short", zh2.FrameRSTStream, 0, 1, nil, zh2.ErrCodeFrameSizeError},
		{"ping-short", zh2.FramePing, 0, 0, nil, zh2.ErrCodeFrameSizeError},
		{"ping-stream", zh2.FramePing, 0, 1, make([]byte, 8), zh2.ErrCodeProtocolError},
		{"goaway-short", zh2.FrameGoAway, 0, 0, nil, zh2.ErrCodeFrameSizeError},
		{"goaway-stream", zh2.FrameGoAway, 0, 1, make([]byte, 8), zh2.ErrCodeProtocolError},
		{"priority-zero", zh2.FramePriority, 0, 0, make([]byte, 5), zh2.ErrCodeProtocolError},
		{"push", zh2.FramePushPromise, 0, 1, nil, zh2.ErrCodeProtocolError},
		{"headers-even", zh2.FrameHeaders, zh2.FlagEndHeaders, 2, nil, zh2.ErrCodeProtocolError},
		{"headers-zero", zh2.FrameHeaders, zh2.FlagEndHeaders, 0, nil, zh2.ErrCodeProtocolError},
		{"headers-priority-short", zh2.FrameHeaders, zh2.FlagPriority, 1, []byte{0}, zh2.ErrCodeFrameSizeError},
		{"continuation-idle", zh2.FrameContinuation, zh2.FlagEndHeaders, 1, nil, zh2.ErrCodeProtocolError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := rawServer(t, zh2.Options{})
			if err := input(t, c, wire(tc.typ, tc.flags, tc.id, tc.data)); err == nil {
				t.Fatal("accepted malformed frame")
			}
			frames := outputs(t, c)
			if len(frames) != 1 || frames[0].Type != zh2.FrameGoAway || binary.BigEndian.Uint32(frames[0].Payload[4:]) != tc.code {
				t.Fatalf("output=%+v", frames)
			}
			if !c.Closed() {
				t.Fatal("fatal GOAWAY did not close")
			}
		})
	}
}

// A new frame can start less than nine payload bytes after the previous
// one. The guard still sees the whole pending body on every partial send.
func TestDataWithShortGrants(t *testing.T) {
	var stream zh2.StreamRef
	var pending []byte
	checks := 0
	c := rawServer(t, zh2.Options{
		Commands: 2, CommandBytes: 257, HeaderBytes: 256, HeaderBlockBytes: 256,
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
		Check: func(e zh2.Event) error {
			if e.Frontier == zh2.ResumeFrontier && len(e.Data) > 0 {
				checks++
				if !bytes.Equal(e.Data, pending) || cap(e.Data) != len(pending) {
					t.Fatalf("resume saw %x, want %x", e.Data, pending)
				}
			}
			return nil
		},
	})
	feed := func(p []byte) {
		t.Helper()
		if err := input(t, c, p); err != nil {
			t.Fatal(err)
		}
	}
	feed(wire(zh2.FrameSettings, 0, 0, zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: 0}})))
	feed(fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, requestFields))
	head, err := stream.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false)
	if err != nil {
		t.Fatal(err)
	}
	body := make([]byte, 257)
	for i := range body {
		body[i] = byte(1 + i%251)
	}
	pending = bytes.Clone(body)
	ticket, err := stream.SendData(body, true)
	if err != nil {
		t.Fatal(err)
	}
	clear(body)
	if frames := outputs(t, c); len(frames) != 2 || frames[0].Type != zh2.FrameSettings || frames[1].Type != zh2.FrameHeaders {
		t.Fatal(frames)
	}
	if err := head.Return(); err != nil {
		t.Fatal(err)
	}
	var written int
	grants := []int{1, 2, 3, 5, 8, 9, 10, 219}
	for _, n := range grants {
		feed(wire(zh2.FrameWindowUpdate, 0, 1, zh2.EncodeWindowUpdate(uint32(n))))
		out := borrowScheduledFrame(t, c, zh2.FrameData, 1, 0)
		var flags uint8
		if n == len(pending) {
			flags = zh2.FlagEndStream
		}
		want := wire(zh2.FrameData, flags, 1, pending[:n])
		if got := out.Bytes(); !bytes.Equal(got, want) || cap(got) != len(want) {
			t.Fatalf("grant %d produced %x, want %x", n, got, want)
		}
		if err := out.Accept(); err != nil {
			t.Fatal(err)
		}
		if err := out.Advance(len(want)-1, nil); err != iox.ErrWouldBlock {
			t.Fatal(err)
		}
		next, err := c.NextOutput()
		if err != nil || next != out || !bytes.Equal(next.Bytes(), pending[n-1:n]) {
			t.Fatalf("last byte of grant %d changed, err=%v", n, err)
		}
		if ready, err := next.Ready(); !ready || err != nil {
			t.Fatalf("last byte ready=%t err=%v", ready, err)
		}
		if err := next.Accept(); err != nil {
			t.Fatal(err)
		}
		if err := next.Advance(1, nil); err != nil {
			t.Fatal(err)
		}
		pending = pending[n:]
		written += len(want)
	}
	r, ok := ticket.Observe()
	if !ok || !r.Done || r.Err != nil || r.Written != len(body) || r.WireWritten != written || checks != 2*len(grants) {
		t.Fatalf("result %+v, valid=%t, checks=%d", r, ok, checks)
	}
	if err := ticket.Return(); err != nil {
		t.Fatal(err)
	}
}

func TestCoreHeaderValidationAndHPACKSync(t *testing.T) {
	for _, bad := range [][]zh2.Header{
		{{Name: ":method", Value: ""}, {Name: ":scheme", Value: "http"}, {Name: ":path", Value: "/"}, {Name: ":authority", Value: "localhost"}},
		{{Name: ":method", Value: "CONNECT"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}},
		{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}},
		append(append([]zh2.Header(nil), requestFields...), zh2.Header{Name: "Bad", Value: "x"}),
		append(append([]zh2.Header(nil), requestFields...), zh2.Header{Name: "bad/name", Value: "x"}),
		append(append([]zh2.Header(nil), requestFields...), zh2.Header{Name: "x", Value: "\r"}),
		append(append([]zh2.Header(nil), requestFields...), zh2.Header{Name: "connection", Value: "close"}),
		append(append([]zh2.Header(nil), requestFields...), zh2.Header{Name: "content-length", Value: "1"}),
		append(append([]zh2.Header(nil), requestFields...), zh2.Header{Name: "host", Value: "elsewhere"}),
	} {
		calls := 0
		c := rawServer(t, zh2.Options{OnHeaders: func(zh2.StreamRef, []zh2.Header, bool) { calls++ }})
		e := zh2.NewHpackEncoder(4096)
		if err := input(t, c, wire(zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, 1, e.Encode(nil, bad))); err != nil {
			t.Fatal(err)
		}
		frames := outputs(t, c)
		if calls != 0 || len(frames) != 1 || frames[0].Type != zh2.FrameRSTStream {
			t.Fatalf("bad fields delivered: %+v", bad)
		}
		if err := input(t, c, wire(zh2.FrameHeaders, zh2.FlagEndHeaders, 3, e.Encode(nil, requestFields))); err != nil {
			t.Fatal(err)
		}
		if calls != 1 {
			t.Fatal("HPACK state lost after rejected stream")
		}
	}
}

func TestCoreHeadersContinuationAndPartialReset(t *testing.T) {
	var serverStream zh2.StreamRef
	var delivered int
	server := core(t, zh2.ServerRole, zh2.Options{HeaderBytes: 65536, HeaderBlockBytes: 131072, OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { serverStream = s; delivered++ }})
	client := core(t, zh2.ClientRole, zh2.Options{HeaderBytes: 65536, HeaderBlockBytes: 131072})
	pump(t, client, server, 20000)
	fields := append(append([]zh2.Header(nil), requestFields...), zh2.Header{Name: "x-large", Value: strings.Repeat("a", 40000)})
	s, ticket, err := client.Request(fields, true)
	if err != nil {
		t.Fatal(err)
	}
	o, err := client.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	first, _, _ := zh2.ParseFrame(o.Bytes())
	if !first.HasFlag(zh2.FlagEndStream) || first.HasFlag(zh2.FlagEndHeaders) {
		t.Fatal("incorrect initial flags")
	}
	if err = o.Accept(); err != nil {
		t.Fatal(err)
	}
	if err = input(t, server, o.Bytes()[:5]); err != nil {
		t.Fatal(err)
	}
	if err = o.Advance(5, nil); err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
	if result, _ := ticket.Observe(); result.Done || result.WireWritten != 5 {
		t.Fatalf("premature completion: %+v", result)
	}
	// END_STREAM is on the admitted HEADERS even while CONTINUATION and
	// the command ticket are outstanding. The send window has already retired.
	if err := input(t, client, wire(zh2.FrameWindowUpdate, 0, s.ID(), []byte{127, 255, 255, 255})); err != nil {
		t.Fatal(err)
	}
	if !s.Valid() {
		t.Fatal("late stream credit reset a half-closed sender")
	}
	if err = s.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	pump(t, client, server, 11)
	if result, _ := ticket.Observe(); !result.Done || result.Err != zh2.ErrStreamReset || result.WireWritten < 40000 {
		t.Fatalf("lost residual: %+v", result)
	}
	if delivered != 1 || serverStream.Valid() {
		t.Fatal("field block or reset not delivered")
	}
	if err = ticket.Return(); err != nil {
		t.Fatal(err)
	}
	if _, _, err = client.Request(requestFields, true); err != nil {
		t.Fatal(err)
	}
	pump(t, client, server, 20000)
	if delivered != 2 {
		t.Fatal("subsequent compression failed")
	}
}

func TestCoreOverlappingFieldSections(t *testing.T) {
	values := [3]string{strings.Repeat("a", 40000), strings.Repeat("b", 43000), strings.Repeat("c", 47000)}
	opts := zh2.Options{HeaderBytes: 65536, HeaderBlockBytes: 131072, OnComplete: returning(t)}
	var initial zh2.StreamRef
	var requests, replies int
	opts.OnHeaders = func(s zh2.StreamRef, h []zh2.Header, end bool) {
		if s.ID() == 1 {
			initial = s
			return
		}
		if requests >= 2 || s.ID() != uint32(3+2*requests) || !end || h[len(h)-1].Value != values[requests] {
			t.Fatal("queued request lost its field section")
		}
		requests++
	}
	server := core(t, zh2.ServerRole, opts)
	opts.OnHeaders = func(s zh2.StreamRef, h []zh2.Header, end bool) {
		if s.ID() != 1 || !end || h[len(h)-1].Value != values[2] {
			t.Fatal("incoming response lost its field section")
		}
		replies++
	}
	client := core(t, zh2.ClientRole, opts)
	if _, _, err := client.Request(requestFields, true); err != nil {
		t.Fatal(err)
	}
	pump(t, client, server, 20000)
	// Reuse the caller's fields before either request reaches the wire.
	fields := slices.Concat(requestFields, []zh2.Header{{Name: "x-field"}})
	for _, v := range values[:2] {
		fields[len(fields)-1].Value = v
		if _, _, err := client.Request(fields, true); err != nil {
			t.Fatal(err)
		}
	}
	clear(fields)
	reply := []zh2.Header{{Name: ":status", Value: "200"}, {Name: "x-field", Value: values[2]}}
	if _, err := initial.SendHeaders(reply, true); err != nil {
		t.Fatal(err)
	}
	clear(reply)
	// Each receiver now holds the first fragment of its incoming field section
	// while the local encoder still owes a CONTINUATION in the other direction.
	if !transfer(t, client, server, 20000) || !transfer(t, server, client, 20000) || requests != 0 || replies != 0 {
		t.Fatal("expected two unfinished field sections")
	}
	pump(t, client, server, 127)
	if requests != 2 || replies != 1 {
		t.Fatalf("requests=%d replies=%d", requests, replies)
	}
}

func TestCoreFullWindowDataLoan(t *testing.T) {
	const window = zh2.DefaultInitialWindowSize
	var loan zh2.DataLoan
	c := rawServer(t, zh2.Options{MaxFrameSize: 2 * (window + 1), Loans: 1, OnData: func(_ zh2.StreamRef, d zh2.DataChunk, _ bool) {
		var err error
		loan, err = d.Retain()
		if err != nil {
			t.Fatal(err)
		}
	}})
	if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, window)
	for i := range payload {
		payload[i] = byte(i)
	}
	if err := input(t, c, wire(zh2.FrameData, 0, 1, payload)); err != nil {
		t.Fatal(err)
	}
	// A non-DATA frame may use more storage while the entire DATA window is held.
	if err := input(t, c, wire(0xf0, 0, 0, make([]byte, window+1024))); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(loan.Bytes(), payload) {
		t.Fatal("full-window DATA loan was truncated or overwritten")
	}
	if err := loan.Return(); err != nil {
		t.Fatal(err)
	}
	updates := outputs(t, c)
	if len(updates) != 2 {
		t.Fatalf("got %d credit updates", len(updates))
	}
	for i, f := range updates {
		if f.Type != zh2.FrameWindowUpdate || f.StreamID != uint32(i) || binary.BigEndian.Uint32(f.Payload) != window {
			t.Fatalf("unexpected credit update %+v", f)
		}
	}
	payload[0] = 16
	if err := input(t, c, wire(zh2.FrameData, zh2.FlagPadded, 1, payload)); err != nil {
		t.Fatal(err)
	}
	c.Abort(nil)
	if c.Retired() || !bytes.Equal(loan.Bytes(), payload[1:window-16]) {
		t.Fatal("parent closure lost padded DATA")
	}
	if err := loan.Return(); err != nil || !c.Retired() {
		t.Fatal("return did not settle the connection", err)
	}
}

func TestCorePartialDataFailureCounts(t *testing.T) {
	client, server := core(t, zh2.ClientRole, zh2.Options{}), core(t, zh2.ServerRole, zh2.Options{})
	s, h, err := client.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	pump(t, client, server, 20000)
	_ = h.Return()
	ticket, err := s.SendData([]byte("payload"), true)
	if err != nil {
		t.Fatal(err)
	}
	o, _ := client.NextOutput()
	_ = o.Accept()
	failure := errors.New("write failed")
	if err = o.Advance(12, failure); err != failure {
		t.Fatal(err)
	}
	r, ok := ticket.Observe()
	if !ok || !r.Done || !r.Released || r.Written != 3 || r.WireWritten != 12 || r.Err != failure {
		t.Fatalf("result=%+v", r)
	}
	_ = ticket.Return()
	if !client.Retired() {
		t.Fatal("not retired")
	}
}

func TestCorePreparedDataSettingsReduction(t *testing.T) {
	client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t)})
	server := core(t, zh2.ServerRole, zh2.Options{})
	s, _, _ := client.Request(requestFields, false)
	pump(t, client, server, 20000)
	if _, err := s.SendData([]byte("12345678"), false); err != nil {
		t.Fatal(err)
	}
	o, _ := client.NextOutput()
	setting := []byte{0, byte(zh2.SettingsInitialWindowSize), 0, 0, 0, 0}
	if err := input(t, client, wire(zh2.FrameSettings, 0, 0, setting)); err != nil {
		t.Fatal(err)
	}
	if ready, err := o.Ready(); ready || err != nil {
		t.Fatalf("ready=%v err=%v", ready, err)
	}
	if err := o.Discard(); err != nil {
		t.Fatal(err)
	}
	frames := outputs(t, client)
	if len(frames) != 1 || frames[0].Type != zh2.FrameSettings || !frames[0].HasFlag(zh2.FlagACK) {
		t.Fatal("blocked DATA suppressed control")
	}
	if err := input(t, client, wire(zh2.FrameWindowUpdate, 0, s.ID(), []byte{0, 0, 0, 8})); err != nil {
		t.Fatal(err)
	}
	frames = outputs(t, client)
	if len(frames) != 1 || string(frames[0].Payload) != "12345678" {
		t.Fatal("reservation not restored")
	}
}

func TestCoreCloseDoesNotSucceedUnsentCommands(t *testing.T) {
	for _, revoke := range []bool{false, true} {
		wakes, completed := 0, 0
		c := core(t, zh2.ClientRole, zh2.Options{Wake: func() { wakes++ }, OnComplete: func(zh2.Ticket) { completed++ }})
		_, ticket, _ := c.Request(requestFields, true)
		if revoke {
			before := wakes
			c.Revoke(nil)
			if wakes != before || completed != 0 {
				t.Fatal("Revoke invoked callbacks")
			}
		}
		c.Abort(nil)
		if r, _ := ticket.Observe(); !r.Done || r.Err != zh2.ErrClosed {
			t.Fatalf("result=%+v", r)
		}
		if completed != 1 {
			t.Fatal("completion count")
		}
	}
}

func TestCoreCallbackPinsAndRetainedReset(t *testing.T) {
	var loan zh2.DataLoan
	var last zh2.StreamRef
	c := rawServer(t, zh2.Options{Streams: 1, OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { last = s }, OnData: func(s zh2.StreamRef, d zh2.DataChunk, _ bool) {
		if err := s.Reset(zh2.ErrCodeCancel); err != nil {
			t.Fatal(err)
		}
		if !s.Valid() {
			t.Fatal("stream expired inside its DATA callback")
		}
		var err error
		loan, err = d.Retain()
		if err != nil {
			t.Fatal(err)
		}
	}})
	if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
		t.Fatal(err)
	}
	if err := input(t, c, wire(zh2.FrameData, 0, 1, []byte("owned"))); err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	if err := input(t, c, fieldsWire(3, zh2.FlagEndHeaders, requestFields)); err != nil {
		t.Fatal(err)
	}
	frames := outputs(t, c)
	if len(frames) != 0 || last.ID() != 3 || string(loan.Bytes()) != "owned" {
		t.Fatalf("after stream reuse: frames=%v last=%d loan=%q", frames, last.ID(), loan.Bytes())
	}
	if err := loan.Return(); err != nil {
		t.Fatal(err)
	}
	if !last.Valid() {
		t.Fatal("returning the old loan invalidated the new stream")
	}
}

func TestCoreCommandCapacityAndGuardOrder(t *testing.T) {
	denied := errors.New("command denied")
	reject := false
	guardCalls := 0
	c := core(t, zh2.ClientRole, zh2.Options{Streams: 1, Commands: 1, Check: func(zh2.Event) error {
		if reject {
			guardCalls++
			return denied
		}
		return nil
	}})
	s, held, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	reject = true
	if _, _, err := c.Request(requestFields, true); err != iox.ErrWouldBlock {
		t.Fatalf("request with a held ticket: %v", err)
	}
	if _, err := s.SendHeaders(nil, true); err != iox.ErrWouldBlock || guardCalls != 0 {
		t.Fatalf("trailers with a held ticket: err=%v guard calls=%d", err, guardCalls)
	}
	if _, err := s.SendData(nil, false); err != denied || guardCalls != 1 {
		t.Fatalf("DATA with a held ticket: err=%v guard calls=%d", err, guardCalls)
	}
	if err := held.Return(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SendHeaders(nil, true); err != denied {
		t.Fatalf("trailers with command capacity: %v", err)
	}
	if _, _, err := c.Request(requestFields, true); err != denied {
		t.Fatalf("request with command capacity: %v", err)
	}
	reject = false
	if _, _, err := c.Request(requestFields, true); err != iox.ErrWouldBlock {
		t.Fatalf("request without stream capacity: %v", err)
	}
	trailers, err := s.SendHeaders(nil, true)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	if err := trailers.Return(); err != nil {
		t.Fatal(err)
	}
	if err := s.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	if next, _, err := c.Request(requestFields, true); err != nil || next.ID() != 3 {
		t.Fatalf("request after stream reuse: stream=%d err=%v", next.ID(), err)
	}
}

func TestCoreGuardAtActualEdges(t *testing.T) {
	deny := errors.New("denied")
	// Borrow prefixes of larger buffers at admission. Resume checks see
	// the command slot, which also has spare capacity.
	headers := make([]zh2.Header, len(requestFields), len(requestFields)+1)
	copy(headers, requestFields)
	data := []byte("payload")[:4]
	blocked := zh2.RequestFrontier
	c := core(t, zh2.ClientRole, zh2.Options{Check: func(e zh2.Event) error {
		if len(e.Headers) != cap(e.Headers) || len(e.Data) != cap(e.Data) {
			t.Fatalf("frontier %v exposed headers %d/%d and data %d/%d", e.Frontier, len(e.Headers), cap(e.Headers), len(e.Data), cap(e.Data))
		}
		if e.Frontier == blocked {
			return deny
		}
		return nil
	}})
	if _, _, err := c.Request(headers, true); err != deny {
		t.Fatal(err)
	}
	blocked = zh2.ReceiveDataFrontier
	s, ticket, err := c.Request(headers, false)
	if err != nil || s.ID() != 1 {
		t.Fatal("rejection consumed stream ID")
	}
	outputs(t, c)
	_ = ticket.Return()
	blocked = zh2.SendDataFrontier
	if _, err = s.SendData(data, false); err != deny {
		t.Fatal(err)
	}
	blocked = zh2.ReceiveDataFrontier
	ticket, err = s.SendData(data, false)
	if err != nil {
		t.Fatal(err)
	}
	o, _ := c.NextOutput()
	blocked = zh2.ResumeFrontier
	if _, err = o.Ready(); err != deny {
		t.Fatal(err)
	}
	if err = o.Discard(); err != nil {
		t.Fatal(err)
	}
	if r, _ := ticket.Observe(); !r.Done || r.Err != deny || r.Written != 0 {
		t.Fatalf("result=%+v", r)
	}
}

func TestReceiveGuardCancelsOnlyItsStream(t *testing.T) {
	for _, tc := range []struct {
		name  string
		deny  zh2.Frontier
		ended bool
	}{
		{"headers while writable", zh2.ReceiveHeadersFrontier, false},
		{"headers after output end", zh2.ReceiveHeadersFrontier, true},
		{"DATA while writable", zh2.ReceiveDataFrontier, false},
		{"DATA after output end", zh2.ReceiveDataFrontier, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var headers, bodies, resets []uint32
			fields := []zh2.Header{{Name: ":status", Value: "200"}, {Name: "x-batch", Value: "shared"}}
			c := core(t, zh2.ClientRole, zh2.Options{
				Check: func(e zh2.Event) error {
					if e.Stream.ID() == 1 && e.Frontier == tc.deny {
						return errors.New("response no longer wanted")
					}
					return nil
				},
				OnHeaders: func(s zh2.StreamRef, h []zh2.Header, end bool) {
					headers = append(headers, s.ID())
					if end || !slices.Equal(h, fields) {
						t.Errorf("stream %d headers=%v end=%t", s.ID(), h, end)
					}
				},
				OnData: func(s zh2.StreamRef, d zh2.DataChunk, end bool) {
					bodies = append(bodies, s.ID())
					if string(d.Bytes()) != "ok" || !end {
						t.Errorf("stream %d DATA=%q end=%t", s.ID(), d.Bytes(), end)
					}
				},
				OnReset: func(s zh2.StreamRef, code uint32) {
					resets = append(resets, s.ID())
					if code != zh2.ErrCodeCancel {
						t.Errorf("stream %d reset code %d", s.ID(), code)
					}
				},
				OnComplete: returning(t),
			})
			if err := input(t, c, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if _, _, err := c.Request(requestFields, true); err != nil {
					t.Fatal(err)
				}
			}
			outputs(t, c)
			if tc.ended {
				c.OutputEnd()
			}
			encoder := zh2.NewHpackEncoder(4096)
			payload := []byte{1, 'o', 'k', 0}
			for _, id := range []uint32{1, 3} {
				if err := input(t, c, wire(zh2.FrameHeaders, zh2.FlagEndHeaders, id, encoder.Encode(nil, fields))); err != nil {
					t.Fatalf("response headers on stream %d: %v", id, err)
				}
				flags := uint8(zh2.FlagPadded)
				if id == 3 {
					flags |= zh2.FlagEndStream
				}
				if err := input(t, c, wire(zh2.FrameData, flags, id, payload)); err != nil {
					t.Fatalf("response body on stream %d: %v", id, err)
				}
			}
			wantHeaders := []uint32{3}
			if tc.deny == zh2.ReceiveDataFrontier {
				wantHeaders = []uint32{1, 3}
			}
			if !slices.Equal(headers, wantHeaders) || !slices.Equal(bodies, []uint32{3}) || !slices.Equal(resets, []uint32{1}) || c.Closed() || c.Err() != nil {
				t.Fatalf("headers=%v bodies=%v resets=%v parent=%v", headers, bodies, resets, c.Err())
			}
			var credit uint32
			var wireResets []uint32
			for _, f := range outputs(t, c) {
				if tc.ended {
					t.Fatalf("output after end: %v", f)
				}
				switch f.Type {
				case zh2.FrameWindowUpdate:
					n, err := zh2.ParseWindowUpdate(f)
					if err != nil || f.StreamID != 0 {
						t.Fatalf("credit for stream %d: %v", f.StreamID, err)
					}
					credit += n
				case zh2.FrameRSTStream:
					if code, err := zh2.ParseRSTStream(f); err != nil || code != zh2.ErrCodeCancel {
						t.Fatalf("wire reset code=%d err=%v", code, err)
					}
					wireResets = append(wireResets, f.StreamID)
				default:
					t.Fatalf("unexpected output: %v", f)
				}
			}
			if !tc.ended && (credit != uint32(2*len(payload)) || !slices.Equal(wireResets, []uint32{1})) {
				t.Fatalf("connection credit=%d wire resets=%v", credit, wireResets)
			}
		})
	}
}

func TestHuffmanRejectsEOSAndLongInvalidSuffix(t *testing.T) {
	for _, p := range [][]byte{{0xff, 0xff, 0xff, 0xff}, bytes.Repeat([]byte{0xff}, 256), {0xff}, {0x00}} {
		if _, err := zh2.HuffmanDecode(nil, p); err == nil {
			t.Fatalf("accepted %x", p)
		}
	}
	p := make([]byte, 256)
	for i := range p {
		p[i] = byte(i)
	}
	decoded, err := zh2.HuffmanDecode(nil, zh2.HuffmanEncode(nil, p))
	if err != nil || !bytes.Equal(decoded, p) {
		t.Fatal("alphabet round trip", err)
	}
}

func TestCoreDrainPreservesAcceptedUnopenedRequests(t *testing.T) {
	seen := 0
	server := core(t, zh2.ServerRole, zh2.Options{OnComplete: returning(t), OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
		seen++
		if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true); err != nil {
			t.Fatal(err)
		}
	}})
	client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t)})
	for range 3 {
		if _, _, err := client.Request(requestFields, true); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.Drain(time.Time{}); err != nil {
		t.Fatal(err)
	}
	pump(t, client, server, 7)
	if seen != 3 || !client.Drained() || !server.Drained() {
		t.Fatalf("accepted=%d client=%v server=%v", seen, client.Drained(), server.Drained())
	}
}
