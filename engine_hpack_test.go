// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"

	"code.hybscloud.com/zh2"
)

// Compare the wire encoding with the standalone string table, then check
// every field in the callback after the entire block has been decoded.
func TestCoreHeaderTable(t *testing.T) {
	var want []zh2.Header
	delivered := 0
	client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t)})
	server := core(t, zh2.ServerRole, zh2.Options{
		OnComplete: returning(t),
		OnHeaders: func(s zh2.StreamRef, h []zh2.Header, end bool) {
			if !end || !slices.Equal(h, want) {
				t.Fatalf("stream %d: decoded fields changed", s.ID())
			}
			delivered++
			if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true); err != nil {
				t.Fatal(err)
			}
		},
	})
	ref := zh2.NewHpackEncoder(4096)
	ref.SetHuffman(false)
	start := func() {
		if err := exchange(client, server); err != nil {
			t.Fatal(err)
		}
		ref.SetMaxTableSize(4096)
	}
	resize := func(limit uint32) {
		settings := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsHeaderTableSize, Value: limit}})
		if err := input(t, client, wire(zh2.FrameSettings, 0, 0, settings)); err != nil {
			t.Fatal(err)
		}
		if ack := outputs(t, client); len(ack) != 1 || !ack[0].HasFlag(zh2.FlagACK) {
			t.Fatal("missing table size ACK")
		}
		ref.SetMaxTableSize(limit)
	}
	send := func(extra ...zh2.Header) {
		t.Helper()
		want = append(slices.Clone(requestFields), extra...)
		s, _, err := client.Request(want, true)
		if err != nil {
			t.Fatal(err)
		}
		out := outputs(t, client)
		if len(out) != 1 || out[0].Type != zh2.FrameHeaders || !bytes.Equal(out[0].Payload, ref.Encode(nil, want)) {
			t.Fatalf("stream %d: wire encoding differs from standalone encoder", s.ID())
		}
		before := delivered
		f := out[0]
		if err := input(t, server, wire(f.Type, f.Flags, f.StreamID, f.Payload)); err != nil {
			t.Fatal(err)
		}
		if err := exchange(server, client); err != nil || delivered != before+1 {
			t.Fatalf("stream %d: %d deliveries, %v", f.StreamID, delivered-before, err)
		}
	}

	start()
	// :authority occupies 19 bytes. A maximal entry advances the end
	// to 4083. The next name crosses 4096 and is referenced twice.
	full := zh2.Header{Name: "x-pad", Value: strings.Repeat("a", 4059)}
	a := zh2.Header{Name: "x-long-version-name", Value: "a1"}
	b := zh2.Header{Name: a.Name, Value: "b1"}
	send(full, a, b, a)
	// A new literal can evict its own indexed name. A still larger
	// literal clears the table while earlier callback fields stay valid.
	send(a, full, zh2.Header{Name: full.Name, Value: strings.Repeat("b", 4060)}, a)
	for i := range 300 {
		h := zh2.Header{Name: "x-version", Value: fmt.Sprintf("%048x", i)}
		send(h, a, h)
	}
	resize(64)
	send(a, a, b, b)
	resize(0)
	resize(4096)
	empty := zh2.Header{Name: "x-empty"}
	send(empty, empty, a, b, a)

	for _, c := range []*zh2.Conn{client, server} {
		c.Abort(zh2.ErrClosed)
		if err := c.Reuse(c.Role()); err != nil {
			t.Fatal(err)
		}
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
	}
	ref = zh2.NewHpackEncoder(4096)
	ref.SetHuffman(false)
	start()
	send(empty, a, b, a)
}

func TestCoreHeaderTableBounds(t *testing.T) {
	// Insert x: abc as index 62, then refer to it in the same block.
	literal := []byte{0x40, 1, 'x', 3, 'a', 'b', 'c'}
	for _, tc := range []struct {
		name  string
		block []byte
		want  error
	}{
		{"zero index", []byte{0x80}, zh2.ErrHpackIndexZero},
		{"disabled", slices.Concat([]byte{0x20}, literal, []byte{0xbe}), zh2.ErrHpackIndexBounds},
		{"older than history", append(literal, 0xbf), zh2.ErrHpackIndexBounds},
		{"expanded bytes", append(literal, 0xbe), zh2.ErrCapacity},
		{"field overhead", literal, zh2.ErrCapacity},
		{"late update", append(literal, 0x20), zh2.ErrHpackTableSizeUpdate},
		{"truncated update", []byte{0x3f}, zh2.ErrHpackTruncated},
		{"table size 4097", []byte{0x3f, 0xe2, 0x1f}, zh2.ErrHpackTableSizeLimit},
		{"missing value", []byte{0x08}, zh2.ErrHpackTruncated},
		{"truncated length", []byte{0x08, 0x7f}, zh2.ErrHpackTruncated},
		{"truncated string", []byte{0x08, 1}, zh2.ErrHpackStringTruncated},
		// Index 8 represents status 200. Its name alone uses all seven
		// bytes. Only an empty value reaches the following zero index.
		{"indexed pair", []byte{0x88, 0x80}, zh2.ErrCapacity},
		{"name only", []byte{0x08, 0, 0x80}, zh2.ErrHpackIndexZero},
		{"raw value", []byte{0x08, 1, 'a', 0x80}, zh2.ErrCapacity},
		{"Huffman value", []byte{0x08, 0x81, 0x1f, 0x80}, zh2.ErrCapacity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := rawServer(t, zh2.Options{HeaderBytes: 7})
			if err := input(t, c, wire(zh2.FrameHeaders, zh2.FlagEndHeaders, 1, tc.block)); err != tc.want {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestCoreIndexedFieldBudget(t *testing.T) {
	want := []zh2.Header{
		{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "https"},
		{Name: ":path", Value: "/"}, {Name: ":authority", Value: "a"},
		{Name: "accept-encoding", Value: "gzip, deflate"}, {Name: "accept-encoding", Value: "br"},
	}
	size := 0
	for _, h := range want {
		size += len(h.Name) + len(h.Value) + 32
	}
	// Index 16 supplies the whole field, then only the name for "br".
	// On stream 3, dynamic indices 63 and 62 supply the two insertions.
	first := []byte{0x82, 0x87, 0x84, 0x41, 1, 'a', 0x90, 0x50, 2, 'b', 'r'}
	next := []byte{0x82, 0x87, 0x84, 0xbf, 0x90, 0xbe}
	const flags = zh2.FlagEndHeaders | zh2.FlagEndStream
	var calls int
	opts := zh2.Options{HeaderBytes: size - 1, OnHeaders: func(s zh2.StreamRef, h []zh2.Header, end bool) {
		calls++
		if !end || cap(h) != len(h) || !slices.Equal(h, want) {
			t.Fatalf("stream %d: fields %v, end=%t", s.ID(), h, end)
		}
	}}
	if err := input(t, rawServer(t, opts), wire(zh2.FrameHeaders, flags, 1, first)); err != zh2.ErrCapacity || calls != 0 {
		t.Fatalf("over budget: error %v, calls %d", err, calls)
	}
	opts.HeaderBytes = size
	c := rawServer(t, opts)
	if err := input(t, c, wire(zh2.FrameHeaders, flags, 1, first)); err != nil {
		t.Fatal(err)
	}
	if err := input(t, c, wire(zh2.FrameHeaders, flags, 3, next)); err != nil || calls != 2 {
		t.Fatalf("exact fit: error %v, calls %d", err, calls)
	}
}

func TestCoreFieldCount(t *testing.T) {
	// All octets fit. A fifth field exceeds the descriptor budget.
	opts := zh2.Options{HeaderFields: 4, HeaderBytes: 273, Streams: 1, Commands: 1}
	extra := zh2.Header{Name: "x", Value: "v"}
	five := append(slices.Clone(requestFields), extra)
	if err := input(t, rawServer(t, opts), fieldsWire(1, zh2.FlagEndHeaders, five)); err != zh2.ErrCapacity {
		t.Fatalf("incoming section: %v", err)
	}
	c := core(t, zh2.ClientRole, opts)
	if s, k, err := c.Request(five, false); err != zh2.ErrCapacity || s != (zh2.StreamRef{}) || k != (zh2.Ticket{}) {
		t.Fatalf("opening: %v, %v, %v", s, k, err)
	}
	s, opening, err := c.Request(requestFields, false)
	if err != nil || s.ID() != 1 {
		t.Fatalf("retry: stream %d, error %v", s.ID(), err)
	}
	outputs(t, c)
	if err := opening.Return(); err != nil {
		t.Fatal(err)
	}
	trailers := slices.Repeat([]zh2.Header{extra}, 5)
	if k, err := s.SendHeaders(trailers, true); err != zh2.ErrCapacity || k != (zh2.Ticket{}) {
		t.Fatalf("trailers: %v, %v", k, err)
	}
	last, err := s.SendHeaders(trailers[:4], true)
	if err != nil {
		t.Fatal(err)
	}
	if frames := outputs(t, c); len(frames) != 1 || frames[0].StreamID != 1 ||
		frames[0].Type != zh2.FrameHeaders || !frames[0].HasFlag(zh2.FlagEndStream) {
		t.Fatalf("retry: %v", frames)
	}
	if err := last.Return(); err != nil {
		t.Fatal(err)
	}
}

// Both commands use the full 273-byte field list allowance. One fills
// the descriptor range and the other fills the copied octet range.
func TestCommandFieldStorage(t *testing.T) {
	response := []zh2.Header{{Name: ":status", Value: "200"}}
	for range 7 {
		response = append(response, zh2.Header{Name: "x"})
	}
	trailers := []zh2.Header{{Name: "y", Value: strings.Repeat("v", 240)}}
	oversized := []zh2.Header{{Name: "y", Value: strings.Repeat("v", 241)}}
	server := core(t, zh2.ServerRole, zh2.Options{
		Streams: 1, Commands: 2, CommandBytes: 1, HeaderBytes: 273, HeaderBlockBytes: 273,
		OnComplete: returning(t),
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
			if _, err := s.SendHeaders(response, false); err != nil {
				t.Fatal(err)
			}
			if k, err := s.SendHeaders(oversized, true); err != zh2.ErrCapacity || k != (zh2.Ticket{}) {
				t.Fatalf("oversized trailer returned ticket %v, error %v", k, err)
			}
			if _, err := s.SendHeaders(trailers, true); err != nil {
				t.Fatal(err)
			}
		},
	})
	var seen int
	client := core(t, zh2.ClientRole, zh2.Options{
		OnComplete: returning(t),
		OnHeaders: func(_ zh2.StreamRef, h []zh2.Header, end bool) {
			want := response
			if seen == 1 {
				want = trailers
			}
			if end != (seen == 1) || !slices.Equal(h, want) {
				t.Fatalf("section %d = %v, end=%t", seen, h, end)
			}
			seen++
		},
	})
	checkProvisionedAllocations(t, func() error {
		seen = 0
		if _, _, err := client.Request(requestFields, true); err != nil {
			return err
		}
		if err := exchange(client, server); err != nil {
			return err
		}
		if seen != 2 {
			t.Fatalf("received %d field sections, want 2", seen)
		}
		return nil
	})
}

// The peer changes the table after admission. The encoded block and one
// frame header fit together, even though the total wire count exceeds the budget.
func TestTrailerStorageAcrossTableUpdates(t *testing.T) {
	const budget = 64 << 10
	c := core(t, zh2.ClientRole, zh2.Options{
		Streams: 1, Commands: 1, CommandBytes: 1, Loans: 1,
		HeaderBytes: budget, HeaderBlockBytes: budget,
	})
	s, opening, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	if err := opening.Return(); err != nil {
		t.Fatal(err)
	}

	value := strings.Repeat("v", budget-32-len("y"))
	trailer, err := s.SendHeaders([]zh2.Header{{Name: "y", Value: value}}, true)
	if err != nil {
		t.Fatal(err)
	}
	settings := zh2.EncodeSettings([]zh2.Setting{
		{ID: zh2.SettingsHeaderTableSize, Value: 159},
		{ID: zh2.SettingsHeaderTableSize, Value: 4096},
	})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, settings)); err != nil {
		t.Fatal(err)
	}
	frames := outputs(t, c)
	if len(frames) != 5 || frames[0].Type != zh2.FrameSettings || !frames[0].HasFlag(zh2.FlagACK) {
		t.Fatal("expected a SETTINGS acknowledgement and four field fragments")
	}
	var block []byte
	for i, f := range frames[1:] {
		if f.StreamID != s.ID() || f.HasFlag(zh2.FlagEndHeaders) != (i == 3) {
			t.Fatalf("fragment %d on stream %d with flags %x", i, f.StreamID, f.Flags)
		}
		if i == 0 {
			if f.Type != zh2.FrameHeaders || !f.HasFlag(zh2.FlagEndStream) {
				t.Fatal("expected trailing HEADERS with END_STREAM")
			}
		} else if f.Type != zh2.FrameContinuation {
			t.Fatalf("fragment %d has type %d", i, f.Type)
		}
		block = append(block, f.Payload...)
	}
	// Two table updates followed by the literal name and the raw value length.
	want := append([]byte{0x3f, 0x80, 1, 0x3f, 0xe1, 31, 0x40, 1, 'y', 0x7f, 0xe0, 0xfe, 3}, value...)
	if !bytes.Equal(block, want) {
		t.Fatal("trailer changed during fragmentation")
	}
	if r, ok := trailer.Observe(); !ok || r != (zh2.Result{Done: true, Released: true, WireWritten: len(want) + 4*9}) {
		t.Fatalf("trailer result %+v, present=%t", r, ok)
	}
	if err := trailer.Return(); err != nil {
		t.Fatal(err)
	}
}

func TestCoreFieldBlockFragments(t *testing.T) {
	late := []zh2.Header{{Name: "x-first", Value: "one"}, {Name: "x-second", Value: "two"}}
	sibling := slices.Concat(requestFields, late)
	var delivered int
	c := rawServer(t, zh2.Options{
		OnHeaders: func(s zh2.StreamRef, h []zh2.Header, end bool) {
			want := requestFields
			if delivered == 1 {
				want = sibling
			}
			if !end || s.ID() != uint32(2*delivered+1) || !slices.Equal(h, want) {
				t.Fatalf("stream %d delivered %v, end=%v", s.ID(), h, end)
			}
			delivered++
		},
	})
	encoder := zh2.NewHpackEncoder(4096)
	encoder.SetHuffman(false)
	send := func(id uint32, fields []zh2.Header, split int) {
		t.Helper()
		block := encoder.Encode(nil, fields)
		if split >= 0 {
			before := delivered
			if err := input(t, c, wire(zh2.FrameHeaders, zh2.FlagEndStream, id, block[:split])); err != nil {
				t.Fatal(err)
			}
			if delivered != before {
				t.Fatal("delivered before END_HEADERS")
			}
			if err := input(t, c, wire(zh2.FrameContinuation, zh2.FlagEndHeaders, id, block[split:])); err != nil {
				t.Fatal(err)
			}
		} else if err := input(t, c, wire(zh2.FrameHeaders, zh2.FlagEndStream|zh2.FlagEndHeaders, id, block)); err != nil {
			t.Fatal(err)
		}
	}
	send(1, requestFields, 1)
	// The first late block queues a reset. The second arrives while it
	// is pending, with all its bytes in the final CONTINUATION.
	send(1, late[:1], -1)
	send(1, late[1:], 0)
	// Overwrite the frame buffer before stream 3 indexes both fields.
	if err := input(t, c, wire(0xff, 0, 0, make([]byte, 128))); err != nil {
		t.Fatal(err)
	}
	send(3, sibling, -1)
	frames := outputs(t, c)
	if delivered != 2 || len(frames) != 1 || frames[0].Type != zh2.FrameRSTStream || frames[0].StreamID != 1 {
		t.Fatalf("delivered %d requests, output %v", delivered, frames)
	}
}

func TestCoreCompressedBlockLimit(t *testing.T) {
	// Index zero makes the decoder fail if reached. Priority and padding
	// do not count toward the compressed limit, even in a single frame.
	for _, size := range []int{64, 65} {
		for _, first := range []int{size, 0, 32} {
			c := rawServer(t, zh2.Options{HeaderBytes: 64, HeaderBlockBytes: 64})
			block := make([]byte, size)
			block[0] = 0x80
			flags := uint8(zh2.FlagPadded | zh2.FlagPriority)
			if first == size {
				flags |= zh2.FlagEndHeaders
			}
			payload := slices.Concat([]byte{1, 0, 0, 0, 0, 0}, block[:first], []byte{0})
			p := wire(zh2.FrameHeaders, flags, 1, payload)
			if first != size {
				p = append(p, wire(zh2.FrameContinuation, zh2.FlagEndHeaders, 1, block[first:])...)
			}
			want := zh2.ErrHpackIndexZero
			if size > 64 {
				want = zh2.ErrCapacity
			}
			if n, err := c.Input(p, 2); n != len(p) || err != want {
				t.Fatalf("size %d, first %d: got (%d, %v), want (%d, %v)", size, first, n, err, len(p), want)
			}
		}
	}
}

// A long section followed by a short one must leave only the current
// fields available to each callback, including on a reused connection.
func TestCoreReuseFieldSections(t *testing.T) {
	var checked, delivered int
	var want []zh2.Header
	check := func(h []zh2.Header) {
		t.Helper()
		if !slices.Equal(h, want) || cap(h) != len(h) {
			t.Fatalf("received %v with capacity %d, want %v", h, cap(h), want)
		}
	}
	c := rawServer(t, zh2.Options{
		HeaderFields: 32,
		Check: func(e zh2.Event) error {
			if e.Frontier == zh2.ReceiveHeadersFrontier {
				check(e.Headers)
				checked++
			}
			return nil
		},
		OnHeaders: func(_ zh2.StreamRef, h []zh2.Header, _ bool) {
			check(h)
			delivered++
		},
	})
	send := func(id uint32, fields []zh2.Header) {
		t.Helper()
		want = fields
		if err := input(t, c, fieldsWire(id, zh2.FlagEndHeaders|zh2.FlagEndStream, fields)); err != nil {
			t.Fatal(err)
		}
	}
	send(1, append(slices.Clone(requestFields), zh2.Header{Name: "x-id", Value: "first"}))
	send(3, requestFields)
	// Leave an unsent PING acknowledgment in the old control queue.
	if err := input(t, c, wire(zh2.FramePing, 0, 0, []byte("previous"))); err != nil {
		t.Fatal(err)
	}
	c.Abort(zh2.ErrClosed)
	if err := c.Reuse(zh2.ServerRole); err != nil {
		t.Fatal(err)
	}
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	if err := input(t, c, append([]byte(zh2.ClientPreface), wire(zh2.FrameSettings, 0, 0, nil)...)); err != nil {
		t.Fatal(err)
	}
	if out := outputs(t, c); len(out) != 2 || out[0].Type != zh2.FrameSettings || out[1].Type != zh2.FrameSettings || !out[1].HasFlag(zh2.FlagACK) {
		t.Fatalf("unexpected controls after reuse %v", out)
	}
	send(1, requestFields)
	if checked != 3 || delivered != 3 {
		t.Fatalf("checked %d sections, delivered %d", checked, delivered)
	}
}
