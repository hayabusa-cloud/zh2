// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"testing"

	"code.hybscloud.com/zh2"
)

func TestFieldBlockSingleHeaders(t *testing.T) {
	enc := zh2.NewHpackEncoder(4096)
	fragment := enc.Encode(nil, []zh2.Header{
		{":method", "GET"},
		{":path", "/"},
	})

	dec := zh2.NewHpackDecoder(4096, nil)
	var asm zh2.FieldBlockAssembler

	if err := asm.Begin(1, zh2.HeadersInitial, false, fragment, true); err != nil {
		t.Fatal(err)
	}
	if asm.IsOpen() {
		t.Fatal("should not be open after END_HEADERS")
	}

	kind, headers, endStream, err := asm.Complete(dec)
	if err != nil {
		t.Fatal(err)
	}
	if kind != zh2.HeadersInitial {
		t.Fatalf("kind=%d", kind)
	}
	if endStream {
		t.Fatal("unexpected endStream")
	}
	if len(headers) != 2 {
		t.Fatalf("headers=%d", len(headers))
	}
	if headers[0].Name != ":method" || headers[0].Value != "GET" {
		t.Fatalf("header[0]=%v", headers[0])
	}
}

func TestFieldBlockWithContinuation(t *testing.T) {
	enc := zh2.NewHpackEncoder(4096)
	full := enc.Encode(nil, []zh2.Header{
		{":method", "POST"},
		{":path", "/submit"},
		{"content-type", "application/json"},
	})

	// Split into two fragments
	mid := len(full) / 2
	frag1 := full[:mid]
	frag2 := full[mid:]

	dec := zh2.NewHpackDecoder(4096, nil)
	var asm zh2.FieldBlockAssembler

	if err := asm.Begin(3, zh2.HeadersInitial, true, frag1, false); err != nil {
		t.Fatal(err)
	}
	if !asm.IsOpen() {
		t.Fatal("should be open")
	}

	if err := asm.Continue(3, frag2, true); err != nil {
		t.Fatal(err)
	}
	if asm.IsOpen() {
		t.Fatal("should be closed after END_HEADERS")
	}

	kind, headers, endStream, err := asm.Complete(dec)
	if err != nil {
		t.Fatal(err)
	}
	if kind != zh2.HeadersInitial || !endStream {
		t.Fatalf("kind=%d endStream=%v", kind, endStream)
	}
	if len(headers) != 3 {
		t.Fatalf("headers=%d", len(headers))
	}
}

func TestFieldBlockInterleave(t *testing.T) {
	var asm zh2.FieldBlockAssembler
	if err := asm.Begin(1, zh2.HeadersInitial, false, []byte{0x82}, false); err != nil {
		t.Fatal(err)
	}

	err := asm.Continue(3, []byte{0x84}, true)
	if err == nil {
		t.Fatal("expected interleave error")
	}
}

func TestFieldBlockNotOpen(t *testing.T) {
	var asm zh2.FieldBlockAssembler
	err := asm.Continue(1, []byte{0x82}, true)
	if err == nil {
		t.Fatal("expected not-open error")
	}
}

func TestFieldBlockAlreadyOpen(t *testing.T) {
	var asm zh2.FieldBlockAssembler
	if err := asm.Begin(1, zh2.HeadersInitial, false, nil, false); err != nil {
		t.Fatal(err)
	}
	err := asm.Begin(1, zh2.HeadersInitial, false, nil, true)
	if err == nil {
		t.Fatal("expected already-open error")
	}
}

func TestFieldBlockCompleteWhileOpen(t *testing.T) {
	var asm zh2.FieldBlockAssembler
	if err := asm.Begin(1, zh2.HeadersInitial, false, nil, false); err != nil {
		t.Fatal(err)
	}
	dec := zh2.NewHpackDecoder(4096, nil)
	_, _, _, err := asm.Complete(dec)
	if err == nil {
		t.Fatal("expected error completing while open")
	}
}

func TestFieldBlockTrailers(t *testing.T) {
	enc := zh2.NewHpackEncoder(4096)
	fragment := enc.Encode(nil, []zh2.Header{
		{"grpc-status", "0"},
	})

	dec := zh2.NewHpackDecoder(4096, nil)
	var asm zh2.FieldBlockAssembler

	if err := asm.Begin(1, zh2.HeadersTrailers, true, fragment, true); err != nil {
		t.Fatal(err)
	}

	kind, headers, endStream, err := asm.Complete(dec)
	if err != nil {
		t.Fatal(err)
	}
	if kind != zh2.HeadersTrailers {
		t.Fatalf("kind=%d, want Trailers", kind)
	}
	if !endStream {
		t.Fatal("expected endStream for trailers")
	}
	if len(headers) != 1 || headers[0].Name != "grpc-status" {
		t.Fatalf("headers=%v", headers)
	}
}

func TestFieldBlockMultipleContinuations(t *testing.T) {
	enc := zh2.NewHpackEncoder(4096)
	full := enc.Encode(nil, []zh2.Header{
		{":method", "GET"},
		{":path", "/long/path/here"},
		{"accept", "text/html"},
		{"user-agent", "zh2-test"},
	})

	// Split into 3 fragments
	third := len(full) / 3
	frag1 := full[:third]
	frag2 := full[third : 2*third]
	frag3 := full[2*third:]

	dec := zh2.NewHpackDecoder(4096, nil)
	var asm zh2.FieldBlockAssembler

	if err := asm.Begin(5, zh2.HeadersInitial, false, frag1, false); err != nil {
		t.Fatal(err)
	}
	if err := asm.Continue(5, frag2, false); err != nil {
		t.Fatal(err)
	}
	if err := asm.Continue(5, frag3, true); err != nil {
		t.Fatal(err)
	}

	_, headers, _, err := asm.Complete(dec)
	if err != nil {
		t.Fatal(err)
	}
	if len(headers) != 4 {
		t.Fatalf("headers=%d, want 4", len(headers))
	}
}

func TestFieldBlockReuse(t *testing.T) {
	enc := zh2.NewHpackEncoder(4096)
	dec := zh2.NewHpackDecoder(4096, nil)
	var asm zh2.FieldBlockAssembler

	// First block
	frag := enc.Encode(nil, []zh2.Header{{":method", "GET"}})
	if err := asm.Begin(1, zh2.HeadersInitial, false, frag, true); err != nil {
		t.Fatal(err)
	}
	_, h1, _, err := asm.Complete(dec)
	if err != nil {
		t.Fatal(err)
	}
	if len(h1) != 1 {
		t.Fatal("first block failed")
	}

	// Second block on same assembler
	frag2 := enc.Encode(nil, []zh2.Header{{":method", "POST"}})
	if err := asm.Begin(3, zh2.HeadersInitial, true, frag2, true); err != nil {
		t.Fatal(err)
	}
	_, h2, _, err := asm.Complete(dec)
	if err != nil {
		t.Fatal(err)
	}
	if len(h2) != 1 || h2[0].Value != "POST" {
		t.Fatalf("second block: %v", h2)
	}
}
