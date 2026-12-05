// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"bytes"
	"testing"

	"code.hybscloud.com/zh2"
)

func TestHuffmanRoundTrip(t *testing.T) {
	inputs := []string{
		"",
		"a",
		"www.example.com",
		"no-cache",
		"custom-key",
		"custom-value",
		"/sample/path",
		"Mon, 21 Oct 2013 20:13:21 GMT",
	}
	for _, s := range inputs {
		src := []byte(s)
		encoded := zh2.HuffmanEncode(nil, src)
		decoded, err := zh2.HuffmanDecode(nil, encoded)
		if err != nil {
			t.Fatalf("decode(%q): %v", s, err)
		}
		if !bytes.Equal(decoded, src) {
			t.Fatalf("decode(%q): got %q", s, decoded)
		}
	}
}

func TestHuffmanEncodedLen(t *testing.T) {
	src := []byte("www.example.com")
	encLen := zh2.HuffmanEncodedLen(src)
	encoded := zh2.HuffmanEncode(nil, src)
	if encLen != len(encoded) {
		t.Fatalf("HuffmanEncodedLen=%d, actual=%d", encLen, len(encoded))
	}
}

func TestHuffmanAllBytes(t *testing.T) {
	// Ensure every single byte 0-255 can round-trip.
	for b := 0; b < 256; b++ {
		src := []byte{byte(b)}
		encoded := zh2.HuffmanEncode(nil, src)
		decoded, err := zh2.HuffmanDecode(nil, encoded)
		if err != nil {
			t.Fatalf("byte %d: decode error: %v", b, err)
		}
		if len(decoded) != 1 || decoded[0] != byte(b) {
			t.Fatalf("byte %d: got %v", b, decoded)
		}
	}
}

func TestHuffmanEmpty(t *testing.T) {
	encoded := zh2.HuffmanEncode(nil, nil)
	if len(encoded) != 0 {
		t.Fatalf("expected empty, got %d bytes", len(encoded))
	}
	decoded, err := zh2.HuffmanDecode(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != 0 {
		t.Fatal("expected empty decode")
	}
}

func TestHuffmanBadPadding(t *testing.T) {
	// A single byte of 0x00 is invalid padding (not all 1s).
	_, err := zh2.HuffmanDecode(nil, []byte{0x00})
	if err == nil {
		t.Fatal("expected padding error")
	}
}
