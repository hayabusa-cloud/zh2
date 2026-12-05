// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"testing"

	"code.hybscloud.com/zh2"
)

func BenchmarkParseFrame(b *testing.B) {
	buf := make([]byte, 9+100)
	zh2.EncodeFrame(buf, zh2.FrameData, zh2.FlagEndStream, 1, make([]byte, 100))
	b.SetBytes(int64(len(buf)))
	b.ResetTimer()
	for range b.N {
		zh2.ParseFrame(buf)
	}
}

func BenchmarkEncodeFrame(b *testing.B) {
	dst := make([]byte, 9+100)
	payload := make([]byte, 100)
	b.SetBytes(int64(len(dst)))
	b.ResetTimer()
	for range b.N {
		zh2.EncodeFrame(dst, zh2.FrameData, zh2.FlagEndStream, 1, payload)
	}
}

func BenchmarkHpackEncodeSmall(b *testing.B) {
	enc := zh2.NewHpackEncoder(4096)
	headers := []zh2.Header{
		{Name: ":method", Value: "GET"},
		{Name: ":path", Value: "/"},
		{Name: ":scheme", Value: "https"},
		{Name: ":authority", Value: "example.com"},
	}
	buf := make([]byte, 0, 256)
	b.ResetTimer()
	for range b.N {
		buf = buf[:0]
		enc.Encode(buf, headers)
	}
}

func BenchmarkHpackEncodeLarge(b *testing.B) {
	enc := zh2.NewHpackEncoder(4096)
	headers := []zh2.Header{
		{Name: ":method", Value: "GET"},
		{Name: ":path", Value: "/api/v1/users/12345/profile"},
		{Name: ":scheme", Value: "https"},
		{Name: ":authority", Value: "api.example.com"},
		{Name: "accept", Value: "application/json"},
		{Name: "accept-encoding", Value: "gzip, deflate, br"},
		{Name: "accept-language", Value: "en-US,en;q=0.9"},
		{Name: "authorization", Value: "Bearer eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9"},
		{Name: "cache-control", Value: "no-cache"},
		{Name: "user-agent", Value: "Mozilla/5.0"},
	}
	buf := make([]byte, 0, 1024)
	b.ResetTimer()
	for range b.N {
		buf = buf[:0]
		enc.Encode(buf, headers)
	}
}

func BenchmarkHpackDecodeSmall(b *testing.B) {
	enc := zh2.NewHpackEncoder(4096)
	headers := []zh2.Header{
		{Name: ":method", Value: "GET"},
		{Name: ":path", Value: "/"},
		{Name: ":scheme", Value: "https"},
		{Name: ":authority", Value: "example.com"},
	}
	encoded := enc.Encode(nil, headers)

	b.ResetTimer()
	for range b.N {
		dec := zh2.NewHpackDecoder(4096, func(h zh2.Header) {})
		dec.Decode(encoded)
	}
}

func BenchmarkHuffmanEncode(b *testing.B) {
	data := []byte("www.example.com")
	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	for range b.N {
		zh2.HuffmanEncode(nil, data)
	}
}

func BenchmarkHuffmanDecode(b *testing.B) {
	data := []byte("www.example.com")
	encoded := zh2.HuffmanEncode(nil, data)
	dst := make([]byte, 256)
	b.SetBytes(int64(len(encoded)))
	b.ResetTimer()
	for range b.N {
		zh2.HuffmanDecode(dst, encoded)
	}
}

func BenchmarkFlowWindowConsume(b *testing.B) {
	w := zh2.NewFlowWindow(0x7FFFFFFF)
	b.ResetTimer()
	for range b.N {
		w.Consume(1)
		w.Update(1)
	}
}

func BenchmarkStreamStateTransition(b *testing.B) {
	b.ResetTimer()
	for range b.N {
		s := zh2.Stream{State: zh2.StreamIdle}
		s.RecvHeaders(false)
		s.RecvEndStream()
	}
}
