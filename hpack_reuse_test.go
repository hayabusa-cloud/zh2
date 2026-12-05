// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"fmt"
	"testing"

	"code.hybscloud.com/zh2"
)

func TestHpackReusesCommonHeaderValues(t *testing.T) {
	for _, h := range []zh2.Header{
		{Name: ":authority", Value: "example.test"},
		{Name: "content-type", Value: "application/json"},
		{Name: "x-custom", Value: "value"},
	} {
		t.Run(h.Name, func(t *testing.T) {
			enc := zh2.NewHpackEncoder(4096)
			dec := zh2.NewHpackDecoder(4096, func(got zh2.Header) {
				if got != h {
					t.Fatalf("decoded %+v, want %+v", got, h)
				}
			})
			var buf [256]byte
			fields := []zh2.Header{h}
			for i := range 3 {
				encoded := enc.Encode(buf[:0], fields)
				if i > 0 && (len(encoded) != 1 || encoded[0] != 0xbe) {
					t.Fatalf("repeated field did not reuse dynamic index 62: %x", encoded)
				}
				if err := dec.Decode(encoded); err != nil {
					t.Fatal(err)
				}
			}
			enc.SetMaxTableSize(0)
			if err := dec.Decode(enc.Encode(buf[:0], fields)); err != nil {
				t.Fatal(err)
			}
			if encoded := enc.Encode(buf[:0], fields); len(encoded) == 1 {
				t.Fatal("evicted field still indexed")
			}
		})
	}
}

// BenchmarkHpackFieldReuse separates exact static/dynamic hits from a rotating
// field workload that exceeds table capacity. Construction and warmup are cold.
func BenchmarkHpackFieldReuse(b *testing.B) {
	for _, name := range []string{"static-exact", "static-name", "dynamic-name", "rotating-values"} {
		b.Run(name, func(b *testing.B) {
			enc := zh2.NewHpackEncoder(4096)
			fields := []zh2.Header{{Name: "content-type", Value: "application/json"}}
			switch name {
			case "static-exact":
				fields[0] = zh2.Header{Name: ":method", Value: "GET"}
			case "dynamic-name":
				fields[0].Name = "x-format"
			}
			var values [128]string
			for i := range values {
				values[i] = fmt.Sprintf("application/x-measurement-%03d", i)
			}
			var buf [256]byte
			for i := range 128 {
				if name == "rotating-values" {
					fields[0].Value = values[i]
				}
				enc.Encode(buf[:0], fields)
			}
			b.ReportAllocs()
			bytes, n := 0, 0
			for b.Loop() {
				if name == "rotating-values" {
					fields[0].Value = values[n%len(values)]
				}
				bytes += len(enc.Encode(buf[:0], fields))
				n++
			}
			b.ReportMetric(float64(bytes)/float64(n), "wire-B/op")
		})
	}
}
