// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package route_test

import (
	"strings"
	"testing"

	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zh2/route"
)

// Compare two ways of selecting the same health resource on one site.
// The direct callback reads only the fields this service uses.
func direct(fields []zh2.Header) bool {
	var method, scheme, authority, path string
	var explicit bool
	for _, h := range fields {
		switch h.Name {
		case ":method":
			method = h.Value
		case ":scheme":
			scheme = h.Value
		case ":authority":
			authority, explicit = h.Value, true
		case ":path":
			path = h.Value
		case "host":
			if !explicit {
				authority = h.Value
			}
			return health(method, scheme, authority, path)
		default:
			if explicit {
				return health(method, scheme, authority, path)
			}
		}
	}
	return health(method, scheme, authority, path)
}

func projected(fields []zh2.Header) bool {
	t, ok := route.Opening(fields)
	if !ok {
		return false
	}
	a, _ := t.Authority()
	return health(t.Method(), t.Scheme(), a, t.RawPath())
}

func health(method, scheme, authority, raw string) bool {
	path, _, _ := strings.Cut(raw, "?")
	return scheme == "https" && authority == "example.test" && path == "/healthz" &&
		(method == "GET" || method == "HEAD")
}

func BenchmarkOpening(b *testing.B) {
	for _, tc := range []struct {
		name   string
		fields []zh2.Header
		want   bool
	}{
		{"hit", []zh2.Header{
			{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "https"},
			{Name: ":authority", Value: "example.test"}, {Name: ":path", Value: "/healthz?live"},
			{Name: "accept", Value: "*/*"},
		}, true},
		{"miss", []zh2.Header{
			{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "https"},
			{Name: ":authority", Value: "example.test"}, {Name: ":path", Value: "/healthz%2Fready"},
		}, false},
		{"host", []zh2.Header{
			{Name: ":method", Value: "HEAD"}, {Name: ":scheme", Value: "https"},
			{Name: ":path", Value: "/healthz"}, {Name: "accept", Value: "*/*"},
			{Name: "host", Value: "example.test"},
		}, true},
	} {
		b.Run(tc.name+"/direct", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if direct(tc.fields) != tc.want {
					b.Fatal("unexpected selection")
				}
			}
		})
		b.Run(tc.name+"/opening", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if projected(tc.fields) != tc.want {
					b.Fatal("unexpected selection")
				}
			}
		})
	}
}
