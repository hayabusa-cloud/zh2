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

func healthSite(next route.Handler) route.Handler {
	return func(s zh2.StreamRef, target route.Target, end bool) {
		if site, _ := target.Authority(); site == "example.test" {
			next(s, target, end)
		}
	}
}

func BenchmarkOpeningHandlers(b *testing.B) {
	stream, fields := openRequest(b)
	var hits int
	serve := func(s zh2.StreamRef, target route.Target, end bool) {
		if s == stream && !end && target.Method() == "GET" && target.RawPath() == "/healthz?live" {
			hits++
		}
	}
	direct := func(s zh2.StreamRef, fields []zh2.Header, end bool) {
		if s.Connection().Role() == zh2.ServerRole {
			if target, ok := route.Opening(fields); ok {
				if site, _ := target.Authority(); site == "example.test" {
					serve(s, target, end)
				}
			}
		}
	}
	run := func(b *testing.B, onHeaders func(zh2.StreamRef, []zh2.Header, bool)) {
		hits = 0
		b.ReportAllocs()
		for b.Loop() {
			onHeaders(stream, fields, false)
		}
		if hits != b.N {
			b.Fatalf("got %d handler calls, want %d", hits, b.N)
		}
	}
	b.Run("direct", func(b *testing.B) { run(b, direct) })
	b.Run("wrapped", func(b *testing.B) { run(b, route.Apply(serve, healthSite).Wrap(nil)) })
}
