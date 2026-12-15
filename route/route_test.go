// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package route_test

import (
	"fmt"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"

	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zh2/route"
)

type request struct {
	method, scheme, authority, path, protocol string
	form                                      route.Form
	source                                    route.Source
}

func read(t route.Target) request {
	authority, source := t.Authority()
	return request{t.Method(), t.Scheme(), authority, t.RawPath(), t.Protocol(), t.Form(), source}
}

func TestOpening(t *testing.T) {
	for _, want := range []request{
		{"GET", "https", "Example.test:443", "/a%2Fb//../c/?x=1?x=2", "", route.Path, route.PseudoAuthority},
		{"HEAD", "http", "example.test", "/", "", route.Path, route.Host},
		{"OPTIONS", "https", "[::1]:443", "*", "", route.Asterisk, route.PseudoAuthority},
		{"OPTIONS", "https", "example.test", "/*?", "", route.Path, route.PseudoAuthority},
		{"CONNECT", "", "host.test:8443", "", "", route.Connect, route.PseudoAuthority},
		{"CONNECT", "https", "example.test", "/room?42", "chat", route.ExtendedConnect, route.PseudoAuthority},
		{"get", "custom", "", "*", "", route.Path, route.Absent},
		{"GET", "custom", "", "/empty", "", route.Path, route.PseudoAuthority},
	} {
		var fields []zh2.Header
		for _, h := range []zh2.Header{
			{Name: ":method", Value: want.method},
			{Name: ":scheme", Value: want.scheme},
			{Name: ":authority", Value: want.authority},
			{Name: ":path", Value: want.path},
			{Name: ":protocol", Value: want.protocol},
		} {
			if h.Name == ":authority" {
				if want.source != route.PseudoAuthority {
					continue
				}
			} else if h.Value == "" {
				continue
			}
			fields = append(fields, h)
		}
		n := len(fields)
		fields = append(fields, zh2.Header{Name: "accept", Value: "*/*"})
		if want.source == route.Host {
			// Ordinary fields are independent of the bounded pseudo-field prefix.
			for range 300 {
				fields = append(fields, zh2.Header{Name: "x-test", Value: "x"})
			}
			fields = append(fields, zh2.Header{Name: "host", Value: want.authority})
		} else if want.authority == "Example.test:443" {
			fields = append(fields, zh2.Header{Name: "host", Value: "example.test"})
		}
		var check func(int)
		check = func(i int) {
			if i < n {
				for j := i; j < n; j++ {
					fields[i], fields[j] = fields[j], fields[i]
					check(i + 1)
					fields[i], fields[j] = fields[j], fields[i]
				}
				return
			}
			for _, block := range [][]zh2.Header{fields[:n], fields} {
				if want.source == route.Host && len(block) == n {
					continue
				}
				target, ok := route.Opening(block)
				if got := read(target); !ok || got != want {
					t.Fatalf("fields %v: got %+v, %t, want %+v", block, got, ok, want)
				}
			}
		}
		check(0)
	}
}

func TestTrailers(t *testing.T) {
	for _, fields := range [][]zh2.Header{nil, {{Name: "server-timing", Value: "db;dur=2"}}} {
		target, ok := route.Opening(fields)
		if ok || read(target) != (request{}) {
			t.Fatalf("trailers projected as %+v", read(target))
		}
	}
}

func TestOpeningAllocations(t *testing.T) {
	fields := []zh2.Header{
		{Name: ":scheme", Value: "https"}, {Name: ":path", Value: "/healthz?ready"},
		{Name: ":method", Value: "HEAD"}, {Name: "host", Value: "example.test"},
	}
	var got request
	check := func() {
		target, ok := route.Opening(fields)
		if !ok {
			panic("missing request")
		}
		got = read(target)
	}
	checkAllocations(t, check)
	if got.source != route.Host {
		t.Fatalf("reused projection %+v", got)
	}
}

func TestHandlerAllocations(t *testing.T) {
	stream, fields := openRequest(t)
	var calls int
	serve := func(s zh2.StreamRef, target route.Target, end bool) {
		if s != stream || end || target.Method() != "GET" || &target.Fields()[0] != &fields[0] {
			panic("changed request")
		}
		calls++
	}
	h := route.Apply(serve, healthSite).Wrap(nil)
	checkAllocations(t, func() { h(stream, fields, false) })
	if calls == 0 {
		t.Fatal("missing handler call")
	}
	route.Apply(serve).Wrap(nil)(stream, nil, true) // Empty trailers, no observer.
}

func checkAllocations(t *testing.T, check func()) {
	t.Helper()
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	check()
	runtime.ReadMemStats(&after)
	if n := after.Mallocs - before.Mallocs; n != 0 {
		t.Fatalf("first call allocated %d times", n)
	}
	if n := testing.AllocsPerRun(1000, check); n != 0 {
		t.Fatalf("repeated call allocated %v times", n)
	}
}

func ExampleOpening() {
	// Inside OnHeaders on a server connection.
	fields := []zh2.Header{
		{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "https"},
		{Name: ":authority", Value: "example.test"}, {Name: ":path", Value: "/healthz?ready"},
	}
	target, ok := route.Opening(fields)
	if !ok || target.Form() != route.Path {
		return
	}
	host, _ := target.Authority()
	path, query, _ := strings.Cut(target.RawPath(), "?")
	fmt.Println(host, target.Method(), path, query)
	// Output: example.test GET /healthz ready
}
