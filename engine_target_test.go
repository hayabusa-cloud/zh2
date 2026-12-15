// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"net/netip"
	"slices"
	"strings"
	"testing"

	"code.hybscloud.com/zh2"
)

func TestRequestAuthorityByRole(t *testing.T) {
	for _, tc := range []struct {
		name, scheme string
		authority    []zh2.Header
		send, recv   bool
	}{
		{"host only", "http", []zh2.Header{{Name: "host", Value: "example.test"}}, false, true},
		{"known authority", "http", []zh2.Header{{Name: ":authority", Value: "example.test"}}, true, true},
		{"conflicting second host", "http", []zh2.Header{{Name: ":authority", Value: "example.test"}, {Name: "host", Value: "EXAMPLE.TEST:80"}, {Name: "host", Value: "other.test"}}, false, false},
		{"empty pseudo with host", "http", []zh2.Header{{Name: ":authority"}, {Name: "host", Value: "example.test"}}, false, false},
		{"empty scheme", "", nil, false, false},
		{"invalid scheme prefix", "3http", nil, false, false},
		{"invalid scheme suffix", "x_bad", nil, false, false},
		{"extension scheme", "x+v2.test-1", nil, true, true},
		{"scheme without authority", "urn", nil, true, true},
		{"empty pseudo without authority", "urn", []zh2.Header{{Name: ":authority"}}, false, true},
		{"empty Host without authority", "urn", []zh2.Header{{Name: "host"}}, true, true},
		{"later nonempty Host without authority", "urn", []zh2.Header{{Name: "host"}, {Name: "host", Value: "example.test"}}, false, false},
		{"malformed authority without Host", "coap", []zh2.Header{{Name: ":authority", Value: "sensor.test:abc"}}, false, false},
		{"CoAP authority without Host", "CoAP", []zh2.Header{{Name: ":authority", Value: "a%62.test:05683"}}, true, true},
		{"CoAP default", "CoAP", []zh2.Header{{Name: ":authority", Value: "a%62.test:05683"}, {Name: "host", Value: "AB.test"}}, true, true},
		{"secure CoAP default", "coaps", []zh2.Header{{Name: ":authority", Value: "example.test"}, {Name: "host", Value: "example.test:5684"}}, true, true},
		{"WebSocket default", "ws", []zh2.Header{{Name: ":authority", Value: "example.test"}, {Name: "host", Value: "example.test:80"}}, true, true},
		{"secure WebSocket default", "wss", []zh2.Header{{Name: ":authority", Value: "example.test"}, {Name: "host", Value: "example.test:443"}}, true, true},
		{"extension explicit port", "example", []zh2.Header{{Name: ":authority", Value: "node.test:070000"}, {Name: "host", Value: "NODE.TEST:70000"}}, true, true},
		{"extension omitted port", "example", []zh2.Header{{Name: ":authority", Value: "node.test:"}, {Name: "host", Value: "node.test"}}, true, true},
		{"extension explicit zero", "example", []zh2.Header{{Name: ":authority", Value: "node.test:0"}, {Name: "host", Value: "node.test"}}, false, false},
		{"extension host conflict", "coap", []zh2.Header{{Name: ":authority", Value: "alpha.test"}, {Name: "host", Value: "alpha.test:5683"}, {Name: "host", Value: "beta.test"}}, false, false},
		{"extension port conflict", "coaps", []zh2.Header{{Name: ":authority", Value: "node.test"}, {Name: "host", Value: "node.test:5683"}}, false, false},
		{"extension empty Host", "example", []zh2.Header{{Name: ":authority", Value: "node.test"}, {Name: "host"}}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fields := append([]zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: tc.scheme}, {Name: ":path", Value: "/"}}, tc.authority...)
			client := core(t, zh2.ClientRole, zh2.Options{})
			_, _, err := client.Request(fields, true)
			if tc.send && err != nil || !tc.send && err != zh2.ErrHeaders {
				t.Fatalf("direct admission=%v", err)
			}
			if !tc.send {
				if s, _, err := client.Request(requestFields, true); err != nil || s.ID() != 1 {
					t.Fatalf("stream after refusal=%d, %v", s.ID(), err)
				}
			}
			var delivered bool
			server := rawServer(t, zh2.Options{OnHeaders: func(zh2.StreamRef, []zh2.Header, bool) { delivered = true }})
			if err := input(t, server, fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, fields)); err != nil || delivered != tc.recv {
				t.Fatalf("peer delivery=%t, err=%v", delivered, err)
			}
		})
	}
}

func TestExtendedConnectCoAPAuthority(t *testing.T) {
	var delivered int
	server := core(t, zh2.ServerRole, zh2.Options{EnableConnect: true,
		OnHeaders: func(zh2.StreamRef, []zh2.Header, bool) { delivered++ }})
	client := core(t, zh2.ClientRole, zh2.Options{})
	pump(t, client, server, 65535)
	fields := []zh2.Header{{Name: ":method", Value: "CONNECT"}, {Name: ":protocol", Value: "test"},
		{Name: ":scheme", Value: "coap"}, {Name: ":authority", Value: "sensor.test"},
		{Name: ":path", Value: "/room"}, {Name: "host", Value: "sensor.test:5684"}}
	if _, _, err := client.Request(fields, false); err != zh2.ErrHeaders {
		t.Fatalf("other port admitted: %v", err)
	}
	fields[len(fields)-1].Value = "SENSOR.TEST:5683"
	s, ticket, err := client.Request(fields, false)
	if err != nil || s.ID() != 1 {
		t.Fatalf("normalized destination: stream=%d err=%v", s.ID(), err)
	}
	pump(t, client, server, 65535)
	if delivered != 1 || ticket.Return() != nil {
		t.Fatalf("delivered %d extended requests", delivered)
	}
}

func TestOrdinaryConnectDestination(t *testing.T) {
	client := core(t, zh2.ClientRole, zh2.Options{})
	var delivered bool
	server := rawServer(t, zh2.Options{OnHeaders: func(zh2.StreamRef, []zh2.Header, bool) { delivered = true }})
	id := uint32(1)
	for _, tc := range []struct {
		valid   bool
		targets []string
	}{
		{false, []string{"example.test", "example.test:", ":80", "example.test:+80", "example.test:0", "example.test:65536", "example.test:https", "user@host:80", "a/b:80", "x%zz:80", "::1:443", "[127.0.0.1]:80", "[broken]:443", "[v.abc]:443", "[v1.]:443"}},
		{true, []string{"example.test:443", "example.test:00080", "127.0.0.1:1", "[2001:db8::1]:65535", "a%62:443", "[vF.a:b]:443"}},
	} {
		for _, target := range tc.targets {
			fields := []zh2.Header{{Name: ":method", Value: "CONNECT"}, {Name: ":authority", Value: target}}
			_, _, err := client.Request(fields, false)
			if tc.valid && err != nil || !tc.valid && err != zh2.ErrHeaders {
				t.Fatalf("client CONNECT %q: %v", target, err)
			}
			delivered = false
			if err := input(t, server, fieldsWire(id, zh2.FlagEndHeaders, fields)); err != nil || delivered != tc.valid {
				t.Fatalf("peer CONNECT %q delivered=%t, err=%v", target, delivered, err)
			}
			outputs(t, server)
			id += 2
		}
	}
}

func TestDisabledConnectRefusalOrder(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{})
	method := zh2.Header{Name: ":method", Value: "CONNECT"}
	protocol := zh2.Header{Name: ":protocol", Value: "chat"}
	malformed := [][]zh2.Header{
		{{Name: ":status", Value: "200"}, method, protocol},
		{method, {Name: "x-test", Value: "late"}, protocol},
		{{Name: ":method", Value: "GET"}, method, protocol},
		{method, {Name: ":protocol"}, protocol},
	}
	for _, fields := range malformed {
		if _, _, err := c.Request(fields, false); err != zh2.ErrConnectNotEnabled {
			t.Fatalf("disabled %v returned %v", fields, err)
		}
	}
	settings := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsEnableConnectProtocol, Value: 1}})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, settings)); err != nil {
		t.Fatal(err)
	}
	for _, fields := range malformed {
		if _, _, err := c.Request(fields, false); err != zh2.ErrHeaders {
			t.Fatalf("enabled %v returned %v", fields, err)
		}
	}
	fields := []zh2.Header{protocol, {Name: ":path", Value: "/chat"}, {Name: ":scheme", Value: "https"},
		{Name: ":authority", Value: "example.test"}, method}
	s, ticket, err := c.Request(fields, false)
	if err != nil || s.ID() != 1 {
		t.Fatalf("first admission on %d returned %v", s.ID(), err)
	}
	if err := s.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	if err := ticket.Return(); err != nil {
		t.Fatal(err)
	}
}

func TestRequestHostConflictPreservesCompression(t *testing.T) {
	var delivered int
	server := rawServer(t, zh2.Options{
		OnHeaders: func(s zh2.StreamRef, fields []zh2.Header, end bool) {
			delivered++
			if s.ID() != 3 || !end || len(fields) != 7 || fields[3].Value != "example.test" {
				t.Fatalf("unexpected delivery on %d: %v", s.ID(), fields)
			}
		},
	})
	encoder := zh2.NewHpackEncoder(4096)
	fields := []zh2.Header{
		{Name: ":path", Value: "/items?sort=name"}, {Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "https"},
		{Name: "host", Value: "example.test"}, {Name: "content-length", Value: "0"},
		{Name: "x-client", Value: "alpha"}, {Name: "host", Value: "other.test"},
	}
	send := func(id uint32) {
		t.Helper()
		block := encoder.Encode(nil, fields)
		if err := input(t, server, wire(zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, id, block)); err != nil {
			t.Fatal(err)
		}
	}
	send(1)
	frames := outputs(t, server)
	if delivered != 0 || len(frames) != 1 || frames[0].Type != zh2.FrameRSTStream || frames[0].StreamID != 1 {
		t.Fatalf("conflicting Host delivered %d times, frames %v", delivered, frames)
	}
	if code, err := zh2.ParseRSTStream(frames[0]); err != nil || code != zh2.ErrCodeProtocolError {
		t.Fatalf("reset code=%v err=%v", code, err)
	}
	// The next opening references dynamic entries from the rejected block.
	fields[6].Value = "EXAMPLE.TEST:443"
	send(3)
	if delivered != 1 {
		t.Fatalf("delivered %d requests", delivered)
	}
}

func TestFieldValueBytes(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{})
	fields := append(slices.Clone(requestFields), zh2.Header{Name: "x-note"})
	for index, size := range []int{7, 15, 16, 17, 4096} {
		body := strings.Repeat("a", size-1)
		for _, value := range []string{" " + body, body + "\t", "\x00" + body, body + "\r", body[:3] + "\n" + body[3:]} {
			fields[len(fields)-1].Value = value
			if _, _, err := c.Request(fields, true); err != zh2.ErrHeaders {
				t.Fatalf("accepted invalid %d-byte field: %v", size, err)
			}
		}
		fields[len(fields)-1].Value = body[:1] + "\t\xff" + body[2:]
		if s, _, err := c.Request(fields, true); err != nil || s.ID() != uint32(2*index+1) {
			t.Fatalf("valid %d-byte field: stream=%d err=%v", size, s.ID(), err)
		}
	}
}

func TestContentLengthAdmission(t *testing.T) {
	client := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t)})
	fields := append([]zh2.Header(nil), requestFields...)
	fields = append(fields, zh2.Header{Name: "content-length"})
	for _, value := range []string{"", "+0", "9223372036854775808"} {
		fields[len(fields)-1].Value = value
		if _, _, err := client.Request(fields, false); err != zh2.ErrHeaders {
			t.Fatalf("request length %q returned %v", value, err)
		}
	}
	fields[len(fields)-1].Value = "0"
	fields = append(fields, zh2.Header{Name: "content-length", Value: "1"})
	if _, _, err := client.Request(fields, false); err != zh2.ErrHeaders {
		t.Fatalf("conflicting request lengths returned %v", err)
	}
	fields[len(fields)-1].Value = "00"
	s, _, err := client.Request(fields, true)
	if err != nil || s.ID() != 1 {
		t.Fatalf("request admission on %d returned %v", s.ID(), err)
	}
	var received bool
	server := core(t, zh2.ServerRole, zh2.Options{OnComplete: returning(t), OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
		received = true
		headers := []zh2.Header{{Name: ":status", Value: "200"}, {Name: "content-length", Value: "0"}, {Name: "content-length", Value: "1"}}
		if _, err := s.SendHeaders(headers, false); err != zh2.ErrHeaders {
			t.Fatalf("conflicting response lengths returned %v", err)
		}
		headers[2].Value = "00"
		if _, err := s.SendHeaders(headers, true); err != nil {
			t.Fatal(err)
		}
	}})
	pump(t, client, server, 65535)
	if !received {
		t.Fatal("request with matching lengths was not delivered")
	}
}

func TestConnectIPv6LiteralGrammar(t *testing.T) {
	client := core(t, zh2.ClientRole, zh2.Options{Streams: 1, Commands: 1, Loans: 1, OnComplete: returning(t)})
	fields := []zh2.Header{{Name: ":method", Value: "CONNECT"}, {Name: ":authority"}}
	check := func(addr string) {
		t.Helper()
		fields[1].Value = "[" + addr + "]:443"
		ip, parseErr := netip.ParseAddr(addr)
		want := parseErr == nil && ip.Is6() && ip.Zone() == ""
		s, _, err := client.Request(fields, false)
		if want && err != nil || !want && err != zh2.ErrHeaders {
			t.Fatalf("%q admission=%v, want valid=%t", addr, err, want)
		}
		if want {
			if err := s.Reset(zh2.ErrCodeCancel); err != nil {
				t.Fatal(err)
			}
		}
	}
	for left := range 10 {
		prefix := strings.TrimSuffix(strings.Repeat("1a:", left), ":")
		for right := range 10 {
			suffix := strings.TrimSuffix(strings.Repeat("BEEF:", right), ":")
			for _, separator := range []string{":", "::", ":::"} {
				check(prefix + separator + suffix)
				check(prefix + separator + strings.Repeat("0:", right) + "192.0.2.1")
			}
		}
	}
	for _, addr := range []string{
		"", "::", "::1", "f::1::2", "::12345", "::1g", "fe80::1%en0",
		"::ffff:192.0.2", "::ffff:192.00.2.1", "::ffff:192.0.2.256",
		"::ffff:192.0.2.1.1", "::ffff:192.0.2.1:", "::ffff:192..2.1", "::ffff:192.0.x.1",
	} {
		check(addr)
	}
}

func TestOrdinaryConnectHostAgreement(t *testing.T) {
	for _, tc := range []struct {
		target string
		hosts  []string
		accept bool
	}{
		{"alpha.test:443", []string{"ALPHA.test:00443"}, true},
		{"a%62.test:443", []string{"AB.test:443"}, true},
		{"[2001:db8::1]:443", []string{"[2001:0db8:0:0:0:0:0:1]:443"}, true},
		{"[vF.a:b]:443", []string{"[Vf.A:B]:443"}, true},
		{"[vF.a:b]:443", []string{"[vF.a:c]:443"}, false},
		{"[vG.a:b]:443", nil, false},
		{"[vF.a%3Ab]:443", nil, false},
		{"[vF.a/b]:443", nil, false},
		{"a?b:443", nil, false},
		{"a/b:443", nil, false},
		{"alpha.test:443", []string{"beta.test:443"}, false},
		{"alpha.test:443", []string{"alpha.test:443", "beta.test:443"}, false},
		{"alpha.test:443", []string{"alpha.test:80"}, false},
		{"alpha.test:443", []string{"alpha.test"}, false},
		{"alpha.test:443", []string{""}, false},
		{"a%2Cb:443", []string{"a,b:443"}, false},
		{"[::1]:443", []string{"[::2]:443"}, false},
	} {
		t.Run(tc.target+"/"+strings.Join(tc.hosts, "/"), func(t *testing.T) {
			fields := []zh2.Header{{Name: ":method", Value: "CONNECT"}, {Name: ":authority", Value: tc.target}}
			for _, host := range tc.hosts {
				fields = append(fields, zh2.Header{Name: "host", Value: host})
			}
			opts := zh2.Options{Streams: 1, Commands: 2, Loans: 1}
			client := core(t, zh2.ClientRole, opts)
			s, ticket, err := client.Request(fields, false)
			if tc.accept {
				if err != nil || s.ID() != 1 {
					t.Fatalf("request: stream=%d err=%v", s.ID(), err)
				}
			} else {
				if err != zh2.ErrHeaders || s != (zh2.StreamRef{}) || ticket != (zh2.Ticket{}) {
					t.Fatalf("refused request: stream=%d err=%v", s.ID(), err)
				}
				if s, _, err := client.Request(requestFields, true); err != nil || s.ID() != 1 {
					t.Fatalf("next opening: stream=%d err=%v", s.ID(), err)
				}
			}
			calls := 0
			opts.OnHeaders = func(zh2.StreamRef, []zh2.Header, bool) { calls++ }
			server := rawServer(t, opts)
			if err := input(t, server, fieldsWire(1, zh2.FlagEndHeaders, fields)); err != nil {
				t.Fatal(err)
			}
			frames := outputs(t, server)
			if tc.accept {
				if calls != 1 || len(frames) != 0 {
					t.Fatalf("delivery: calls=%d frames=%v", calls, frames)
				}
			} else if calls != 0 || len(frames) != 1 || frames[0].Type != zh2.FrameRSTStream || frames[0].StreamID != 1 {
				t.Fatalf("refusal: calls=%d frames=%v", calls, frames)
			} else if code, err := zh2.ParseRSTStream(frames[0]); err != nil || code != zh2.ErrCodeProtocolError {
				t.Fatalf("reset code=%v err=%v", code, err)
			}
		})
	}
}

func TestConnectAuthorityAdmissionAllocations(t *testing.T) {
	client := core(t, zh2.ClientRole, zh2.Options{Streams: 1, Commands: 1, Loans: 1, OnComplete: returning(t)})
	for _, pair := range [][2]string{
		{"example.test:443", ""}, {"[2001:db8::1]:443", ""}, {"[broken]:80", ""}, {"[fe80::1%en0]:443", ""},
		{"example.test:443", "other.test:443"}, {"%65xample.test:443", "example.test:443"},
		{"[2001:db8::1]:443", "[2001:0db8:0:0:0:0:0:1]:443"},
	} {
		target, host := pair[0], pair[1]
		fields := []zh2.Header{{Name: ":method", Value: "CONNECT"}, {Name: ":authority", Value: target}}
		if host != "" {
			fields = append(fields, zh2.Header{Name: "host", Value: host})
		}
		if n := testing.AllocsPerRun(100, func() {
			s, _, err := client.Request(fields, false)
			if err == nil {
				if err := s.Reset(zh2.ErrCodeCancel); err != nil {
					t.Fatal(err)
				}
			} else if err != zh2.ErrHeaders {
				t.Fatal(err)
			}
		}); n != 0 {
			t.Fatalf("admission for %q / %q allocated %.1f times", target, host, n)
		}
	}
}

// A malformed :path rejects the stream after decoding the entire field block.
// Two incremental literals cost 34 bytes each. Once the older field is
// evicted, growing the table cannot make it visible to a sibling again.
func TestRejectedTargetTableHistory(t *testing.T) {
	for _, limit := range []byte{67, 68} {
		delivered := false
		c := rawServer(t, zh2.Options{OnHeaders: func(s zh2.StreamRef, fields []zh2.Header, end bool) {
			if s.ID() != 5 || !end || len(fields) != 5 || fields[4] != (zh2.Header{Name: "x", Value: "a"}) {
				t.Fatalf("unexpected delivery on stream %d: %v", s.ID(), fields)
			}
			delivered = true
		}})
		const last = zh2.FlagEndHeaders | zh2.FlagEndStream
		// Both openings send GET http://a/%. Lower the table limit before
		// inserting the second field, so retaining the first costs 68 bytes.
		bad := []byte{0x82, 0x86, 0x01, 1, 'a', 0x04, 2, '/', '%'}
		for i, block := range [][]byte{
			slices.Concat(bad, []byte{0x40, 1, 'x', 1, 'a'}),
			slices.Concat([]byte{0x3f, limit - 31}, bad, []byte{0x40, 1, 'y', 1, 'b'}),
		} {
			id := uint32(2*i + 1)
			if err := input(t, c, wire(zh2.FrameHeaders, last, id, block)); err != nil {
				t.Fatal(err)
			}
			if fs := outputs(t, c); len(fs) != 1 || fs[0].Type != zh2.FrameRSTStream || fs[0].StreamID != id {
				t.Fatalf("expected reset on stream %d, got %v", id, fs)
			}
		}
		// Raise the limit to 128, then use dynamic index 63 for x: a.
		block := []byte{0x3f, 128 - 31, 0x82, 0x86, 0x01, 1, 'a', 0x84, 0xbf}
		err := input(t, c, wire(zh2.FrameHeaders, last, 5, block))
		if limit == 67 && (err != zh2.ErrHpackIndexBounds || delivered) ||
			limit == 68 && (err != nil || !delivered) {
			t.Fatalf("limit %d: delivered=%t err=%v", limit, delivered, err)
		}
	}
}

func TestCoreRequestTargetScheme(t *testing.T) {
	for _, scheme := range []string{"http", "HTTP", "https", "hTtPs"} {
		port, wrongPort := ":80", ":443"
		if strings.EqualFold(scheme, "https") {
			port, wrongPort = wrongPort, port
		}
		for _, extended := range []bool{false, true} {
			profile := "request"
			if extended {
				profile = "connect"
			}
			for _, tc := range []struct {
				name, path, authority, host string
				valid                       bool
			}{
				{"path-query", "/resource?q=x", "example.test", "", true},
				{"escaped-octets", "/%5B%2f%5D?x=%25%3F", "example.test", "", true},
				{"query-delimiters", "//a:@!$&'()*+,;=?a/b??", "example.test", "", true},
				{"incomplete-escape", "/sale/50%", "example.test", "", false},
				{"short-escape", "/sale/50%2", "example.test", "", false},
				{"bad-query-escape", "/sale?off=%2G", "example.test", "", false},
				{"brackets", "/items[1]", "example.test", "", false},
				{"query-brackets", "/items?key[]=1", "example.test", "", false},
				{"query-bar", "/items?x=a|b", "example.test", "", false},
				{"unescaped-utf8", "/café", "example.test", "", false},
				{"default-port", "/", "example.test" + port, "EXAMPLE.TEST", true},
				{"empty-port", "/", "example.test:", "example.test" + port, true},
				{"ipv6", "/", "[2001:db8::1]" + port, "[2001:0db8:0:0:0:0:0:1]", true},
				{"unreserved-escape", "/", "a%62.test", "AB.test", true},
				{"explicit-port", "/", "example.test:00808", "example.test:808", true},
				{"distinct-ipv6", "/", "[2001:db8::1]", "[2001:db8::2]", false},
				{"reserved-escape", "/", "a%2Cb.test", "a,b.test", false},
				{"wrong-port", "/", "example.test" + wrongPort, "example.test", false},
				{"empty-path", "", "example.test", "", false},
				{"relative-path", "resource", "example.test", "", false},
				{"fragment", "/#fragment", "example.test", "", false},
				{"userinfo", "/", "user@example.test", "", false},
				{"host-mismatch", "/", "example.test", "other.test", false},
			} {
				t.Run(scheme+"/"+profile+"/"+tc.name, func(t *testing.T) {
					fields := []zh2.Header{{Name: ":method", Value: "GET"},
						{Name: ":scheme", Value: scheme}, {Name: ":authority", Value: tc.authority},
						{Name: ":path", Value: tc.path}}
					if extended {
						fields[0].Value = "CONNECT"
						fields = append(fields, zh2.Header{Name: ":protocol", Value: "test"})
					}
					if tc.host != "" {
						fields = append(fields, zh2.Header{Name: "host", Value: tc.host})
					}
					fields = append(fields, zh2.Header{Name: "x-target", Value: "shared"})
					valid := append([]zh2.Header(nil), fields...)
					valid[2].Value, valid[3].Value = "example.test", "/"
					for i := range valid {
						if valid[i].Name == "host" {
							valid[i].Value = "example.test"
						}
					}
					opts := zh2.Options{Streams: 1, Commands: 1, Loans: 1, CommandBytes: 128,
						HeaderFields: 8, HeaderBytes: 512, HeaderBlockBytes: 1024, EnableConnect: true}
					t.Run("client", func(t *testing.T) {
						c := core(t, zh2.ClientRole, opts)
						settings := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsEnableConnectProtocol, Value: 1}})
						if err := input(t, c, wire(zh2.FrameSettings, 0, 0, settings)); err != nil {
							t.Fatal(err)
						}
						s, ticket, err := c.Request(fields, !extended)
						if tc.valid {
							if err != nil || s.ID() != 1 {
								t.Fatalf("valid target: stream=%d err=%v", s.ID(), err)
							}
							return
						}
						if err != zh2.ErrHeaders || s != (zh2.StreamRef{}) || ticket != (zh2.Ticket{}) {
							t.Fatalf("invalid target: stream=%d ticket=%v err=%v", s.ID(), ticket, err)
						}
						if s, _, err := c.Request(valid, !extended); err != nil || s.ID() != 1 {
							t.Fatalf("rejection consumed admission: stream=%d err=%v", s.ID(), err)
						}
					})
					t.Run("server", func(t *testing.T) {
						calls := 0
						opts.OnHeaders = func(_ zh2.StreamRef, headers []zh2.Header, _ bool) {
							calls++
							if headers[1].Value != scheme || tc.valid && headers[3].Value != tc.path {
								t.Fatal("request target spelling changed")
							}
						}
						c := rawServer(t, opts)
						encoder := zh2.NewHpackEncoder(4096)
						flags := uint8(zh2.FlagEndHeaders)
						if !extended {
							flags |= zh2.FlagEndStream
						}
						if err := input(t, c, wire(zh2.FrameHeaders, flags, 1, encoder.Encode(nil, fields))); err != nil {
							t.Fatal(err)
						}
						frames := outputs(t, c)
						if tc.valid {
							if calls != 1 || len(frames) != 0 {
								t.Fatal("valid target rejected")
							}
							return
						}
						if calls != 0 || len(frames) != 1 || frames[0].Type != zh2.FrameRSTStream || frames[0].StreamID != 1 {
							t.Fatal("malformed target delivered or wrong failure scope")
						}
						if code, err := zh2.ParseRSTStream(frames[0]); err != nil || code != zh2.ErrCodeProtocolError {
							t.Fatalf("reset code=%d err=%v", code, err)
						}
						if err := input(t, c, wire(zh2.FrameHeaders, flags, 3, encoder.Encode(nil, valid))); err != nil || calls != 1 {
							t.Fatalf("rejection lost compression state: calls=%d err=%v", calls, err)
						}
					})
				})
			}
		}
	}
}
