// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"errors"
	"strings"
	"testing"

	"code.hybscloud.com/zh2"
)

func TestValidateConnectRequestValid(t *testing.T) {
	headers := []zh2.Header{
		{Name: ":method", Value: "CONNECT"},
		{Name: ":protocol", Value: "websocket"},
		{Name: ":scheme", Value: "https"},
		{Name: ":path", Value: "/chat"},
		{Name: ":authority", Value: "example.com"},
	}
	req, err := zh2.ValidateConnectRequest(headers, true)
	if err != nil {
		t.Fatal(err)
	}
	if req.Protocol != "websocket" {
		t.Fatalf("protocol=%s", req.Protocol)
	}
	if req.Scheme != "https" {
		t.Fatalf("scheme=%s", req.Scheme)
	}
	if req.Path != "/chat" {
		t.Fatalf("path=%s", req.Path)
	}
	if req.Authority != "example.com" {
		t.Fatalf("authority=%s", req.Authority)
	}
}

func TestWebSocketConnectTarget(t *testing.T) {
	for _, tc := range []struct {
		scheme, authority, path, host string
		valid                         bool
	}{
		{"http", "example.test", "/chat?q=1", "EXAMPLE.TEST:80", true},
		{"HTTPS", "example.test:443", "/chat", "example.test", true},
		{"https", "[2001:db8::1]:", "/chat", "[2001:0db8:0:0:0:0:0:1]:443", true},
		{"http", "a%62.test:080", "/chat", "ab.test", true},
		{"http", "a%2Cb.test", "/chat", "a,b.test", false},
		{"ftp", "example.test", "/chat", "", false},
		{"https", "example.test", "chat", "", false},
		{"https", "example.test", "*", "", false},
		{"https", "example.test", "/chat#topic", "", false},
		{"https", "example.test", "/chat?room=%5B1%5d", "", true},
		{"https", "example.test", "/chat?room=[1]", "", false},
		{"https", "example.test", "/chat/%", "", false},
		{"https", "user@example.test", "/chat", "", false},
		{"https", "example.test", "/chat", "other.test", false},
	} {
		fields := []zh2.Header{
			{Name: ":method", Value: "CONNECT"}, {Name: ":protocol", Value: "websocket"},
			{Name: ":scheme", Value: tc.scheme}, {Name: ":authority", Value: tc.authority},
			{Name: ":path", Value: tc.path}, {Name: "sec-websocket-version", Value: "13"},
		}
		if tc.host != "" {
			fields = append(fields, zh2.Header{Name: "host", Value: tc.host})
		}
		req, err := zh2.ValidateConnectRequest(fields, true)
		if tc.valid {
			if err != nil || req.Scheme != tc.scheme || req.Path != tc.path || req.Authority != tc.authority {
				t.Fatalf("%+v: req=%+v err=%v", tc, req, err)
			}
		} else if err != zh2.ErrConnectInvalidField {
			t.Fatalf("%+v: expected invalid target, got %v", tc, err)
		}
	}
}

func TestValidateConnectRequestNotEnabled(t *testing.T) {
	headers := []zh2.Header{
		{Name: ":method", Value: "CONNECT"},
		{Name: ":protocol", Value: "websocket"},
		{Name: ":scheme", Value: "https"},
		{Name: ":path", Value: "/chat"},
		{Name: ":authority", Value: "example.com"},
	}
	_, err := zh2.ValidateConnectRequest(headers, false)
	if err == nil {
		t.Fatal("expected error when not enabled")
	}
}

func TestValidateConnectRequestNotCONNECT(t *testing.T) {
	headers := []zh2.Header{
		{Name: ":method", Value: "GET"},
		{Name: ":protocol", Value: "websocket"},
		{Name: ":scheme", Value: "https"},
		{Name: ":path", Value: "/chat"},
		{Name: ":authority", Value: "example.com"},
	}
	_, err := zh2.ValidateConnectRequest(headers, true)
	if err == nil {
		t.Fatal("expected error for non-CONNECT method")
	}
}

func TestValidateConnectRequestMissingProtocol(t *testing.T) {
	headers := []zh2.Header{
		{Name: ":method", Value: "CONNECT"},
		{Name: ":scheme", Value: "https"},
		{Name: ":path", Value: "/chat"},
		{Name: ":authority", Value: "example.com"},
	}
	_, err := zh2.ValidateConnectRequest(headers, true)
	if err == nil {
		t.Fatal("expected error for missing :protocol")
	}
}

func TestValidateConnectRequestNonWebSocketProtocol(t *testing.T) {
	headers := []zh2.Header{
		{Name: ":method", Value: "CONNECT"},
		{Name: ":protocol", Value: "other"},
		{Name: ":scheme", Value: "https"},
		{Name: ":path", Value: "/chat"},
		{Name: ":authority", Value: "example.com"},
	}
	_, err := zh2.ValidateConnectRequest(headers, true)
	if err == nil {
		t.Fatal("expected error for non-websocket :protocol")
	}
}

func TestValidateConnectRequestRejectsUppercaseFieldName(t *testing.T) {
	headers := []zh2.Header{
		{Name: ":method", Value: "CONNECT"},
		{Name: ":protocol", Value: "websocket"},
		{Name: ":scheme", Value: "https"},
		{Name: ":path", Value: "/chat"},
		{Name: ":authority", Value: "example.com"},
		{Name: "Sec-WebSocket-Key", Value: "x"},
	}
	_, err := zh2.ValidateConnectRequest(headers, true)
	if err == nil {
		t.Fatal("expected error for uppercase field name")
	}
}

func TestValidateConnectRequestRejectsHTTP1WebSocketKey(t *testing.T) {
	headers := []zh2.Header{
		{Name: ":method", Value: "CONNECT"},
		{Name: ":protocol", Value: "websocket"},
		{Name: ":scheme", Value: "https"},
		{Name: ":path", Value: "/chat"},
		{Name: ":authority", Value: "example.com"},
		{Name: "sec-websocket-key", Value: "x"},
	}
	_, err := zh2.ValidateConnectRequest(headers, true)
	if err == nil {
		t.Fatal("expected error for HTTP/1.1 websocket key")
	}
}

func TestValidateConnectRequestMissingScheme(t *testing.T) {
	headers := []zh2.Header{
		{Name: ":method", Value: "CONNECT"},
		{Name: ":protocol", Value: "websocket"},
		{Name: ":path", Value: "/chat"},
		{Name: ":authority", Value: "example.com"},
	}
	_, err := zh2.ValidateConnectRequest(headers, true)
	if err == nil {
		t.Fatal("expected error for missing :scheme")
	}
}

func TestValidateConnectRequestMissingPath(t *testing.T) {
	headers := []zh2.Header{
		{Name: ":method", Value: "CONNECT"},
		{Name: ":protocol", Value: "websocket"},
		{Name: ":scheme", Value: "https"},
		{Name: ":authority", Value: "example.com"},
	}
	_, err := zh2.ValidateConnectRequest(headers, true)
	if err == nil {
		t.Fatal("expected error for missing :path")
	}
}

func TestValidateConnectRequestMissingAuthority(t *testing.T) {
	headers := []zh2.Header{
		{Name: ":method", Value: "CONNECT"},
		{Name: ":protocol", Value: "websocket"},
		{Name: ":scheme", Value: "https"},
		{Name: ":path", Value: "/chat"},
	}
	_, err := zh2.ValidateConnectRequest(headers, true)
	if err == nil {
		t.Fatal("expected error for missing :authority")
	}
}

func TestIsExtendedConnect(t *testing.T) {
	headers := []zh2.Header{
		{Name: ":method", Value: "CONNECT"},
		{Name: ":protocol", Value: "websocket"},
		{Name: ":scheme", Value: "https"},
		{Name: ":path", Value: "/chat"},
		{Name: ":authority", Value: "example.com"},
	}
	if !zh2.IsExtendedConnect(headers) {
		t.Fatal("expected true")
	}
}

func TestIsExtendedConnectNotCONNECT(t *testing.T) {
	headers := []zh2.Header{
		{Name: ":method", Value: "GET"},
		{Name: ":protocol", Value: "websocket"},
	}
	if zh2.IsExtendedConnect(headers) {
		t.Fatal("expected false for GET")
	}
}

func TestIsExtendedConnectNoProtocol(t *testing.T) {
	headers := []zh2.Header{
		{Name: ":method", Value: "CONNECT"},
		{Name: ":scheme", Value: "https"},
	}
	if zh2.IsExtendedConnect(headers) {
		t.Fatal("expected false without :protocol")
	}
}

func TestIsExtendedConnectEmptyProtocol(t *testing.T) {
	headers := []zh2.Header{
		{Name: ":method", Value: "CONNECT"},
		{Name: ":protocol", Value: ""},
	}
	if zh2.IsExtendedConnect(headers) {
		t.Fatal("expected false with empty :protocol")
	}
}

func TestConnectResponse(t *testing.T) {
	resp := zh2.ConnectResponse("200")
	if len(resp) != 1 {
		t.Fatalf("len=%d", len(resp))
	}
	if resp[0].Name != ":status" || resp[0].Value != "200" {
		t.Fatalf("resp=%v", resp)
	}
}

func TestConnectResponseInvalidStatus(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamOpen}
	_, err := s.SendConnectResponse("20", false)
	if !errors.Is(err, zh2.ErrConnectInvalidStatus) {
		t.Fatalf("err=%v, want ErrConnectInvalidStatus", err)
	}
}

func TestConnectResponseWithEndStream(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamOpen}
	for _, status := range []string{"101", "103", "2xx"} {
		if _, err := s.SendConnectResponse(status, true); err != zh2.ErrConnectInvalidStatus || s.State != zh2.StreamOpen {
			t.Fatalf("status %s: state=%v err=%v", status, s.State, err)
		}
	}
	if _, err := s.SendConnectResponse("200", true); err != nil || s.Mode != zh2.StreamModeTunnel || s.State != zh2.StreamHalfClosedLocal {
		t.Fatalf("CONNECT state=%v mode=%v err=%v", s.State, s.Mode, err)
	}
	if err := s.RecvEndStream(); err != nil || s.State != zh2.StreamClosed {
		t.Fatalf("peer FIN: state=%v err=%v", s.State, err)
	}
	if fields, err := s.SendConnectResponse("200", false); err != zh2.ErrInvalidTransition || fields != nil || s.State != zh2.StreamClosed {
		t.Fatalf("second response on closed stream: fields=%v state=%v err=%v", fields, s.State, err)
	}
}

func TestConnectTunnelMode(t *testing.T) {
	// Verify stream can transition to tunnel mode
	s := zh2.Stream{State: zh2.StreamIdle, Mode: zh2.StreamModeHTTP}

	// Receive Extended CONNECT headers (no END_STREAM)
	if err := s.RecvHeaders(false); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamOpen {
		t.Fatalf("state=%d", s.State)
	}

	// Server sets tunnel mode after validating Extended CONNECT
	s.Mode = zh2.StreamModeTunnel

	// Send 200 response (no END_STREAM, tunnel stays open)
	if err := s.SendHeaders(false); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamOpen {
		t.Fatalf("state=%d after response", s.State)
	}
	if s.Mode != zh2.StreamModeTunnel {
		t.Fatalf("mode=%d", s.Mode)
	}
}

func TestConnectTunnelReset(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamOpen, Mode: zh2.StreamModeTunnel}
	s.Reset()
	if s.State != zh2.StreamClosed {
		t.Fatalf("state=%d", s.State)
	}
}

func TestTETokenAlphabet(t *testing.T) {
	const token = "trailers"
	fields := []zh2.Header{
		{Name: ":method", Value: "CONNECT"}, {Name: ":protocol", Value: "websocket"},
		{Name: ":scheme", Value: "https"}, {Name: ":authority", Value: "localhost"},
		{Name: ":path", Value: "/"}, {Name: "te"},
	}
	check := func(value string, want bool) {
		t.Helper()
		fields[len(fields)-1].Value = value
		_, err := zh2.ValidateConnectRequest(fields, true)
		if (err == nil) != want {
			t.Fatalf("TE %q: accepted=%t, want %t", value, err == nil, want)
		}
	}
	upper := strings.ToUpper(token)
	for mask := range 1 << len(token) {
		value := []byte(token)
		for i := range value {
			if mask&(1<<i) != 0 {
				value[i] = upper[i]
			}
		}
		check(string(value), true)
	}
	for i := range len(token) {
		value := []byte(token)
		for b := range 256 {
			value[i] = byte(b)
			check(string(value), byte(b) == token[i] || byte(b) == upper[i])
		}
	}
	check("trailerſ", false)
}
