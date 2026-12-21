// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package main_test

import (
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"code.hybscloud.com/iofd"
	"code.hybscloud.com/sock"
	"code.hybscloud.com/urex"
	health "code.hybscloud.com/zh2/examples/health"
)

func TestServeCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := health.Serve(ctx, "127.0.0.1:0", loopbackOptions()); err != context.Canceled {
		t.Fatalf("serve = %v, want context.Canceled", err)
	}
}

func TestHealthServer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ready := make(chan string, 1)
	var events urex.ServeMux
	events.OnListen(func(_ context.Context, l urex.Listener) {
		fd := iofd.NewFD(l.Fd())
		addr, err := sock.GetSockname(&fd)
		if err != nil {
			t.Errorf("listener address: %v", err)
			cancel()
			return
		}
		ready <- sock.SockaddrToTCPAddr(addr).String()
	})
	done := make(chan error, 1)
	go func() {
		done <- health.ServeHTTP2(ctx, "127.0.0.1:0", loopbackOptions(), &events)
	}()
	var addr string
	select {
	case addr = <-ready:
	case err := <-done:
		t.Fatalf("server stopped before listening: %v", err)
	}
	defer func() {
		cancel()
		if err := <-done; err != context.Canceled {
			t.Errorf("server shutdown: %v", err)
		}
	}()

	if status, err := health.Probe(ctx, addr, loopbackOptions()); err != nil || status != 200 {
		t.Fatalf("probe = %d, %v", status, err)
	}

	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	client := http.Client{Transport: &http.Transport{Protocols: &protocols}}
	defer client.CloseIdleConnections()
	for _, tc := range []struct {
		method, path             string
		status                   int
		body, contentType, allow string
	}{
		{"GET", "/healthz?live", 200, "ok\n", "text/plain; charset=utf-8", ""},
		{"HEAD", "/healthz", 200, "", "text/plain; charset=utf-8", ""},
		{"GET", "/ping", 204, "", "", ""},
		{"HEAD", "/ping", 204, "", "", ""},
		{"POST", "/healthz", 405, "", "", "GET, HEAD"},
		{"GET", "/health%7A", 404, "", "", ""},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			req, err := http.NewRequestWithContext(ctx, tc.method, "http://"+addr+tc.path, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil || resp.ProtoMajor != 2 || resp.StatusCode != tc.status || string(body) != tc.body ||
				resp.Header.Get("Content-Type") != tc.contentType || resp.Header.Get("Allow") != tc.allow {
				t.Fatalf("%s %s headers=%v body=%q err=%v", resp.Proto, resp.Status, resp.Header, body, err)
			}
		})
	}
}
