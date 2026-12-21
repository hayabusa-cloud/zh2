// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package main_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"code.hybscloud.com/urex"
	"code.hybscloud.com/uring"
	"code.hybscloud.com/zh2"
	health "code.hybscloud.com/zh2/examples/health"
)

func TestProbeWaitsForStreamCapacity(t *testing.T) {
	t.Run("complete", func(t *testing.T) {
		p := startBlockedProbe(t)
		p.allowRequest()
		p.send(zh2.FrameData, zh2.FlagEndStream, 1, nil)
		if status, err := p.result(); err != nil || status != 200 {
			t.Fatalf("status=%d err=%v", status, err)
		}
	})
	t.Run("reset", func(t *testing.T) {
		p := startBlockedProbe(t)
		p.allowRequest()
		p.send(zh2.FrameRSTStream, 0, 1, []byte{0, 0, 0, 8})
		if status, err := p.result(); err == nil || err.Error() != "stream reset with code 8" {
			t.Fatalf("reset after 200: status=%d err=%v", status, err)
		}
	})
	t.Run("cancel", func(t *testing.T) {
		p := startBlockedProbe(t)
		p.cancel()
		<-p.done
		if !errors.Is(p.err, context.Canceled) {
			t.Fatalf("canceled before admission: %v", p.err)
		}
	})
}

type probePeer struct {
	t      *testing.T
	conn   net.Conn
	cancel context.CancelFunc
	done   chan struct{}
	status int
	err    error
}

func startBlockedProbe(t *testing.T) *probePeer {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	opts := urex.DefaultRuntimeOptions()
	opts.Options = append(opts.Options, func(o *uring.Options) {
		o.LockedBufferMem = 256 << 10
		o.ReadBufferNum = 2
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	p := &probePeer{t: t, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(p.done)
		defer ln.Close()
		p.status, p.err = health.Probe(ctx, ln.Addr().String(), opts)
	}()
	t.Cleanup(func() {
		cancel()
		<-p.done
	})
	p.conn, err = ln.Accept()
	if err != nil {
		<-p.done
		t.Fatalf("accept: %v, probe: %v", err, p.err)
	}
	t.Cleanup(func() { p.conn.Close() })
	deadline, _ := ctx.Deadline()
	if err := p.conn.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	preface := make([]byte, len(zh2.ClientPreface))
	if _, err := io.ReadFull(p.conn, preface); err != nil || !bytes.Equal(preface, zh2.ClientPreface) {
		t.Fatalf("client preface %q: %v", preface, err)
	}
	p.expect(zh2.FrameSettings, 0, 0)
	p.limit(0)
	p.send(zh2.FrameSettings, zh2.FlagACK, 0, nil)
	return p
}

func (p *probePeer) limit(n uint32) {
	p.t.Helper()
	p.send(zh2.FrameSettings, 0, 0, zh2.EncodeSettings([]zh2.Setting{
		{ID: zh2.SettingsMaxConcurrentStreams, Value: n},
	}))
	p.expect(zh2.FrameSettings, zh2.FlagACK, 0)
}

func (p *probePeer) allowRequest() {
	p.t.Helper()
	// Wake once with no capacity, then allow enough streams to expose a duplicate.
	p.limit(0)
	p.limit(2)
	p.expect(zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, 1)
	p.send(zh2.FrameHeaders, zh2.FlagEndHeaders, 1, []byte{0x88}) // :status 200
	// The next wake must leave the probe waiting for the end of this response.
	p.send(zh2.FramePing, 0, 0, make([]byte, 8))
	p.expect(zh2.FramePing, zh2.FlagACK, 0)
}

func (p *probePeer) result() (int, error) {
	p.t.Helper()
	<-p.done
	if n, err := io.Copy(io.Discard, p.conn); n != 0 || err != nil {
		p.t.Fatalf("unexpected output after PING acknowledgement: %d bytes, %v", n, err)
	}
	return p.status, p.err
}

func (p *probePeer) send(typ, flags uint8, stream uint32, payload []byte) {
	p.t.Helper()
	buf := make([]byte, zh2.FrameSize(len(payload)))
	zh2.EncodeFrame(buf, typ, flags, stream, payload)
	if _, err := p.conn.Write(buf); err != nil {
		p.t.Fatal(err)
	}
}

func (p *probePeer) expect(typ, flags uint8, stream uint32) {
	p.t.Helper()
	var header [9]byte
	if _, err := io.ReadFull(p.conn, header[:]); err != nil {
		p.t.Fatalf("waiting for frame %d: %v", typ, err)
	}
	n := int(header[0])<<16 | int(header[1])<<8 | int(header[2])
	buf := make([]byte, zh2.FrameSize(n))
	copy(buf, header[:])
	if _, err := io.ReadFull(p.conn, buf[9:]); err != nil {
		p.t.Fatal(err)
	}
	f, _, err := zh2.ParseFrame(buf)
	if err != nil || f.Type != typ || f.Flags != flags || f.StreamID != stream {
		p.t.Fatalf("got %+v, %v, want type %d flags %d stream %d", f, err, typ, flags, stream)
	}
}
