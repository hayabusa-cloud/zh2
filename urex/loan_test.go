// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"code.hybscloud.com/zh2"
)

func TestNativeLoanReturnAfterStreamReuse(t *testing.T) {
	var held []zh2.DataLoan
	var first, current zh2.StreamRef
	rt, _ := native(t, zh2.Options{Streams: 1, Loans: 2,
		OnData: func(s zh2.StreamRef, chunk zh2.DataChunk, _ bool) {
			if len(held) == 0 {
				first = s
			}
			current = s
			loan, err := chunk.Retain()
			if err != nil {
				t.Fatal(err)
			}
			held = append(held, loan)
		},
	})
	defer func() {
		for _, loan := range held {
			if err := loan.Return(); err != nil {
				t.Error(err)
			}
		}
	}()
	peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if err = peer.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	wire := []byte(zh2.ClientPreface)
	appendFrame := func(kind, flags uint8, stream uint32, payload []byte) {
		wire = append(wire, byte(len(payload)>>16), byte(len(payload)>>8), byte(len(payload)), kind, flags)
		wire = binary.BigEndian.AppendUint32(wire, stream)
		wire = append(wire, payload...)
	}
	// Static HPACK POST, http, / and a literal :authority of x.
	fields := []byte{0x83, 0x86, 0x84, 0x01, 0x01, 'x'}
	appendFrame(zh2.FrameSettings, 0, 0, nil)
	appendFrame(zh2.FrameHeaders, zh2.FlagEndHeaders, 1, fields)
	appendFrame(zh2.FrameData, zh2.FlagPadded, 1, []byte{2, 'a', 0, 0})
	appendFrame(zh2.FrameRSTStream, 0, 1, []byte{0, 0, 0, byte(zh2.ErrCodeCancel)})
	appendFrame(zh2.FrameHeaders, zh2.FlagEndHeaders, 3, fields)
	appendFrame(zh2.FrameData, 0, 3, []byte("bc"))
	appendFrame(zh2.FramePing, 0, 0, []byte("loan-cut"))
	if _, err = peer.Write(wire); err != nil {
		t.Fatal(err)
	}

	type record struct {
		kind, flags byte
		stream      uint32
		data        []byte
		err         error
	}
	next := func() record {
		t.Helper()
		read := make(chan record, 1)
		go func() {
			var h [9]byte
			if _, err := io.ReadFull(peer, h[:]); err != nil {
				read <- record{err: err}
				return
			}
			data := make([]byte, int(h[0])<<16|int(h[1])<<8|int(h[2]))
			_, err := io.ReadFull(peer, data)
			read <- record{h[3], h[4], binary.BigEndian.Uint32(h[5:]), data, err}
		}()
		var r record
		poll(t, rt, func() bool {
			select {
			case r = <-read:
				return true
			default:
				return false
			}
		})
		if r.err != nil {
			t.Fatal(r.err)
		}
		return r
	}
	for {
		r := next()
		if r.kind == zh2.FramePing && r.flags == zh2.FlagACK && bytes.Equal(r.data, []byte("loan-cut")) {
			break
		}
		if r.kind != zh2.FrameSettings {
			t.Fatalf("before loan return: frame %d on stream %d", r.kind, r.stream)
		}
	}
	if len(held) != 2 || string(held[0].Bytes()) != "a" || string(held[1].Bytes()) != "bc" {
		t.Fatalf("two streams must retain distinct payloads, held %d", len(held))
	}
	if first.ID() != 1 || current.ID() != 3 || first.Valid() || first.Reset(zh2.ErrCodeCancel) != zh2.ErrStale || !current.Valid() {
		t.Fatal("stream 1 must be stale while its DATA is retained and stream 3 is live")
	}
	grant := func(stream, amount uint32) {
		t.Helper()
		r := next()
		if r.kind != zh2.FrameWindowUpdate || r.stream != stream || len(r.data) != 4 || binary.BigEndian.Uint32(r.data) != amount {
			t.Fatalf("want increment %d on %d, got frame %d on %d with %x", amount, stream, r.kind, r.stream, r.data)
		}
	}
	if err := held[0].Return(); err != nil {
		t.Fatal(err)
	}
	held = held[1:]
	grant(0, 4)
	if err := held[0].Return(); err != nil {
		t.Fatal(err)
	}
	held = held[1:]
	grant(0, 2)
	grant(3, 2)
}
