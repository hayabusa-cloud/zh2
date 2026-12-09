// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"bytes"
	"encoding/binary"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

func TestLocalResetWithdrawsOnlyStreamCredit(t *testing.T) {
	var s zh2.StreamRef
	c := rawServer(t, zh2.Options{OnData: func(stream zh2.StreamRef, _ zh2.DataChunk, _ bool) { s = stream }})
	if err := input(t, c, fieldsWire(1, zh2.FlagEndHeaders, requestFields)); err != nil {
		t.Fatal(err)
	}
	if err := input(t, c, wire(zh2.FrameData, 0, 1, []byte("a"))); err != nil {
		t.Fatal(err)
	}
	connCredit, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	f, _, err := zh2.ParseFrame(connCredit.Bytes())
	if err != nil || f.Type != zh2.FrameWindowUpdate || f.StreamID != 0 {
		t.Fatalf("connection credit = %+v, %v", f, err)
	}
	if err := connCredit.Advance(len(connCredit.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	held, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	f, _, err = zh2.ParseFrame(held.Bytes())
	if err != nil || f.Type != zh2.FrameWindowUpdate || f.StreamID != s.ID() {
		t.Fatalf("stream credit = %+v, %v", f, err)
	}
	if err := input(t, c, wire(zh2.FrameData, 0, 1, []byte("bc"))); err != nil {
		t.Fatal(err)
	}
	if err := s.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	if ready, err := held.Ready(); ready || err != zh2.ErrStreamReset || held.Accept() != zh2.ErrStreamReset {
		t.Fatalf("withdrawn credit ready = %t, err = %v", ready, err)
	}
	if err := held.Discard(); err != nil {
		t.Fatal(err)
	}
	fs := outputs(t, c)
	if len(fs) != 2 || fs[0].Type != zh2.FrameWindowUpdate || fs[0].StreamID != 0 ||
		fs[1].Type != zh2.FrameRSTStream || fs[1].StreamID != s.ID() {
		t.Fatalf("remaining output = %+v", fs)
	}
	if increment, err := zh2.ParseWindowUpdate(fs[0]); err != nil || increment != 2 {
		t.Fatalf("remaining connection credit = %d, err = %v", increment, err)
	}
}

func TestCoreBlockedDataPrecedesReusedTrailerSlot(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{Commands: 3})
	settings := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: 0}})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, settings)); err != nil {
		t.Fatal(err)
	}
	a, first, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	b, second, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	if err := second.Return(); err != nil {
		t.Fatal(err)
	}
	data, err := a.SendData([]byte{'a'}, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Return(); err != nil {
		t.Fatal(err)
	}
	// The later trailer now occupies a lower slot than its preceding DATA.
	trailer, err := a.SendHeaders([]zh2.Header{{Name: "x-end", Value: "yes"}}, true)
	if err != nil {
		t.Fatal(err)
	}
	sibling, err := b.SendData(nil, true)
	if err != nil {
		t.Fatal(err)
	}
	before := outputs(t, c)
	if len(before) != 1 || before[0].StreamID != b.ID() || before[0].Type != zh2.FrameData {
		t.Fatalf("before credit: %+v", before)
	}
	if err := input(t, c, wire(zh2.FrameWindowUpdate, 0, a.ID(), []byte{0, 0, 0, 1})); err != nil {
		t.Fatal(err)
	}
	after := outputs(t, c)
	if len(after) != 2 || after[0].StreamID != a.ID() || after[0].Type != zh2.FrameData ||
		string(after[0].Payload) != "a" || after[1].StreamID != a.ID() ||
		after[1].Type != zh2.FrameHeaders || after[1].Flags&zh2.FlagEndStream == 0 {
		t.Fatalf("after credit: %+v", after)
	}
	for _, ticket := range []zh2.Ticket{data, trailer, sibling} {
		if err := ticket.Return(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCoreResetPrecedesOldestEligibleStreamHead(t *testing.T) {
	c := core(t, zh2.ClientRole, zh2.Options{Streams: 3, Commands: 3, OnComplete: returning(t)})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
		t.Fatal(err)
	}
	var streams [3]zh2.StreamRef
	for i := range streams {
		s, _, err := c.Request(requestFields, false)
		if err != nil {
			t.Fatal(err)
		}
		streams[i] = s
	}
	outputs(t, c)

	// The second stream owns the oldest command, then the first stream
	// becomes eligible. A reset on the last stream takes priority over both.
	order := [...]int{1, 0, 1}
	for i, stream := range order {
		if _, err := streams[stream].SendData([]byte{byte(i)}, false); err != nil {
			t.Fatal(err)
		}
	}
	if err := streams[2].Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	frames := outputs(t, c)
	if len(frames) != 4 || frames[0].Type != zh2.FrameRSTStream || frames[0].StreamID != streams[2].ID() {
		t.Fatalf("reset and queued data = %+v", frames)
	}
	for i, stream := range order {
		f := frames[i+1]
		if f.Type != zh2.FrameData || f.StreamID != streams[stream].ID() || !bytes.Equal(f.Payload, []byte{byte(i)}) {
			t.Fatalf("data frame %d = %+v, want stream %d with byte %d", i, f, streams[stream].ID(), i)
		}
	}
}

func TestCoreResetUnlinksOutstandingCommandsBeforeCallback(t *testing.T) {
	var sibling zh2.StreamRef
	var reused bool
	c := core(t, zh2.ClientRole, zh2.Options{Commands: 3, OnComplete: func(ticket zh2.Ticket) {
		result, _ := ticket.Observe()
		if err := ticket.Return(); err != nil {
			t.Fatal(err)
		}
		if result.Err == zh2.ErrStreamReset && !reused {
			reused = true
			if _, err := sibling.SendData([]byte{'s'}, true); err != nil {
				t.Fatal(err)
			}
		}
	}})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
		t.Fatal(err)
	}
	a, _, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	sibling, _, err = c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	for _, data := range []byte("abc") {
		if _, err := a.SendData([]byte{data}, false); err != nil {
			t.Fatal(err)
		}
	}
	first, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	if err = first.Accept(); err != nil {
		t.Fatal(err)
	}
	if err = a.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	if err = first.Advance(len(first.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	frames := outputs(t, c)
	if !reused || len(frames) != 2 || frames[0].Type != zh2.FrameRSTStream || frames[0].StreamID != a.ID() ||
		frames[1].Type != zh2.FrameData || frames[1].StreamID != sibling.ID() || string(frames[1].Payload) != "s" {
		t.Fatalf("after reset: reused=%v frames=%+v", reused, frames)
	}
}

func TestCorePreparedDataWindowLimit(t *testing.T) {
	for _, role := range []zh2.Role{zh2.ClientRole, zh2.ServerRole} {
		roleName := "client"
		if role == zh2.ServerRole {
			roleName = "server"
		}
		for _, scope := range []string{"connection", "stream", "settings"} {
			for _, state := range []string{"prepared-limit", "prepared-overflow", "accepted-limit"} {
				t.Run(roleName+"/"+scope+"/"+state, func(t *testing.T) {
					var serverStream zh2.StreamRef
					client := core(t, zh2.ClientRole, zh2.Options{})
					server := core(t, zh2.ServerRole, zh2.Options{OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { serverStream = s }})
					s, h, err := client.Request(requestFields, false)
					if err != nil {
						t.Fatal(err)
					}
					pump(t, client, server, 20000)
					if err := h.Return(); err != nil {
						t.Fatal(err)
					}
					c := client
					if role == zh2.ServerRole {
						c, s = server, serverStream
						h, err = s.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false)
						if err != nil {
							t.Fatal(err)
						}
						pump(t, client, server, 20000)
						if err := h.Return(); err != nil {
							t.Fatal(err)
						}
					}
					var payload [4]byte
					if scope == "settings" {
						binary.BigEndian.PutUint32(payload[:], 1)
						if err := input(t, c, wire(zh2.FrameWindowUpdate, 0, s.ID(), payload[:])); err != nil {
							t.Fatal(err)
						}
					}
					ticket, err := s.SendData([]byte("x"), false)
					if err != nil {
						t.Fatal(err)
					}
					o, err := c.NextOutput()
					if err != nil {
						t.Fatal(err)
					}
					if state == "accepted-limit" {
						for range 2 {
							if err := o.Accept(); err != nil {
								t.Fatal(err)
							}
						}
						if err := o.Advance(5, iox.ErrWouldBlock); err != iox.ErrWouldBlock {
							t.Fatal(err)
						}
					}
					original := bytes.Clone(o.Bytes())
					increment := uint32(0x7fffffff - 65535)
					if state != "prepared-limit" {
						increment++
					}
					if scope == "settings" {
						p := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: increment + 65534}})
						err = input(t, c, wire(zh2.FrameSettings, 0, 0, p))
					} else {
						id := s.ID()
						if scope == "connection" {
							id = 0
						}
						binary.BigEndian.PutUint32(payload[:], increment)
						err = input(t, c, wire(zh2.FrameWindowUpdate, 0, id, payload[:]))
					}
					if !bytes.Equal(o.Bytes(), original) {
						t.Fatal("peer update mutated outstanding output")
					}
					if state != "prepared-overflow" {
						if err != nil || c.Err() != nil {
							t.Fatalf("valid window rejected: %v, %v", err, c.Err())
						}
						if ready, err := o.Ready(); !ready || err != nil {
							t.Fatalf("valid output: ready=%v err=%v", ready, err)
						}
						if err := o.Advance(len(o.Bytes()), nil); err != nil {
							t.Fatal(err)
						}
						if result, ok := ticket.Observe(); !ok || !result.Done || result.Err != nil || result.Written != 1 {
							t.Fatalf("DATA result: %+v, %v", result, ok)
						}
						if state == "accepted-limit" {
							id := s.ID()
							if scope == "connection" {
								id = 0
							}
							binary.BigEndian.PutUint32(payload[:], 1)
							err := input(t, c, wire(zh2.FrameWindowUpdate, 0, id, payload[:]))
							if scope == "connection" {
								if err != zh2.ErrFlowControlOverflow {
									t.Fatalf("repeated admission charged connection credit twice: %v", err)
								}
							} else {
								if err != nil {
									t.Fatal(err)
								}
								if _, err := s.SendData(nil, false); err != zh2.ErrInvalidTransition {
									t.Fatalf("repeated admission charged stream credit twice: %v", err)
								}
							}
						}
					} else {
						if scope == "stream" {
							if err != nil || c.Err() != nil {
								t.Fatalf("stream overflow failed parent: %v, %v", err, c.Err())
							}
						} else if err != zh2.ErrFlowControlOverflow || c.Err() != err {
							t.Fatalf("connection overflow hidden: %v, %v", err, c.Err())
						}
						if ready, err := o.Ready(); ready || err == nil {
							t.Fatalf("overflow kept output admissible: %v, %v", ready, err)
						}
						if err := o.Discard(); err != nil {
							t.Fatal(err)
						}
						if result, ok := ticket.Observe(); !ok || !result.Done || result.Err == nil || result.Written != 0 || result.WireWritten != 0 {
							t.Fatalf("rejected DATA result: %+v, %v", result, ok)
						}
						frames := outputs(t, c)
						if len(frames) != 1 {
							t.Fatalf("overflow output: %+v", frames)
						}
						if scope == "stream" {
							code, err := zh2.ParseRSTStream(frames[0])
							if frames[0].Type != zh2.FrameRSTStream || frames[0].StreamID != s.ID() || err != nil || code != zh2.ErrCodeFlowControlError {
								t.Fatalf("stream error: %+v, %v", frames[0], err)
							}
						} else {
							_, code, _, err := zh2.ParseGoAway(frames[0])
							if frames[0].Type != zh2.FrameGoAway || err != nil || code != zh2.ErrCodeFlowControlError {
								t.Fatalf("connection error: %+v, %v", frames[0], err)
							}
						}
					}
					if err := ticket.Return(); err != nil {
						t.Fatal(err)
					}
				})
			}
		}
	}
}

func TestCorePreparedDataCreditRecovery(t *testing.T) {
	client := core(t, zh2.ClientRole, zh2.Options{})
	server := core(t, zh2.ServerRole, zh2.Options{})
	first, h1, err := client.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	second, h2, err := client.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	pump(t, client, server, 20000)
	if h1.Return() != nil || h2.Return() != nil {
		t.Fatal("header tickets not complete")
	}
	var increment [4]byte
	binary.BigEndian.PutUint32(increment[:], 0x7fffffff-65535)
	if err := input(t, client, wire(zh2.FrameWindowUpdate, 0, 0, increment[:])); err != nil {
		t.Fatal(err)
	}
	pending, err := first.SendData([]byte("x"), false)
	if err != nil {
		t.Fatal(err)
	}
	o, err := client.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	if err := input(t, client, wire(zh2.FrameWindowUpdate, 0, second.ID(), increment[:])); err != nil {
		t.Fatal(err)
	}
	if ready, err := o.Ready(); !ready || err != nil {
		t.Fatalf("unrelated stream update affected prepared DATA: %v, %v", ready, err)
	}
	if err := first.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	if err := o.Discard(); err != nil {
		t.Fatal(err)
	}
	if result, ok := pending.Observe(); !ok || !result.Done || result.Err != zh2.ErrStreamReset || result.Written != 0 {
		t.Fatalf("withdrawn DATA: %+v, %v", result, ok)
	}
	if err := pending.Return(); err != nil {
		t.Fatal(err)
	}
	if frames := outputs(t, client); len(frames) != 1 || frames[0].Type != zh2.FrameRSTStream {
		t.Fatalf("withdrawal output: %+v", frames)
	}
	ticket, err := second.SendData([]byte("y"), false)
	if err != nil {
		t.Fatal(err)
	}
	if frames := outputs(t, client); len(frames) != 1 || frames[0].Type != zh2.FrameData || string(frames[0].Payload) != "y" {
		t.Fatalf("credit recovery did not permit next stream: %+v", frames)
	}
	if err := ticket.Return(); err != nil {
		t.Fatal(err)
	}
	// The connection is one byte below its limit after the second stream's DATA.
	binary.BigEndian.PutUint32(increment[:], 2)
	if err := input(t, client, wire(zh2.FrameWindowUpdate, 0, 0, increment[:])); err != zh2.ErrFlowControlOverflow {
		t.Fatalf("withdrawal lost or overflowed connection credit: %v", err)
	}
}
