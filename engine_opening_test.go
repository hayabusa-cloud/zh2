// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"bytes"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

func preparedOpening(t *testing.T, o zh2.Options) (*zh2.Conn, zh2.StreamRef, zh2.Ticket, zh2.Output) {
	t.Helper()
	o.Streams, o.Commands, o.Loans = 1, 1, 1
	c := core(t, zh2.ClientRole, o)
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	s, ticket, err := c.Request(requestFields, true)
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	return c, s, ticket, out
}

func acceptOpening(out zh2.Output, pending int) error {
	ready, err := out.Ready()
	if err != nil {
		return err
	}
	if !ready {
		return iox.ErrWouldBlock
	}
	return out.AcceptAfterInput(pending)
}

func TestSettingsACKBeforeAdmission(t *testing.T) {
	for _, prepare := range []bool{false, true} {
		c := core(t, zh2.ServerRole, zh2.Options{})
		if prepare {
			if _, err := c.NextOutput(); err != nil {
				t.Fatal(err)
			}
		}
		p := append(bytes.Clone(zh2.ClientPreface), wire(zh2.FrameSettings, 0, 0, nil)...)
		p = append(p, wire(zh2.FrameSettings, zh2.FlagACK, 0, nil)...)
		if n, err := c.Input(p, 2); n != len(p) || err != zh2.ErrProtocolError {
			t.Fatalf("prepared=%t consumed=%d err=%v", prepare, n, err)
		}
		frames := outputs(t, c)
		if len(frames) == 0 || frames[len(frames)-1].Type != zh2.FrameGoAway {
			t.Fatalf("missing GOAWAY after early ACK: %+v", frames)
		}
		if _, code, _, err := zh2.ParseGoAway(frames[len(frames)-1]); err != nil || code != zh2.ErrCodeProtocolError {
			t.Fatalf("GOAWAY code=%d err=%v", code, err)
		}
	}
}

func TestSettingsACKAcrossAdmission(t *testing.T) {
	for _, role := range []zh2.Role{zh2.ClientRole, zh2.ServerRole} {
		p := wire(zh2.FrameSettings, 0, 0, nil)
		if role == zh2.ServerRole {
			p = append(bytes.Clone(zh2.ClientPreface), p...)
		}
		start := len(p)
		p = append(p, wire(zh2.FrameSettings, zh2.FlagACK, 0, nil)...)
		for _, arrived := range []int{start, start + 1} {
			for parsed := 0; parsed <= arrived; parsed++ {
				c := core(t, role, zh2.Options{Streams: 1, Commands: 1, Loans: 1})
				if role == zh2.ClientRole {
					o, err := c.NextOutput()
					if err != nil || !bytes.Equal(o.Bytes(), zh2.ClientPreface) {
						t.Fatalf("client preface: %v", err)
					}
					if err := o.Advance(len(o.Bytes()), nil); err != nil {
						t.Fatal(err)
					}
				}
				if err := input(t, c, p[:parsed]); err != nil {
					t.Fatal(err)
				}
				out, err := c.NextOutput()
				if err != nil {
					t.Fatal(err)
				}
				if err := acceptOpening(out, arrived-parsed); err != nil {
					t.Fatal(err)
				}
				// A second record of admission cannot change which frame came first.
				if err := out.Accept(); err != nil {
					t.Fatal(err)
				}
				err = input(t, c, p[parsed:])
				if arrived > start {
					if err != zh2.ErrProtocolError {
						t.Fatalf("early ACK: role=%v parsed=%d err=%v", role, parsed, err)
					}
				} else if err != nil || !c.Ready() {
					t.Fatalf("ACK before write receipt: role=%v parsed=%d err=%v", role, parsed, err)
				}
				if err := out.Advance(len(out.Bytes()), nil); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
}

func TestClientFrameBeforeOpening(t *testing.T) {
	for name, frame := range map[string][]byte{
		"headers":  wire(zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, 1, []byte{0x88}),
		"data":     wire(zh2.FrameData, 0, 1, []byte("x")),
		"reset":    wire(zh2.FrameRSTStream, 0, 1, []byte{0, 0, 0, 8}),
		"window":   wire(zh2.FrameWindowUpdate, 0, 1, []byte{0, 0, 0, 1}),
		"priority": wire(zh2.FramePriority, 0, 1, nil),
	} {
		t.Run(name, func(t *testing.T) {
			want := zh2.ErrProtocolError
			if frame[3] == zh2.FramePriority {
				want = zh2.ErrInvalidPriorityLen
			}
			for split := 1; split < len(frame); split++ {
				c, _, ticket, out := preparedOpening(t, zh2.Options{
					OnHeaders: func(zh2.StreamRef, []zh2.Header, bool) { t.Fatal("unsolicited response") },
					OnReset:   func(zh2.StreamRef, uint32) { t.Fatal("unexpected stream reset") },
				})
				if n, err := c.Input(frame[:split], 1); n != split || err != iox.ErrWouldBlock {
					t.Fatalf("prefix %d: n=%d err=%v", split, n, err)
				}
				if err := acceptOpening(out, 0); err != nil {
					t.Fatal(err)
				}
				if n, err := c.Input(frame[split:], 1); n != len(frame)-split || err != want {
					t.Fatalf("suffix at %d: n=%d err=%v", split, n, err)
				}
				if r, ok := ticket.Observe(); !ok || r.Done {
					t.Fatalf("opening settled before release: %+v", r)
				}
				size := len(out.Bytes())
				if err := out.Advance(size, nil); err != nil {
					t.Fatal(err)
				}
				if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != want || r.WireWritten != size {
					t.Fatalf("opening at %d: %+v", split, r)
				}
				if err := ticket.Return(); err != nil {
					t.Fatal(err)
				}
				if frames := outputs(t, c); len(frames) != 1 || frames[0].Type != zh2.FrameGoAway || !c.Retired() {
					t.Fatalf("terminal frames at %d: %+v", split, frames)
				}
			}
		})
	}
}

func TestClientIdleFrameWithBorrowedOpening(t *testing.T) {
	for _, tc := range []struct {
		name     string
		canceled bool
		frame    []byte
	}{
		{"first-headers", false, wire(zh2.FrameHeaders, zh2.FlagEndStream, 1, nil)},
		{"zero-increment", false, wire(zh2.FrameWindowUpdate, 0, 1, make([]byte, 4))},
		{"canceled-headers", true, wire(zh2.FrameHeaders, zh2.FlagEndHeaders, 1, []byte{0x88})},
		{"canceled-data", true, wire(zh2.FrameData, 0, 1, []byte("x"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, s, ticket, out := preparedOpening(t, zh2.Options{})
			saved := bytes.Clone(out.Bytes())
			if tc.canceled {
				if err := s.Reset(zh2.ErrCodeCancel); err != nil {
					t.Fatal(err)
				}
			}
			if n, err := c.Input(tc.frame, 1); n != len(tc.frame) || err != zh2.ErrProtocolError || c.Err() != err {
				t.Fatalf("idle frame: n=%d err=%v parent=%v", n, err, c.Err())
			}
			if ready, _ := out.Ready(); ready || !bytes.Equal(saved, out.Bytes()) {
				t.Fatal("opening still eligible or borrowed bytes changed")
			}
			if err := out.Discard(); err != nil {
				t.Fatal(err)
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
			outputs(t, c)
			if !c.Retired() {
				t.Fatal("unreleased opening")
			}
		})
	}
}

func TestClientResponseBeforeWriteReceipt(t *testing.T) {
	settings := wire(zh2.FrameSettings, zh2.FlagACK, 0, nil)
	headers := wire(zh2.FrameHeaders, zh2.FlagEndStream, 1, nil)
	end := wire(zh2.FrameContinuation, zh2.FlagEndHeaders, 1, []byte{0x88})
	p := append(bytes.Clone(settings), headers...)
	for _, split := range []int{0, 1, len(settings)} {
		var replies int
		c, _, ticket, out := preparedOpening(t, zh2.Options{OnHeaders: func(s zh2.StreamRef, h []zh2.Header, final bool) {
			if s.ID() != 1 || len(h) != 1 || h[0].Value != "200" || !final {
				t.Fatalf("invalid response: %+v", h)
			}
			replies++
		}})
		var want error
		if split < len(settings) {
			want = iox.ErrWouldBlock
		}
		if n, err := c.Input(p[:split], 1); n != split || err != want {
			t.Fatalf("prefix %d: n=%d err=%v", split, n, err)
		}
		if err := acceptOpening(out, 0); err != nil {
			t.Fatal(err)
		}
		if err := input(t, c, p[split:]); err != nil {
			t.Fatal(err)
		}
		if err := input(t, c, end); err != nil || replies != 1 {
			t.Fatalf("split %d: replies=%d err=%v", split, replies, err)
		}
		if err := out.Advance(len(out.Bytes()), nil); err != nil {
			t.Fatal(err)
		}
		if err := ticket.Return(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestClientSkippedOpeningPreservesHPACK(t *testing.T) {
	field := zh2.Header{Name: "x-region", Value: "east"}
	var replies int
	c, first, ticket, out := preparedOpening(t, zh2.Options{
		OnComplete: returning(t),
		OnHeaders: func(s zh2.StreamRef, h []zh2.Header, end bool) {
			if s.ID() != 3 || !end || len(h) != 2 || h[1] != field {
				t.Fatalf("response on stream %d: %+v", s.ID(), h)
			}
			replies++
		},
	})
	if err := first.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	if err := out.Discard(); err != nil {
		t.Fatal(err)
	}
	if _, ok := ticket.Observe(); ok {
		t.Fatal("canceled ticket still live")
	}
	next, _, err := c.Request(requestFields, true)
	if err != nil || next.ID() != 3 {
		t.Fatalf("next opening: id=%d err=%v", next.ID(), err)
	}
	outputs(t, c)
	// Opening 3 implicitly closes 1. Decode the literal on 1 so the reply
	// on 3 can refer to it by the first dynamic index (62).
	const flags = zh2.FlagEndHeaders | zh2.FlagEndStream
	if err := input(t, c, fieldsWire(1, flags, []zh2.Header{{Name: ":status", Value: "200"}, field})); err != nil {
		t.Fatal(err)
	}
	if err := input(t, c, wire(zh2.FrameHeaders, flags, 3, []byte{0x88, 0xbe})); err != nil {
		t.Fatal(err)
	}
	if replies != 1 {
		t.Fatalf("delivered %d responses", replies)
	}
}

func TestClientBufferedResponseBoundary(t *testing.T) {
	ack := wire(zh2.FrameSettings, zh2.FlagACK, 0, nil)
	reply := wire(zh2.FrameHeaders, zh2.FlagEndStream|zh2.FlagEndHeaders, 1, []byte{0x88})
	span := append(bytes.Clone(ack), reply...)
	for pending := 0; pending <= len(span); pending++ {
		for split := 0; split <= len(span); split++ {
			replies := 0
			c, _, _, out := preparedOpening(t, zh2.Options{
				OnComplete: returning(t),
				OnHeaders:  func(zh2.StreamRef, []zh2.Header, bool) { replies++ },
			})
			if err := acceptOpening(out, pending); err != nil {
				t.Fatal(err)
			}
			// A later record of this output cannot move the original boundary.
			if err := out.Accept(); err != nil {
				t.Fatal(err)
			}
			if err := out.Advance(len(out.Bytes()), nil); err != nil {
				t.Fatal(err)
			}
			err := input(t, c, span[:split])
			if err == nil {
				err = input(t, c, span[split:])
			}
			if pending > len(ack) {
				if err != zh2.ErrProtocolError || replies != 0 {
					t.Fatalf("early reply: pending=%d split=%d replies=%d err=%v", pending, split, replies, err)
				}
			} else if err != nil || replies != 1 {
				t.Fatalf("later reply: pending=%d split=%d replies=%d err=%v", pending, split, replies, err)
			}
		}
	}
}

func TestClientBufferedOpeningService(t *testing.T) {
	wakes := 0
	c := core(t, zh2.ClientRole, zh2.Options{OnComplete: returning(t), Wake: func() { wakes++ }})
	if err := input(t, c, wire(zh2.FrameSettings, 0, 0, nil)); err != nil {
		t.Fatal(err)
	}
	outputs(t, c)
	first, _, err := c.Request(requestFields, false)
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	ping := wire(zh2.FramePing, 0, 0, []byte("12345678"))
	if err := acceptOpening(out, len(ping)+1); err != nil {
		t.Fatal(err)
	}
	if err := out.Advance(len(out.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	next, _, err := c.Request(requestFields, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.SendData([]byte("a"), true); err != nil {
		t.Fatal(err)
	}
	if f := outputs(t, c); len(f) != 1 || f[0].Type != zh2.FrameData || f[0].StreamID != first.ID() {
		t.Fatalf("established stream work: %+v", f)
	}
	// The first byte of the extension was also present at admission.
	extension := wire(0xee, 0, 0, nil)
	span := append(ping, extension...)
	if n, err := c.Input(span, 1); n != len(ping) || err != iox.ErrMore {
		t.Fatalf("first quantum: n=%d err=%v", n, err)
	}
	if f := outputs(t, c); len(f) != 1 || f[0].Type != zh2.FramePing || !f[0].HasFlag(zh2.FlagACK) {
		t.Fatalf("control work: %+v", f)
	}
	wakes = 0
	if n, err := c.Input(extension[:1], 1); n != 1 || err != iox.ErrWouldBlock || wakes == 0 {
		t.Fatalf("last older byte: n=%d err=%v wakes=%d", n, err, wakes)
	}
	// The remaining bytes still belong to the host but arrived after stream 1 opened.
	out, err = c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	if f, _, err := zh2.ParseFrame(out.Bytes()); err != nil || f.Type != zh2.FrameHeaders || f.StreamID != next.ID() {
		t.Fatalf("second opening: %+v err=%v", f, err)
	}
	if err := acceptOpening(out, len(extension)-1); err != nil {
		t.Fatal(err)
	}
	if err := out.Advance(len(out.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	if err := input(t, c, extension[1:]); err != nil {
		t.Fatal(err)
	}
}

func TestBufferedOpeningProvisionedAllocations(t *testing.T) {
	c, err := zh2.NewConn(zh2.ClientRole, zh2.Options{OnComplete: returning(t)})
	if err != nil {
		t.Fatal(err)
	}
	settings := wire(zh2.FrameSettings, 0, 0, nil)
	reply := wire(zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, 1, []byte{0x88})
	span := append(bytes.Clone(settings), reply...)
	checkProvisionedAllocations(t, func() error {
		if err := c.Start(); err != nil {
			return err
		}
		if _, _, err := c.Request(requestFields, true); err != nil {
			return err
		}
		// Only the peer's SETTINGS precede the preface, SETTINGS and request.
		for range 3 {
			out, err := c.NextOutput()
			if err != nil {
				return err
			}
			if err := acceptOpening(out, len(settings)); err != nil {
				return err
			}
			if err := out.Advance(len(out.Bytes()), nil); err != nil {
				return err
			}
		}
		if _, err := c.Input(span, 2); err != nil {
			return err
		}
		c.Abort(nil)
		return c.Reuse(zh2.ClientRole)
	})
}
