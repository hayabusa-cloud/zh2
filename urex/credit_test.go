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
	"strings"
	"testing"
	"time"

	"code.hybscloud.com/cove"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
)

// A peer controls both send windows and can hold the only native record.
type creditPeer struct {
	t       *testing.T
	rt      *urex.Runtime
	binding *h2urex.Binding
	policy  *urex.Policy[struct{}]
	peer    net.Conn
	stream  [12]zh2.StreamRef
	pending map[zh2.Ticket]int // expected DATA bytes by accepted command
}

func newCreditPeer(t *testing.T, last uint32) *creditPeer {
	t.Helper()
	p := &creditPeer{t: t, policy: oneOutputRecord(t), pending: make(map[zh2.Ticket]int)}
	core := zh2.Options{
		Streams: 5, Commands: 5, CommandBytes: zh2.DefaultInitialWindowSize,
		OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { p.stream[s.ID()] = s },
		OnComplete: func(ticket zh2.Ticket) {
			want, known := p.pending[ticket]
			r, ok := ticket.Observe()
			if !known || !ok || !r.Done || !r.Released || r.Err != nil || r.Written != want {
				t.Fatalf("completion %+v, expected %d bytes, pending=%t, valid=%t", r, want, known, ok)
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
			delete(p.pending, ticket)
		},
	}
	p.rt, p.binding = nativeWith(t, h2urex.Options{
		Residents: 1, Core: core, Policy: p.policy, Check: p.policy.Check,
	}, nil)
	p.peer = dialResident(t, listen(t, p.rt))
	for range 2 {
		if f := peerOutput(t, p.rt, p.peer); f.Type != zh2.FrameSettings {
			t.Fatal(f)
		}
	}
	peerInput(t, p.peer, zh2.FrameSettings, zh2.FlagACK, 0, nil)
	p.open(1, last)
	for id := uint32(1); id <= last; id += 2 {
		p.headers(id, false)
	}
	return p
}

func (p *creditPeer) open(first, last uint32) {
	p.t.Helper()
	peerRequests(p.t, p.peer, first, last)
	poll(p.t, p.rt, func() bool { return p.stream[last].Valid() })
}

func (p *creditPeer) headers(id uint32, end bool) {
	p.t.Helper()
	ticket, err := p.stream[id].SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, end)
	if err != nil {
		p.t.Fatal(err)
	}
	p.pending[ticket] = 0
	if f := peerOutput(p.t, p.rt, p.peer); f.Type != zh2.FrameHeaders || f.StreamID != id || f.HasFlag(zh2.FlagEndStream) != end {
		p.t.Fatal(f)
	}
}

func (p *creditPeer) send(id uint32, data []byte, end bool) zh2.Ticket {
	p.t.Helper()
	ticket, err := p.stream[id].SendData(data, end)
	if err != nil {
		p.t.Fatal(err)
	}
	p.pending[ticket] = len(data)
	return ticket
}

// Leave exactly keep connection bytes to divide among the other streams.
func (p *creditPeer) spend(keep int) {
	p.t.Helper()
	left := zh2.DefaultInitialWindowSize - keep
	p.send(1, make([]byte, left), true)
	for left > 0 {
		f := peerOutput(p.t, p.rt, p.peer)
		left -= len(f.Payload)
		if f.Type != zh2.FrameData || f.StreamID != 1 || len(f.Payload) == 0 || left < 0 ||
			f.HasFlag(zh2.FlagEndStream) != (left == 0) {
			p.t.Fatalf("initial DATA on %d, remaining %d", f.StreamID, left)
		}
	}
}

func (p *creditPeer) expect(id uint32, data string, end bool) {
	p.t.Helper()
	f := peerOutput(p.t, p.rt, p.peer)
	if f.Type != zh2.FrameData || f.StreamID != id || string(f.Payload) != data || f.HasFlag(zh2.FlagEndStream) != end {
		p.t.Fatalf("want DATA on %d (%d bytes, %.16q) end=%t, got type %d on %d (%d bytes, %.16q) flags=%x",
			id, len(data), data, end, f.Type, f.StreamID, len(f.Payload), f.Payload, f.Flags)
	}
}

func (p *creditPeer) grant(id, n uint32) {
	peerInput(p.t, p.peer, zh2.FrameWindowUpdate, 0, id, binary.BigEndian.AppendUint32(nil, n))
}

func (p *creditPeer) resize(n uint32) {
	settings := zh2.EncodeSettings([]zh2.Setting{{ID: zh2.SettingsInitialWindowSize, Value: n}})
	peerInput(p.t, p.peer, zh2.FrameSettings, 0, 0, settings)
}

func (p *creditPeer) ack() {
	p.t.Helper()
	if f := peerOutput(p.t, p.rt, p.peer); f.Type != zh2.FrameSettings || !f.HasFlag(zh2.FlagACK) {
		p.t.Fatalf("missing SETTINGS acknowledgment, got %+v", f)
	}
}

func (p *creditPeer) settled() bool { return len(p.pending) == 0 && p.policy.Stats().Used.Records == 0 }

// Make the prefix consume all of stream 3's window. Leave keep bytes
// of connection credit for the competing commands.
func (p *creditPeer) blockOlder(prefix string, keep int) {
	p.t.Helper()
	p.spend(keep + len(prefix))
	p.send(3, []byte(prefix), false)
	p.expect(3, prefix, false)
	p.resize(uint32(len(prefix)))
	p.ack()
	poll(p.t, p.rt, p.settled)
}

// Wait until the owner has chosen a frame and tried to borrow its record.
func (p *creditPeer) holdSelection(enqueue func()) func() {
	p.t.Helper()
	release := holdOutputRecord(p.t, p.rt, p.binding, p.policy, p.stream[3].Connection())
	before := p.policy.Stats().Pressure
	enqueue()
	poll(p.t, p.rt, func() bool { return p.policy.Stats().Pressure > before })
	return release
}

// The request proves the owner processed the preceding window change.
// Force another borrow attempt while that window still applies.
func (p *creditPeer) recheckAfter(id uint32) {
	p.t.Helper()
	p.open(id, id)
	before := p.policy.Stats().Pressure
	p.binding.Wake()
	poll(p.t, p.rt, func() bool { return p.policy.Stats().Pressure > before })
}

// The policy admits another record while the confirmed prefix is below
// 32,769 bytes. The preceding record can cross this threshold.
func TestNativeFieldBlockPolicy(t *testing.T) {
	var stream zh2.StreamRef
	var ticket zh2.Ticket
	var completed int
	allow := cove.Pullback(func(n int) bool { return n < 32769 }, func(urex.PolicyView[struct{}]) int {
		r, _ := ticket.Observe()
		return r.WireWritten
	})
	p := outputPolicy(t, 2, urex.PolicyRule[struct{}]{At: urex.SendFrontier, Check: allow})
	rt, _ := nativeWith(t, h2urex.Options{
		Residents: 1, Policy: p, Check: p.Check,
		Core: zh2.Options{
			Streams: 1, Commands: 1, Loans: 1, HeaderBytes: 65536,
			OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) { stream = s },
			OnComplete: func(got zh2.Ticket) {
				if got != ticket {
					t.Fatal("unexpected ticket")
				}
				completed++
			},
		},
	}, nil)
	peer, err := net.DialTimeout("tcp4", listen(t, rt), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if err := peer.SetReadDeadline(time.Now().Add(6 * time.Second)); err != nil {
		t.Fatal(err)
	}
	peerGET(t, rt, peer)
	poll(t, rt, func() bool { return stream.Valid() && p.Stats().Used.Records == 0 })
	fields := []zh2.Header{{Name: ":status", Value: "200"}, {Name: "x-long", Value: strings.Repeat("v", 40000)}}
	ticket, err = stream.SendHeaders(fields, true)
	if err != nil {
		t.Fatal(err)
	}
	poll(t, rt, func() bool { return completed != 0 })
	got := pollPeer(t, rt, func() ([]byte, error) { return io.ReadAll(peer) })
	// One full HEADERS frame, then 16 KiB of the first CONTINUATION.
	enc := zh2.NewHpackEncoder(4096)
	enc.SetHuffman(false)
	block := enc.Encode(nil, fields)
	const size = zh2.DefaultMaxFrameSize
	want := make([]byte, 2*zh2.FrameSize(size))
	n := zh2.EncodeFrame(want, zh2.FrameHeaders, zh2.FlagEndStream, 1, block[:size])
	zh2.EncodeFrame(want[n:], zh2.FrameContinuation, 0, 1, block[size:2*size])
	want = want[:n+size]
	r, ok := ticket.Observe()
	if !ok || !r.Done || !r.Released || r.Err != urex.ErrPolicyGuard || r.Written != 0 ||
		r.WireWritten != len(want) || completed != 1 || !bytes.Equal(got, want) {
		t.Fatalf("result %+v, %d completions, peer got %d bytes, want %d", r, completed, len(got), len(want))
	}
	if err := ticket.Return(); err != nil {
		t.Fatal(err)
	}
}

// A full DATA frame plus its header spans native records. Both windows
// pay for the payload once, even when the peer then removes all credit.
func TestNativeDataAcrossRecords(t *testing.T) {
	const n = zh2.DefaultMaxFrameSize
	p := newCreditPeer(t, 3)
	p.spend(n)
	p.resize(n)
	p.ack()
	poll(t, p.rt, p.settled)

	body := strings.Repeat("x", n)
	ticket := p.send(3, []byte(body+"y"), true)
	poll(t, p.rt, func() bool { return p.policy.Stats().Used.Records == 1 })
	p.resize(0)
	p.expect(3, body, false)
	p.ack()
	if r, ok := ticket.Observe(); !ok || r.Done || r.Written != n || r.WireWritten != zh2.FrameSize(n) {
		t.Fatalf("after first frame %+v, valid=%t", r, ok)
	}

	p.grant(0, 1)
	p.grant(3, n) // Repay the debt. The stream still has zero credit.
	p.open(5, 5)
	p.headers(5, true)
	p.grant(3, 1)
	p.expect(3, "y", true)
	poll(t, p.rt, p.settled)
}

// Stream 5 is selected while the older command on 3 is blocked. A new
// grant to 3 cannot replace that selection. A temporary reduction below
// two bytes can withdraw it, even if both windows recover before admission.
func TestNativePreparedDataAcrossGrants(t *testing.T) {
	for _, limit := range []uint32{2, 1} {
		name := "retained"
		if limit < 2 {
			name = "withdrawn"
		}
		t.Run(name, func(t *testing.T) {
			p := newCreditPeer(t, 5)
			p.blockOlder("ab", 2)
			var older, later zh2.Ticket
			release := p.holdSelection(func() {
				older = p.send(3, []byte("cd"), true)
				later = p.send(5, []byte("xy"), true)
			})
			p.grant(3, 2)
			p.resize(limit)
			p.recheckAfter(7)
			p.resize(2)
			p.open(9, 9)
			for _, ticket := range []zh2.Ticket{older, later} {
				if r, ok := ticket.Observe(); !ok || r.Done || r.Written != 0 || r.WireWritten != 0 {
					t.Fatalf("unadmitted DATA %+v, valid=%t", r, ok)
				}
			}
			release()
			if limit < 2 {
				p.ack()
				p.ack()
				p.expect(3, "cd", true)
				p.grant(0, 2)
				p.expect(5, "xy", true)
			} else {
				p.expect(5, "xy", true)
				p.ack()
				p.ack()
				p.grant(0, 2)
				p.expect(3, "cd", true)
			}
			p.headers(7, true)
			p.headers(9, true)
			poll(t, p.rt, p.settled)
		})
	}
}

// The same grants let either response finish with the last connection
// byte. Which ticket completes depends on when the owner selects DATA.
func TestNativeDataSharesLastByte(t *testing.T) {
	for _, early := range []bool{true, false} {
		name := "grant before selection"
		if early {
			name = "selection before grant"
		}
		t.Run(name, func(t *testing.T) {
			p := newCreditPeer(t, 5)
			p.blockOlder("a", 1)
			grant := func() {
				p.grant(3, 1)
				p.open(7, 7)
			}
			if !early {
				grant()
			}
			var first, second zh2.Ticket
			release := p.holdSelection(func() {
				first = p.send(3, []byte("b"), true)
				second = p.send(5, []byte("c"), true)
			})
			if early {
				grant()
			}
			release()

			waiting := second
			if early {
				p.expect(5, "c", true)
				waiting = first
			} else {
				p.expect(3, "b", true)
			}
			poll(t, p.rt, func() bool { return len(p.pending) == 1 })
			if r, ok := waiting.Observe(); !ok || r.Done || r.Written != 0 || r.WireWritten != 0 {
				t.Fatalf("waiting response %+v, valid=%t", r, ok)
			}
			p.grant(0, 1)
			if early {
				p.expect(3, "b", true)
			} else {
				p.expect(5, "c", true)
			}
			p.headers(7, true)
			poll(t, p.rt, p.settled)
		})
	}
}

// The two responses start and finish with room for both bytes. During
// the dip only the stream with the spare byte can send a full frame.
func TestNativeDataSelectionUsesStreamCredit(t *testing.T) {
	for _, tc := range []struct {
		name           string
		spare, restore uint32
	}{
		{"selected stream", 5, 7},
		{"other stream", 7, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newCreditPeer(t, 7)
			p.grant(5, 1)
			p.grant(7, 1)
			p.grant(tc.spare, 1)
			p.blockOlder("a", 2)
			release := p.holdSelection(func() {
				p.send(3, []byte("bc"), true)
				p.send(5, []byte("de"), true)
				p.send(7, []byte("fg"), true)
			})

			p.grant(3, 3)
			p.resize(0)
			p.recheckAfter(9)
			p.grant(tc.restore, 1)
			p.open(11, 11) // All three streams now have exactly two bytes.
			release()
			if tc.spare == 5 {
				p.expect(5, "de", true)
				p.ack()
			} else {
				p.ack()
				p.expect(3, "bc", true)
			}

			p.grant(0, 4)
			if tc.spare == 5 {
				p.expect(3, "bc", true)
			} else {
				p.expect(5, "de", true)
			}
			p.expect(7, "fg", true)
			p.headers(9, true)
			p.headers(11, true)
			poll(t, p.rt, p.settled)
		})
	}
}

func TestNativeEmptyDataAfterWindowReduction(t *testing.T) {
	p := newCreditPeer(t, 5)
	for _, id := range []uint32{1, 3} {
		p.send(id, []byte("x"), false)
		p.expect(id, "x", false)
	}
	p.resize(0)
	p.ack()

	// Streams 1 and 3 owe one byte. Stream 5 has never gone negative.
	waiting := p.send(1, nil, false)
	p.send(3, nil, true)
	p.send(5, nil, false)
	p.expect(3, "", true)
	p.expect(5, "", false)
	if r, ok := waiting.Observe(); !ok || r.Done || r.WireWritten != 0 {
		t.Fatalf("parked empty DATA: %+v, valid=%t", r, ok)
	}
	p.grant(1, 2)
	p.expect(1, "", false)
	poll(t, p.rt, p.settled)
}

// Both targets need two units of private credit. One owes a byte and
// has an older competitor. The other needs two fresh bytes. Alternate
// stream and connection grants to expose the different service histories.
func TestNativeSignedDataService(t *testing.T) {
	for _, debt := range []int{0, 1} {
		name := "two bytes"
		if debt != 0 {
			name = "one byte after debt"
		}
		t.Run(name, func(t *testing.T) {
			p := newCreditPeer(t, 7)
			p.spend(1 + debt)
			p.send(7, []byte("a"), debt == 0)
			p.expect(7, "a", debt == 0)
			if debt != 0 {
				p.send(3, []byte("x"), false)
				p.expect(3, "x", false)
			}
			p.resize(0)
			p.ack()
			p.grant(5, 1)
			if debt != 0 {
				p.send(7, []byte("b"), true)
			}
			target := p.send(3, []byte("xy")[debt:], true)
			younger := p.send(5, []byte("uv"), true)
			p.resize(1)
			p.ack()
			p.grant(0, 2)
			if debt == 0 {
				p.expect(3, "x", false)
				p.expect(5, "u", false)
			} else {
				p.expect(5, "uv", true)
			}
			p.resize(2)
			p.ack()
			p.grant(0, 1)
			waiting, written := younger, 1
			if debt == 0 {
				p.expect(3, "y", true)
			} else {
				p.expect(7, "b", true)
				waiting, written = target, 0
			}
			poll(t, p.rt, func() bool { return len(p.pending) == 1 })
			if r, ok := waiting.Observe(); !ok || r.Done || r.Written != written {
				t.Fatalf("remaining command %+v, want %d bytes, valid=%t", r, written, ok)
			}
			p.grant(0, 1)
			if debt == 0 {
				p.expect(5, "v", true)
			} else {
				p.expect(3, "y", true)
			}
			poll(t, p.rt, p.settled)
		})
	}
}
