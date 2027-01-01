// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"errors"
	"fmt"
	"io"
	"strconv"
	"testing"
	"time"

	"code.hybscloud.com/cove/step"
	"code.hybscloud.com/iox"
	"code.hybscloud.com/kont"
	"code.hybscloud.com/sess"
	"code.hybscloud.com/takt"
	"code.hybscloud.com/tempo"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
)

// A HEAD caller waits for the complete response. The final status can
// precede END_STREAM. An interruption before then has its own result.
type replyKind uint8

const (
	waiting replyKind = iota
	answered
	requestFailed
	streamReset
	parentClosed
)

type headReply struct {
	kind      replyKind
	status    int
	resetCode uint32
	cause     error
}

type headEvent struct {
	stream       zh2.StreamRef
	status       int
	end          bool
	interruption headReply
}

type responseStatus struct {
	stream zh2.StreamRef
	status int
	reply  headReply
}

func (r responseStatus) Step(e headEvent) responseStatus {
	if r.stream != e.stream || r.reply.kind != waiting {
		return r
	}
	if e.interruption.kind != waiting {
		r.reply = e.interruption
		return r
	}
	if e.status >= 200 {
		r.status = e.status
	}
	if e.end {
		r.reply = headReply{kind: answered, status: r.status}
	}
	return r
}

func (r responseStatus) Observe() headReply { return r.reply }

func headRole(fields []zh2.Header) kont.Expr[*headReply] {
	return sess.ExprSendThen(fields, sess.ExprRecvBind(sess.ExprCloseDone[*headReply]))
}

type headCall struct {
	binding  *h2urex.Binding
	endpoint urex.Endpoint
	stream   zh2.StreamRef
	ticket   zh2.Ticket
	reply    func() headReply
	parent   *headReply
	result   headReply // Owned by this call. Immutable once its single receive succeeds.
}

// A guard can return the same sentinel as a missing endpoint. Check the
// original attachment immediately, before an abort can change the answer.
func (c *headCall) lostEndpoint(err error) bool {
	if err != zh2.ErrStale {
		return false
	}
	_, attached := c.binding.Connection(c.endpoint)
	return !attached
}

func (c *headCall) Dispatch(op kont.Operation) (kont.Resumed, error) {
	switch op.(type) {
	case sess.Recv[*headReply]:
		reply := c.reply()
		if reply.kind == waiting {
			reply = *c.parent
		}
		if reply.kind == waiting {
			return nil, iox.ErrWouldBlock
		}
		c.result = reply
		return &c.result, nil
	case sess.Close:
		return struct{}{}, nil // Only this role ends. The other caller owns its own wait.
	default:
		panic("unexpected HEAD session operation")
	}
}

func TestNativeResponseSessions(t *testing.T) {
	for _, left := range []int{0, 204, 404} {
		for _, right := range []int{0, 204, 404} {
			t.Run(strconv.Itoa(left)+"-"+strconv.Itoa(right), func(t *testing.T) {
				p := startHeadPair(t)
				if right != 0 {
					p.headers(t, 1, right, true)
				}
				if left != 0 {
					p.headers(t, 0, left, true)
				}
				for i, status := range [2]int{left, right} {
					if status == 0 {
						p.pending(t, i)
						status = 204
						p.headers(t, i, status, true)
					}
					p.receive(t, i, headReply{kind: answered, status: status})
				}
			})
		}
	}
	t.Run("left-first", func(t *testing.T) {
		p := startHeadPair(t)
		p.headers(t, 0, 204, true)
		p.headers(t, 1, 404, false)
		p.pending(t, 1)
		p.receive(t, 0, headReply{kind: answered, status: 204})
		before := p.returned
		if _, err := p.peers[1].SendHeaders([]zh2.Header{{Name: "server-timing", Value: "db;dur=5"}}, true); err != nil {
			t.Fatal(err)
		}
		poll(t, p.runtime, func() bool { return !p.calls[1].stream.Valid() && p.returned == before+1 })
		p.receive(t, 1, headReply{kind: answered, status: 404})
	})
	t.Run("split", func(t *testing.T) {
		p := startHeadPair(t)
		p.headers(t, 0, 404, false)
		p.headers(t, 1, 200, false)
		p.pending(t, 0)
		p.pending(t, 1)
		for i := range p.peers {
			before := p.returned
			if _, err := p.peers[i].SendData(nil, true); err != nil {
				t.Fatal(err)
			}
			poll(t, p.runtime, func() bool { return !p.calls[i].stream.Valid() && p.returned == before+1 })
		}
		p.receive(t, 1, headReply{kind: answered, status: 200})
		p.receive(t, 0, headReply{kind: answered, status: 404})
	})
	t.Run("reset and close", func(t *testing.T) {
		p := startHeadPair(t)
		p.headers(t, 0, 200, false)
		p.headers(t, 1, 404, false)
		if err := p.peers[0].Reset(zh2.ErrCodeNoError); err != nil {
			t.Fatal(err)
		}
		poll(t, p.runtime, func() bool { return !p.calls[0].stream.Valid() })
		p.pending(t, 1)
		p.close(t, nil)
		p.receive(t, 1, headReply{kind: parentClosed})
		p.receive(t, 0, headReply{kind: streamReset, resetCode: zh2.ErrCodeNoError})
	})
	t.Run("completed before close", func(t *testing.T) {
		p := startHeadPair(t)
		p.headers(t, 0, 204, true)
		p.close(t, zh2.ErrClosed)
		p.receive(t, 1, headReply{kind: parentClosed, cause: zh2.ErrClosed})
		p.receive(t, 0, headReply{kind: answered, status: 204})
	})
	t.Run("peer limit after ticket return", func(t *testing.T) {
		p := new(headPair)
		p.runtime, p.binding = native(t, p.options(t))
		peer := clientPeer(t, p.runtime, 1)
		send := p.issueLeft(t, peer.LocalAddr().String())
		if f := peerOutput(t, p.runtime, peer); f.Type != zh2.FrameHeaders || f.StreamID != 1 {
			t.Fatalf("first opening: %+v", f)
		}
		// The command slot is free. Even a final status leaves the stream
		// open until END_STREAM, so retry the same send at both boundaries.
		p.blocked(t, send)
		peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders, 1, []byte{0x88})
		poll(t, p.runtime, func() bool { return p.observed == 1 })
		p.pending(t, 0)
		p.blocked(t, send)
		peerInput(t, peer, zh2.FrameData, zh2.FlagEndStream, 1, nil)
		poll(t, p.runtime, func() bool { return !p.calls[0].stream.Valid() })
		p.admit(t, 1, send)
		if f := peerOutput(t, p.runtime, peer); f.Type != zh2.FrameHeaders || f.StreamID != 3 {
			t.Fatalf("next opening: %+v", f)
		}
		peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, 3, []byte{0x89})
		poll(t, p.runtime, func() bool { return p.observed == 2 && p.returned == 2 })
		p.receive(t, 1, headReply{kind: answered, status: 204})
		p.receive(t, 0, headReply{kind: answered, status: 200})
	})
	t.Run("output ends before opening", func(t *testing.T) {
		// Keep peer output open after it sees the client's FIN.
		p := new(headPair)
		p.runtime, p.binding = native(t, p.options(t))
		peer := clientPeer(t, p.runtime, 2)
		p.issue(t, peer.LocalAddr().String())
		opts, err := p.binding.Configure(urex.DefaultRuntimeOptions())
		if err != nil {
			t.Fatal(err)
		}
		if err := opts.Stream.End(p.endpoint, urex.Output); err != nil {
			t.Fatal(err)
		}
		first := peerOutput(t, p.runtime, peer)
		if first.Type != zh2.FrameHeaders || first.StreamID != p.calls[0].stream.ID() {
			t.Fatalf("first request: %+v", first)
		}
		n := pollPeer(t, p.runtime, func() (int64, error) { return io.Copy(io.Discard, peer) })
		if n != 0 || p.client.Closed() || p.returned != 2 {
			t.Fatalf("extra bytes=%d closed=%t returned=%d", n, p.client.Closed(), p.returned)
		}
		p.receive(t, 1, headReply{kind: requestFailed, cause: zh2.ErrClosed})
		p.pending(t, 0)
		peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream,
			first.StreamID, []byte{0x89}) // Indexed :status 204.
		poll(t, p.runtime, func() bool { return p.observed == 1 })
		p.receive(t, 0, headReply{kind: answered, status: 204})
	})
	t.Run("reset before opening", func(t *testing.T) {
		p := issueHeadPair(t)
		if err := p.calls[1].stream.Reset(zh2.ErrCodeCancel); err != nil {
			t.Fatal(err)
		}
		p.receive(t, 1, headReply{kind: streamReset, resetCode: zh2.ErrCodeCancel})
		p.pending(t, 0)
		p.close(t, nil)
		p.receive(t, 0, headReply{kind: parentClosed})
	})
	t.Run("reset while output is borrowed", func(t *testing.T) {
		p := new(headPair)
		policy := oneOutputRecord(t)
		p.runtime, p.binding = nativeWith(t, h2urex.Options{Residents: 1, Policy: policy,
			Check: policy.Check, Core: p.options(t)}, nil)
		peer := clientPeer(t, p.runtime, 2)
		p.issue(t, peer.LocalAddr().String())
		release := holdOutputRecord(t, p.runtime, p.binding, policy, p.client)
		before := policy.Stats().Pressure
		poll(t, p.runtime, func() bool { return policy.Stats().Pressure > before })
		c := &p.calls[1]
		if err := c.stream.Reset(zh2.ErrCodeCancel); err != nil {
			t.Fatal(err)
		}
		// OnReset has the reply. The binding still owns the private output.
		if r, ok := c.ticket.Observe(); !ok || r.Done || !c.stream.Valid() {
			t.Fatalf("expected an unsettled opening: live=%t result=%+v", ok, r)
		}
		p.receive(t, 1, headReply{kind: streamReset, resetCode: zh2.ErrCodeCancel})
		release()
		poll(t, p.runtime, func() bool { return p.returned == 2 && !c.stream.Valid() })
		p.pending(t, 0)
		p.close(t, nil)
		p.receive(t, 0, headReply{kind: parentClosed})
	})
	t.Run("parent closes before opening", func(t *testing.T) {
		p := issueHeadPair(t)
		p.close(t, nil)
		for i := range p.calls {
			p.receive(t, i, headReply{kind: parentClosed})
		}
	})
	t.Run("abandon before write", func(t *testing.T) {
		p := issueHeadPair(t)
		ticket := p.calls[1].ticket
		p.checkAbandon(t, 1)
		if r, ok := ticket.Observe(); !ok || r.Done || !p.calls[1].stream.Valid() {
			t.Fatalf("abandon changed the request: live=%t result=%+v", ok, r)
		}
		poll(t, p.runtime, func() bool { return len(p.peers) == 2 && p.returned == 2 })
		p.headers(t, 1, 404, true)
		if _, ok := ticket.Observe(); ok || p.calls[1].reply().kind != waiting {
			t.Fatal("late completion retained a ticket or restored an abandoned reply")
		}
		p.headers(t, 0, 204, true)
		p.receive(t, 0, headReply{kind: answered, status: 204})
	})
	t.Run("abandon ready reply", func(t *testing.T) {
		p := startHeadPair(t)
		p.headers(t, 0, 204, true)
		p.headers(t, 1, 404, true)
		p.checkAbandon(t, 0)
		p.receive(t, 1, headReply{kind: answered, status: 404})
	})
}

func TestNativeRequestGuardKeepsSend(t *testing.T) {
	p := new(headPair)
	opts := p.options(t)
	var cause error
	opts.Check = func(e zh2.Event) error {
		if e.Frontier == zh2.RequestFrontier {
			return cause
		}
		return nil
	}
	p.runtime, p.binding = native(t, opts)
	peer := clientPeer(t, p.runtime, 1)
	send := p.issueLeft(t, peer.LocalAddr().String())
	if f := peerOutput(t, p.runtime, peer); f.Type != zh2.FrameHeaders || f.StreamID != 1 {
		t.Fatal(f)
	}
	const final = zh2.FlagEndHeaders | zh2.FlagEndStream
	peerInput(t, peer, zh2.FrameHeaders, final, 1, []byte{0x88})
	poll(t, p.runtime, func() bool { return p.observed == 1 })

	// The owner rechecks the same send as the guard changes its decision.
	for _, refusal := range []error{
		io.ErrClosedPipe,
		zh2.ErrStale,
		fmt.Errorf("guard: %w", zh2.ErrStale),
		iox.ErrWouldBlock,
		errors.Join(iox.ErrWouldBlock, iox.ErrMore),
		errors.Join(iox.ErrMore, iox.ErrWouldBlock),
		iox.ErrMore,
		fmt.Errorf("guard: %w", iox.ErrMore),
		errors.Join(io.ErrClosedPipe, iox.ErrMore),
	} {
		cause = refusal
		next, err := p.send(t, 1, send)
		if err != refusal || next != send {
			t.Fatalf("refusal %v: same send=%t, error=%v", refusal, next == send, err)
		}
		if p.calls[1].lostEndpoint(err) || p.parent.kind != waiting {
			t.Fatalf("guard refusal %v retired a live endpoint", err)
		}
		if c := &p.calls[1]; c.stream != (zh2.StreamRef{}) || c.ticket != (zh2.Ticket{}) {
			t.Fatalf("refusal %v acquired a stream or ticket", refusal)
		}
	}
	cause = nil
	p.admit(t, 1, send)
	if f := peerOutput(t, p.runtime, peer); f.Type != zh2.FrameHeaders || f.StreamID != 3 {
		t.Fatal(f)
	}
	peerInput(t, peer, zh2.FrameHeaders, final, 3, []byte{0x89})
	poll(t, p.runtime, func() bool { return p.observed == 2 && p.returned == 2 })
	p.receive(t, 1, headReply{kind: answered, status: 204})
	p.receive(t, 0, headReply{kind: answered, status: 200})
}

// The peer allows one stream and no request payload. A pending HEAD send
// and an unread HEAD reply both survive the intervening CONNECT.
func TestNativeDeclinedConnectBetweenSessions(t *testing.T) {
	p := new(headPair)
	p.runtime, p.binding = native(t, p.options(t))
	peer := clientPeer(t, p.runtime, 1)
	peerInput(t, peer, zh2.FrameSettings, 0, 0, zh2.EncodeSettings([]zh2.Setting{
		{ID: zh2.SettingsEnableConnectProtocol, Value: 1},
		{ID: zh2.SettingsInitialWindowSize, Value: 0},
	}))
	if f := peerOutput(t, p.runtime, peer); f.Type != zh2.FrameSettings || !f.HasFlag(zh2.FlagACK) {
		t.Fatal(f)
	}
	send := p.issueLeft(t, peer.LocalAddr().String())
	if f := peerOutput(t, p.runtime, peer); f.Type != zh2.FrameHeaders || f.StreamID != 1 {
		t.Fatal(f)
	}
	fields := []zh2.Header{
		{Name: ":method", Value: "CONNECT"}, {Name: ":protocol", Value: "example"},
		{Name: ":scheme", Value: "http"}, {Name: ":authority", Value: peer.LocalAddr().String()},
		{Name: ":path", Value: "/room"}, {Name: "content-length", Value: "1"},
	}
	if _, _, err := p.binding.Request(p.endpoint, fields, false); err != iox.ErrWouldBlock {
		t.Fatalf("full peer limit: %v", err)
	}
	const final = zh2.FlagEndHeaders | zh2.FlagEndStream
	peerInput(t, peer, zh2.FrameHeaders, final, 1, []byte{0x88}) // 200
	poll(t, p.runtime, func() bool { return p.observed == 1 })
	s, ticket, err := p.binding.Request(p.endpoint, fields, false)
	if err != zh2.ErrHeaders || s != (zh2.StreamRef{}) || ticket != (zh2.Ticket{}) {
		t.Fatalf("positive CONNECT length: stream %d, error %v", s.ID(), err)
	}
	fields[len(fields)-1].Value = "0"
	s, _, err = p.binding.Request(p.endpoint, fields, false)
	if err != nil || s.ID() != 3 {
		t.Fatal(s.ID(), err)
	}
	if f := peerOutput(t, p.runtime, peer); f.Type != zh2.FrameHeaders || f.StreamID != 3 || f.HasFlag(zh2.FlagEndStream) {
		t.Fatal(f)
	}
	peerInput(t, peer, zh2.FrameHeaders, final, 3, []byte{8, 3, '4', '0', '3'})
	poll(t, p.runtime, func() bool { return p.observed == 2 && p.returned == 2 })
	p.blocked(t, send)
	if _, err := s.SendData(nil, true); err != nil {
		t.Fatal(err)
	}
	if f := peerOutput(t, p.runtime, peer); f.Type != zh2.FrameData || f.StreamID != 3 || len(f.Payload) != 0 || !f.HasFlag(zh2.FlagEndStream) {
		t.Fatal(f)
	}
	poll(t, p.runtime, func() bool { return p.returned == 3 && !s.Valid() })
	p.admit(t, 1, send)
	if f := peerOutput(t, p.runtime, peer); f.Type != zh2.FrameHeaders || f.StreamID != 5 {
		t.Fatal(f)
	}
	peerInput(t, peer, zh2.FrameHeaders, final, 5, []byte{0x89}) // 204
	poll(t, p.runtime, func() bool { return p.observed == 3 && p.returned == 4 })
	p.receive(t, 1, headReply{kind: answered, status: 204})
	p.receive(t, 0, headReply{kind: answered, status: 200})
}

// A parked application driver needs its own wake even when the binding
// can already see the peer reset. Keep an unrelated PING reply in front
// of the local reset so no write receipt can wake the second caller.
func TestNativeCrossingResetsWakeRequest(t *testing.T) {
	p := new(headPair)
	var pending *kont.Suspension[*headReply]
	attempts := 0
	work, err := urex.NewDriver(urex.DriverOptions{
		Step: func(_ time.Time, stopping bool) urex.DriverState {
			if !stopping && pending != nil {
				attempts++
				next, err := p.send(t, 1, pending)
				switch err {
				case iox.ErrWouldBlock:
					if next != pending {
						t.Fatal("refused send lost its continuation")
					}
				case nil:
					p.waits[1], pending = next, nil
				default:
					t.Fatal(err)
				}
			}
			return urex.DriverState{Retired: stopping}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	policy := oneOutputRecord(t)
	core := p.options(t)
	wakes := 0
	core.Wake = func() {
		wakes++
		_ = work.Wake()
	}
	opts := h2urex.Options{Residents: 1, Core: core, Policy: policy, Check: policy.Check}
	p.runtime, p.binding = nativeWith(t, opts, func(bind urex.Middleware) urex.Handler {
		return urex.Apply(urex.NoopHandler{}, work.Middleware(), bind)
	})
	peer := clientPeer(t, p.runtime, 1)
	send := p.issueLeft(t, peer.LocalAddr().String())
	if f := peerOutput(t, p.runtime, peer); f.Type != zh2.FrameHeaders || f.StreamID != 1 {
		t.Fatal(f)
	}
	release := holdOutputRecord(t, p.runtime, p.binding, policy, p.client)
	before := policy.Stats().Pressure
	peerInput(t, peer, zh2.FramePing, 0, 0, []byte("12345678"))
	poll(t, p.runtime, func() bool { return policy.Stats().Pressure > before })
	pending = send
	if err := p.calls[0].stream.Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	poll(t, p.runtime, func() bool { return attempts == 1 })
	if pending != send {
		t.Fatal("local reset released the opening early")
	}
	p.receive(t, 0, headReply{kind: streamReset, resetCode: zh2.ErrCodeCancel})
	wakes = 0
	peerInput(t, peer, zh2.FrameRSTStream, 0, 1, []byte{0, 0, 0, 8})
	poll(t, p.runtime, func() bool { return !p.calls[0].stream.Valid() })
	if wakes == 0 {
		t.Fatal("peer withdrew reset without waking the parked send")
	}
	poll(t, p.runtime, func() bool { return pending == nil })
	if attempts != 2 || p.calls[1].stream.ID() != 3 || p.returned != 1 {
		t.Fatalf("attempts=%d stream=%d returns=%d", attempts, p.calls[1].stream.ID(), p.returned)
	}
	release()
	if f := peerOutput(t, p.runtime, peer); f.Type != zh2.FramePing || !f.HasFlag(zh2.FlagACK) || string(f.Payload) != "12345678" {
		t.Fatal(f)
	}
	if f := peerOutput(t, p.runtime, peer); f.Type != zh2.FrameHeaders || f.StreamID != 3 {
		t.Fatal(f)
	}
	peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, 3, []byte{0x89})
	poll(t, p.runtime, func() bool { return p.observed == 1 && p.returned == 2 })
	p.receive(t, 1, headReply{kind: answered, status: 204})
}

// A request can be the application's only pending work even when the
// transport owns no stream, ticket or write receipt.
func TestNativeRevokedRequestWake(t *testing.T) {
	p := new(headPair)
	retries := 0
	work, err := urex.NewDriver(urex.DriverOptions{
		Step: func(_ time.Time, stopping bool) urex.DriverState {
			if !stopping && p.waits[0] != nil {
				retries++
				next, err := p.send(t, 0, p.waits[0])
				if !p.calls[0].lostEndpoint(err) || next != p.waits[0] || !p.abandon(0) {
					t.Fatalf("retry on revoked endpoint: %v", err)
				}
			}
			return urex.DriverState{Retired: stopping}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	policy := oneOutputRecord(t)
	core := p.options(t)
	wakes := 0
	core.Wake = func() {
		if p.waits[0] != nil {
			wakes++
			_ = work.Wake()
		}
	}
	opts := h2urex.Options{Residents: 1, Core: core, Policy: policy, Check: policy.Check}
	p.runtime, p.binding = nativeWith(t, opts, func(bind urex.Middleware) urex.Handler {
		return urex.Apply(urex.NoopHandler{}, work.Middleware(), bind)
	})
	peer := clientPeer(t, p.runtime, 0)
	poll(t, p.runtime, func() bool { return p.client != nil && policy.Stats().Used.Records == 0 })
	p.calls[0] = headCall{binding: p.binding, endpoint: p.endpoint}
	fields := []zh2.Header{{Name: ":method", Value: "HEAD"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: peer.LocalAddr().String()}, {Name: ":path", Value: "/"}}
	_, p.waits[0] = takt.Step(headRole(fields))
	if next, err := p.send(t, 0, p.waits[0]); err != iox.ErrWouldBlock || next != p.waits[0] {
		t.Fatalf("request at zero stream limit: %v", err)
	}
	host, err := p.binding.Configure(urex.DefaultRuntimeOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := host.Stream.Abort(p.endpoint); err != nil {
		t.Fatal(err)
	}
	if wakes != 0 || p.parent.kind != waiting {
		t.Fatal("transport finalization invoked application callbacks")
	}
	if _, attached := p.binding.Connection(p.endpoint); attached {
		t.Fatal("revoked endpoint still attached before OnClose")
	}
	poll(t, p.runtime, func() bool { return p.parent.kind == parentClosed })
	if wakes != 1 || p.parent.cause != zh2.ErrClosed {
		t.Fatalf("wakes=%d close=%v", wakes, p.parent.cause)
	}
	poll(t, p.runtime, func() bool { return p.waits[0] == nil })
	if retries != 1 || p.returned != 0 || p.observed != 0 {
		t.Fatalf("retries=%d tickets=%d responses=%d", retries, p.returned, p.observed)
	}
}

// A single SETTINGS frame lets the waiting HEAD caller open a stream,
// but leaves an upload in debt. The upload regains credit independently.
func TestNativeSettingsWindow(t *testing.T) {
	p := new(headPair)
	opts := p.options(t)
	opts.Streams = 3
	p.runtime, p.binding = native(t, opts)
	peer := clientPeer(t, p.runtime, 2)
	addr := peer.LocalAddr().String()
	next := func(typ uint8, id uint32) zh2.Frame {
		t.Helper()
		f := peerOutput(t, p.runtime, peer)
		if f.Type != typ || f.StreamID != id {
			t.Fatalf("stream %d type %d, got %+v", id, typ, f)
		}
		return f
	}
	send := p.issueLeft(t, addr)
	next(zh2.FrameHeaders, 1)
	request := []zh2.Header{
		{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: addr}, {Name: ":path", Value: "/upload"},
	}
	upload, _, err := p.binding.Request(p.endpoint, request, false)
	if err != nil {
		t.Fatal(err)
	}
	next(zh2.FrameHeaders, 3)
	poll(t, p.runtime, func() bool { return p.returned == 2 })
	if _, err := upload.SendData([]byte("abc"), false); err != nil {
		t.Fatal(err)
	}
	if f := next(zh2.FrameData, 3); string(f.Payload) != "abc" {
		t.Fatalf("upload prefix: %+v", f)
	}
	poll(t, p.runtime, func() bool { return p.returned == 3 })
	p.blocked(t, send)
	peerInput(t, peer, zh2.FrameSettings, 0, 0, zh2.EncodeSettings([]zh2.Setting{
		{ID: zh2.SettingsInitialWindowSize, Value: 0},
		{ID: zh2.SettingsMaxConcurrentStreams, Value: 0},
		{ID: zh2.SettingsInitialWindowSize, Value: 1<<31 - 1},
		{ID: zh2.SettingsMaxConcurrentStreams, Value: 3},
		{ID: zh2.SettingsInitialWindowSize, Value: 1},
	}))
	if f := next(zh2.FrameSettings, 0); !f.HasFlag(zh2.FlagACK) {
		t.Fatalf("missing ACK: %+v", f)
	}
	p.pending(t, 0)
	p.admit(t, 1, send)
	next(zh2.FrameHeaders, 5)
	poll(t, p.runtime, func() bool { return p.returned == 4 })
	if _, err := upload.SendData([]byte("de"), true); err != nil {
		t.Fatal(err)
	}
	// The first two bytes of credit repay the debt. Neither HEAD caller
	// needs the upload's final command slot to receive a response.
	peerInput(t, peer, zh2.FrameWindowUpdate, 0, 3, []byte{0, 0, 0, 2})
	peerInput(t, peer, zh2.FrameWindowUpdate, 0, 0, []byte{0, 0, 0, 1})
	peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, 5, []byte{0x89})
	poll(t, p.runtime, func() bool { return p.observed == 1 })
	p.receive(t, 1, headReply{kind: answered, status: 204})
	p.pending(t, 0)
	peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, 1, []byte{0x88})
	poll(t, p.runtime, func() bool { return p.observed == 2 })
	p.receive(t, 0, headReply{kind: answered, status: 200})
	if p.returned != 4 {
		t.Fatalf("upload completed without credit, returned=%d", p.returned)
	}
	peerInput(t, peer, zh2.FrameWindowUpdate, 0, 3, []byte{0, 0, 0, 1})
	if f := next(zh2.FrameData, 3); f.HasFlag(zh2.FlagEndStream) || string(f.Payload) != "d" {
		t.Fatalf("stream increment: %+v", f)
	}
	// The same command stalls again. This time SETTINGS supplies the last byte.
	peerInput(t, peer, zh2.FrameSettings, 0, 0, zh2.EncodeSettings([]zh2.Setting{
		{ID: zh2.SettingsInitialWindowSize, Value: 2},
	}))
	if f := next(zh2.FrameSettings, 0); !f.HasFlag(zh2.FlagACK) {
		t.Fatalf("missing second ACK: %+v", f)
	}
	if f := next(zh2.FrameData, 3); !f.HasFlag(zh2.FlagEndStream) || string(f.Payload) != "e" {
		t.Fatalf("upload suffix: %+v", f)
	}
	peerInput(t, peer, zh2.FrameHeaders, zh2.FlagEndHeaders|zh2.FlagEndStream, 3, []byte{0x89})
	poll(t, p.runtime, func() bool { return p.returned == 5 && !upload.Valid() })
}

type headPair struct {
	runtime            *urex.Runtime
	binding            *h2urex.Binding
	endpoint           urex.Endpoint
	client             *zh2.Conn
	peers              []zh2.StreamRef
	calls              [2]headCall
	waits              [2]*kont.Suspension[*headReply]
	history            tempo.Product[responseStatus, responseStatus, headEvent, headReply, headReply]
	parent             headReply
	observed, returned int
}

func (p *headPair) track(i int, stream zh2.StreamRef) {
	// The other call can already have a reply when a command slot opens.
	left, right := p.history.Parts()
	if i == 0 {
		left = responseStatus{stream: stream}
	} else {
		right = responseStatus{stream: stream}
	}
	p.history = tempo.Both(left, right)
}

func (p *headPair) complete(t *testing.T, ticket zh2.Ticket) {
	t.Helper()
	r, ok := ticket.Observe()
	if !ok || !r.Done {
		t.Fatalf("invalid completion: %+v, live=%t", r, ok)
	}
	matched := false
	for i := range p.calls {
		c := &p.calls[i]
		if c.ticket != ticket {
			continue
		}
		c.ticket = zh2.Ticket{}
		matched = true
		// OnReset carries the code. OnClose carries the parent's exact cause.
		// A failed opening on a live parent can be the only observation.
		if r.Err != nil && r.Err != zh2.ErrStreamReset && !p.client.Closed() {
			p.history = p.history.Step(headEvent{stream: c.stream,
				interruption: headReply{kind: requestFailed, cause: r.Err}})
		}
		break
	}
	if !matched && r.Err != nil {
		t.Errorf("server command: %+v", r)
	}
	if err := ticket.Return(); err != nil {
		t.Fatal(err)
	}
	p.returned++
}

func (p *headPair) options(t *testing.T) zh2.Options {
	return zh2.Options{Streams: 2, Commands: 1,
		OnReady: func(c *zh2.Conn) {
			if c.Role() == zh2.ClientRole {
				p.client = c
				p.endpoint, _ = p.binding.Endpoint(c)
			}
		},
		OnHeaders: func(s zh2.StreamRef, fields []zh2.Header, end bool) {
			if s.Connection().Role() == zh2.ServerRole {
				p.peers = append(p.peers, s)
				return
			}
			e := headEvent{stream: s, end: end}
			for _, h := range fields {
				if h.Name == ":status" {
					e.status, _ = strconv.Atoi(h.Value)
					break
				}
			}
			p.history = p.history.Step(e)
			p.observed++
		},
		OnData: func(s zh2.StreamRef, _ zh2.DataChunk, end bool) {
			p.history = p.history.Step(headEvent{stream: s, end: end})
		},
		OnReset: func(s zh2.StreamRef, code uint32) {
			p.history = p.history.Step(headEvent{stream: s,
				interruption: headReply{kind: streamReset, resetCode: code}})
		},
		OnClose: func(c *zh2.Conn, cause error) {
			if c.Role() == zh2.ClientRole {
				p.parent = headReply{kind: parentClosed, cause: cause}
			}
		},
		OnComplete: func(ticket zh2.Ticket) { p.complete(t, ticket) },
	}
}

func issueHeadPair(t *testing.T) *headPair {
	t.Helper()
	p := new(headPair)
	p.runtime, p.binding = native(t, p.options(t))
	addr := listen(t, p.runtime)
	if _, err := p.runtime.Connect("tcp4", addr); err != nil {
		t.Fatal(err)
	}
	p.issue(t, addr)
	return p
}

func (p *headPair) issue(t *testing.T, addr string) {
	t.Helper()
	p.admit(t, 1, p.issueLeft(t, addr))
}

// issueLeft returns the right caller's suspended send once the left
// caller has returned its ticket and freed the only command slot.
func (p *headPair) issueLeft(t *testing.T, addr string) *kont.Suspension[*headReply] {
	t.Helper()
	poll(t, p.runtime, func() bool { return p.endpoint != (urex.Endpoint{}) })
	p.calls = [2]headCall{
		{binding: p.binding, endpoint: p.endpoint, parent: &p.parent, reply: func() headReply { return p.history.Observe().Left }},
		{binding: p.binding, endpoint: p.endpoint, parent: &p.parent, reply: func() headReply { return p.history.Observe().Right }},
	}
	start := func(path string) *kont.Suspension[*headReply] {
		fields := []zh2.Header{{Name: ":method", Value: "HEAD"}, {Name: ":scheme", Value: "http"},
			{Name: ":authority", Value: addr}, {Name: ":path", Value: path}}
		_, send := takt.Step(headRole(fields))
		return send
	}
	p.admit(t, 0, start("/left"))
	right := start("/right")
	p.blocked(t, right)
	poll(t, p.runtime, func() bool { return p.returned == 1 })
	return right
}

// Request can return any guard error, including iox.ErrMore. Only an
// admitted request supplies the acknowledgement for this session send.
func (p *headPair) send(t *testing.T, i int, send *kont.Suspension[*headReply]) (*kont.Suspension[*headReply], error) {
	t.Helper()
	view := permittedHeadWait(t, send)
	fields := view.Op().(sess.Send[[]zh2.Header]).Value
	c := &p.calls[i]
	stream, ticket, err := c.binding.Request(c.endpoint, fields, true)
	if err != nil {
		return send, err
	}
	c.stream, c.ticket = stream, ticket
	p.track(i, stream)
	_, next := view.Resume(struct{}{})
	return next.Suspension, nil
}

func (p *headPair) blocked(t *testing.T, send *kont.Suspension[*headReply]) {
	t.Helper()
	if next, err := p.send(t, 1, send); next != send || err != iox.ErrWouldBlock {
		t.Fatalf("second send at capacity: same=%t err=%v", next == send, err)
	}
}

func (p *headPair) admit(t *testing.T, i int, send *kont.Suspension[*headReply]) {
	t.Helper()
	var err error
	p.waits[i], err = p.send(t, i, send)
	if err != nil || p.waits[i] == nil {
		t.Fatalf("request %d: %v", i, err)
	}
}

func startHeadPair(t *testing.T) *headPair {
	t.Helper()
	p := issueHeadPair(t)
	poll(t, p.runtime, func() bool { return len(p.peers) == 2 && p.returned == 2 })
	for i := range p.calls {
		p.headers(t, i, 103, false)
		p.pending(t, i)
	}
	return p
}

func (p *headPair) headers(t *testing.T, i, status int, end bool) {
	t.Helper()
	before, tickets := p.observed, p.returned
	if _, err := p.peers[i].SendHeaders([]zh2.Header{{Name: ":status", Value: strconv.Itoa(status)}}, end); err != nil {
		t.Fatal(err)
	}
	poll(t, p.runtime, func() bool { return p.observed == before+1 && p.returned == tickets+1 })
	if end && p.calls[i].stream.Valid() {
		t.Fatal("completed HEAD stream was still live before application delivery")
	}
}

func (p *headPair) close(t *testing.T, cause error) {
	t.Helper()
	p.client.Abort(cause)
	poll(t, p.runtime, func() bool { return p.parent.kind == parentClosed })
}

func (p *headPair) pending(t *testing.T, i int) {
	t.Helper()
	next, err := p.advance(t, i)
	if err != iox.ErrWouldBlock || next != p.waits[i] {
		t.Fatalf("pending receive %d: same=%t err=%v", i, next == p.waits[i], err)
	}
}

func (p *headPair) receive(t *testing.T, i int, want headReply) {
	t.Helper()
	closing, err := p.advance(t, i)
	if err != nil || closing == nil {
		t.Fatalf("receive %d: %v", i, err)
	}
	reply, next, err := takt.Advance(&p.calls[i], closing)
	if err != nil || next != nil || reply == nil || *reply != want {
		t.Fatalf("role %d returned %+v, want %+v, err=%v", i, reply, want, err)
	}
	if p.abandon(i) {
		t.Fatalf("delivered wait %d was still owned", i)
	}
}

func (p *headPair) checkAbandon(t *testing.T, i int) {
	t.Helper()
	wait := p.waits[i]
	deniedHeadWait(t, wait)
	if !p.abandon(i) || p.abandon(i) || p.calls[i].reply().kind != waiting {
		t.Fatalf("wait %d was not released exactly once", i)
	}
	if _, _, ok := wait.TryResume(&p.calls[i].result); ok {
		t.Fatalf("abandoned wait %d resumed", i)
	}
}

func hasGrant(granted bool) bool { return granted }

func deniedHeadWait(t *testing.T, wait *kont.Suspension[*headReply]) step.View[bool, *headReply] {
	t.Helper()
	view := step.Observe(false, wait)
	if view.Completed() || view.PendingIf(hasGrant) || view.Suspension != wait {
		t.Fatal("denial must preserve the pending wait without authorizing dispatch")
	}
	return view
}

func permittedHeadWait(t *testing.T, wait *kont.Suspension[*headReply]) step.View[bool, *headReply] {
	t.Helper()
	view := deniedHeadWait(t, wait).WithContext(true)
	if !view.PendingIf(hasGrant) || view.Suspension != wait {
		t.Fatal("new grant must authorize the same wait")
	}
	return view
}

func (p *headPair) advance(t *testing.T, i int) (*kont.Suspension[*headReply], error) {
	t.Helper()
	view := permittedHeadWait(t, p.waits[i])
	_, next, err := takt.AdvanceSuspension(&p.calls[i], view)
	if err == nil {
		p.releaseWait(i)
	}
	return next.Suspension, err
}

// The owner can stop waiting independently of the command and stream.
func (p *headPair) abandon(i int) bool {
	wait := p.waits[i]
	if wait == nil {
		return false
	}
	p.releaseWait(i)
	wait.Discard()
	return true
}

func (p *headPair) releaseWait(i int) {
	p.waits[i] = nil
	p.track(i, zh2.StreamRef{})
}

// Reusing the first stream's slot must leave the other caller's wait
// intact, even when the replacement finishes first.
func TestNativeStreamLookup(t *testing.T) {
	p := new(headPair)
	p.runtime, p.binding = native(t, p.options(t))
	peer := clientPeer(t, p.runtime, 2)
	addr := peer.LocalAddr().String()
	p.issue(t, addr)
	opening := func(id uint32) {
		t.Helper()
		if f := peerOutput(t, p.runtime, peer); f.Type != zh2.FrameHeaders || f.StreamID != id {
			t.Fatalf("opening %d: %+v", id, f)
		}
	}
	opening(1)
	opening(3)
	poll(t, p.runtime, func() bool { return p.returned == 2 })
	peerInput(t, peer, zh2.FrameRSTStream, 0, 1, []byte{0, 0, 0, 8})
	poll(t, p.runtime, func() bool { return !p.calls[0].stream.Valid() })
	p.pending(t, 1)

	fields := []zh2.Header{{Name: ":method", Value: "HEAD"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: addr}, {Name: ":path", Value: "/next"}}
	fresh, _, err := p.binding.Request(p.endpoint, fields, true)
	if err != nil {
		t.Fatal(err)
	}
	opening(5)
	if p.calls[0].stream.Valid() || !fresh.Valid() || fresh.ID() != 5 {
		t.Fatal("replacement changed the original stream identity")
	}
	const end = zh2.FlagEndHeaders | zh2.FlagEndStream
	peerInput(t, peer, zh2.FrameHeaders, end, 5, []byte{0x89}) // 204
	poll(t, p.runtime, func() bool { return p.observed == 1 && p.returned == 3 && !fresh.Valid() })
	p.pending(t, 1)
	peerInput(t, peer, zh2.FrameHeaders, end, 3, []byte{0x88}) // 200
	poll(t, p.runtime, func() bool { return p.observed == 2 })
	p.receive(t, 1, headReply{kind: answered, status: 200})
	p.receive(t, 0, headReply{kind: streamReset, resetCode: zh2.ErrCodeCancel})
}
