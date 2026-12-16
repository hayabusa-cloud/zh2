// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

// Only HEAD and CONNECT need distinct handling after request admission.
type methodKind uint8

const (
	methodOther methodKind = iota
	methodHead
	methodConnect
)

type streamSlot struct {
	stream                          Stream
	child                           [4]uint16 // stream lookup links, slot plus one or zero
	remoteRemaining, localRemaining int64     // content bytes left, or -1 when unrestricted
	credit                          int32
	resetCode                       uint32
	commandHead, commandTail        uint16 // unfinished command slots plus one, zero when empty

	pins                        uint8 // a delivery callback and at most one nested OnReset on this slot
	used, reset                 bool
	remoteHeaders, localHeaders bool
	method                      methodKind
	noResponseTrailers          bool
	localOpened, localEnded     bool // transport admitted the opening HEADERS or local END_STREAM
	requestHeld                 bool // client request still counted, independently of slot lifetime
	sendDebt                    bool // send window went negative and has not yet become positive
	withdrawOnEnd               bool // peer end can cancel a private reset after the local end
}

// A queued END_STREAM can set StreamClosed while the stream still needs
// credit or a reset. Even after HEADERS is accepted, the field block
// can still need CONTINUATION frames before the final write receipt.
func (s *streamSlot) closedForInput() bool {
	return s.stream.State == StreamClosed && (s.reset || s.localEnded || s.commandTail == 0)
}

// bodyRemaining checks only content bytes. Padding consumes flow credit separately.
func bodyRemaining(left int64, n int, end bool) (int64, bool) {
	if left < 0 {
		return left, true
	}
	left -= int64(n)
	return left, left >= 0 && (!end || left == 0)
}

// StreamRef identifies one stream. Copies refer to the same stream and become
// stale when the parent closes or the slot is released. Commands on a
// stale reference return [ErrStale].
type StreamRef struct {
	conn   *Conn
	parent uint64
	id     uint32
	slot   uint16
}

func (c *Conn) ref(i int) StreamRef {
	return StreamRef{c, c.generation, c.streams[i].stream.ID, uint16(i)}
}

// ID returns the immutable HTTP/2 stream identifier.
func (s StreamRef) ID() uint32 { return s.id }

// Connection returns the core that created this reference; check Valid before use.
func (s StreamRef) Connection() *Conn { return s.conn }

func (s StreamRef) lookup() *streamSlot {
	if s.conn == nil || s.conn.Closed() || s.parent != s.conn.generation {
		return nil
	}
	x := &s.conn.streams[s.slot]
	// Stream IDs never repeat within a connection incarnation.
	if !x.used || x.stream.ID != s.id {
		return nil
	}
	return x
}

// Valid reports whether the handle still refers to its stream on a live connection.
func (s StreamRef) Valid() bool { return s.lookup() != nil }

// Tunnel reports whether the stream is in CONNECT tunnel mode on a live connection.
// The server enters this mode when it accepts a 2xx response for output. The
// client enters it after receiving and validating that response.
func (s StreamRef) Tunnel() bool {
	x := s.lookup()
	return x != nil && x.stream.Mode == StreamModeTunnel
}

// The core only opens client-initiated streams. Their odd, 31-bit IDs
// leave 30 variable bits. Branch on two at a time, low bits first so
// consecutive IDs spread out. A path visits at most 16 occupied slots.
func (c *Conn) find(id uint32) int {
	link := c.streamRoot
	for key := id >> 1; link != 0; key >>= 2 {
		s := &c.streams[link-1]
		if s.stream.ID == id {
			return int(link - 1)
		}
		link = s.child[key&3]
	}
	return -1
}

func (c *Conn) linkStream(i int, id uint32) {
	edge := &c.streamRoot
	for key := id >> 1; *edge != 0; key >>= 2 {
		edge = &c.streams[*edge-1].child[key&3]
	}
	*edge = uint16(i + 1)
}

// Promote a descendant leaf by changing links only. Commands, loans and
// callbacks keep their original slots. Detach the leaf before copying the
// outgoing links since the leaf can be an immediate child.
func (c *Conn) unlinkStream(i int) {
	s := &c.streams[i]
	edge := &c.streamRoot
	for key := s.stream.ID >> 1; *edge != uint16(i+1); key >>= 2 {
		edge = &c.streams[*edge-1].child[key&3]
	}
	leaf := edge
descend:
	for {
		t := &c.streams[*leaf-1]
		for j := range t.child {
			if t.child[j] != 0 {
				leaf = &t.child[j]
				continue descend
			}
		}
		link := *leaf
		*leaf = 0
		if t != s {
			t.child = s.child
			*edge = link
		}
		return
	}
}

// A local reset takes over the client's opening until the reset is written
// or withdrawn. Queued requests reserve admission but do not block each other.
func (c *Conn) clientOpenings() uint32 {
	return uint32(c.openRequests) + uint32(c.resetSlots)
}

// The response can outlive the peer's last DATA. Drop the unsent stream
// grant now so it cannot reserve a turn for a later grant on another stream.
// Report a freed request even when a prepared update still holds the slot.
func (c *Conn) endReceive(i int) bool {
	c.takeCredit(i)
	return c.releaseClosedRequest(&c.streams[i])
}

// Release capacity before callbacks can submit more work. A reset revokes
// the request even if its last command still has a borrowed frame.
func (c *Conn) releaseClosedRequest(s *streamSlot) bool {
	if !s.requestHeld || s.stream.State != StreamClosed || !s.reset && s.commandTail != 0 {
		return false
	}
	s.requestHeld = false
	if s.localOpened {
		c.openRequests--
	} else {
		c.queuedRequests--
	}
	return true
}

func (c *Conn) allocateStream(id uint32) int {
	// Every recycled slot precedes the unused tail.
	i := c.streamHoles.First()
	if i >= 0 {
		c.streamHoles.Remove(i)
	} else {
		i = len(c.streams)
		if i == cap(c.streams) {
			return -1
		}
		c.streamHoles.Extend(i)
		c.candidates.Extend(i)
		c.resets.Extend(i)
		c.credits.Extend(i)
		c.streams = c.streams[:i+1]
	}
	c.streams[i] = streamSlot{used: true, remoteRemaining: -1, localRemaining: -1,
		stream: Stream{ID: id, SendWindow: NewFlowWindow(int32(c.peer.InitialWindowSize)), RecvWindow: NewFlowWindow(c.initialRecvWindow())}}
	c.linkStream(i, id)
	return i
}

func (c *Conn) pinStream(s *streamSlot) {
	s.pins++
	c.holds++
}

func (c *Conn) unpinStream(s *streamSlot) {
	s.pins--
	c.holds--
}

func (c *Conn) reap(i int) {
	s := &c.streams[i]
	if s.used && s.stream.State == StreamClosed && s.commandTail == 0 && s.pins == 0 && !c.resets.Has(i) && (!c.out.live || c.out.stream != i) {
		c.unlinkStream(i)
		s.used = false
		c.streamHoles.Add(i)
	}
}
