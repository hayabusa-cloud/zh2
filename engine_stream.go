// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

type streamSlot struct {
	stream                      Stream
	generation                  uint64
	used                        bool
	remoteHeaders, localHeaders bool
	connect                     bool
	reset                       bool
	localOpened, localEnded     bool // ordered host has admitted the opening HEADERS or local END_STREAM
	noResponseTrailers          bool
	pins                        int
	head, resetPending          bool
	remoteLength, received      int64
	localLength, sent           int64
	credit                      int32
	commandHead, commandTail    uint16 // unfinished command slots plus one, zero when empty
	resetCode                   uint32
}

// StreamRef identifies one stream. Copies refer to the same stream and become
// stale when the connection or stream slot is reused.
type StreamRef struct {
	conn               *Conn
	parent, generation uint64
	slot               int
	id                 uint32
}

func (c *Conn) ref(i int) StreamRef {
	return StreamRef{c, c.generation, c.streams[i].generation, i, c.streams[i].stream.ID}
}

// ID returns the immutable HTTP/2 stream identifier.
func (s StreamRef) ID() uint32 { return s.id }

// Connection returns the core that created this reference; check Valid before use.
func (s StreamRef) Connection() *Conn { return s.conn }

func (s StreamRef) lookup() *streamSlot {
	if s.conn == nil || s.parent != s.conn.generation {
		return nil
	}
	x := &s.conn.streams[s.slot]
	if !x.used || x.generation != s.generation {
		return nil
	}
	return x
}

// Valid reports whether the handle still refers to its stream on a live connection.
func (s StreamRef) Valid() bool { return s.lookup() != nil && !s.conn.Closed() }

// Tunnel reports whether the stream is in CONNECT tunnel mode on a live connection.
// The server enters this mode when it accepts a 2xx response for output. The
// client enters it after receiving and validating that response.
func (s StreamRef) Tunnel() bool {
	x := s.lookup()
	return x != nil && x.stream.Mode == StreamModeTunnel && !s.conn.Closed()
}

func (c *Conn) find(id uint32) int {
	for i := range c.streams {
		if c.streams[i].used && c.streams[i].stream.ID == id {
			return i
		}
	}
	return -1
}

// atPeerStreamLimit includes queued requests at admission and counts only
// transport-opened streams when deciding whether another opening can be sent.
func (c *Conn) atPeerStreamLimit(openedOnly bool) bool {
	needed := c.peer.MaxConcurrentStreams
	if needed == 0 {
		return true
	}
	if needed > uint32(len(c.streams)) {
		return false
	}
	for i := range c.streams {
		s := &c.streams[i]
		if s.used && (!openedOnly || s.localOpened) &&
			(s.stream.State != StreamClosed || s.resetPending || !s.reset && s.commandTail != 0) {
			needed--
			if needed == 0 {
				return true
			}
		}
	}
	return false
}

func (c *Conn) allocateStream(id uint32) int {
	slots := c.streams[:cap(c.streams)]
	for i := range slots {
		s := &slots[i]
		if s.used || s.generation == ^uint64(0) {
			continue
		}
		if i == len(c.streams) {
			c.streams = slots[:i+1]
		}
		gen := s.generation + 1
		*s = streamSlot{used: true, generation: gen, remoteLength: -1, localLength: -1,
			stream: Stream{ID: id, SendWindow: NewFlowWindow(int32(c.peer.InitialWindowSize)), RecvWindow: NewFlowWindow(c.initialRecvWindow())}}
		return i
	}
	return -1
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
	if s.stream.State == StreamClosed && s.commandTail == 0 && s.pins == 0 && !s.resetPending && (!c.out.live || c.out.stream != i) {
		s.used = false
	}
}
