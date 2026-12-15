// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import "code.hybscloud.com/iox"

type dataSlot struct {
	data             []byte
	generation       uint64
	n                int
	streamID         uint32
	credit           int32
	stream, nextFree uint16
	used             bool
}

// DataChunk is a callback-scoped DATA borrow. Retain copies it into separate
// provisioned storage, leaving raw input free to receive control frames.
type DataChunk struct {
	conn           *Conn
	parent, borrow uint64
	data           []byte
	credit         int32
	stream         uint16
}

// Bytes is valid only during OnData.
func (d DataChunk) Bytes() []byte { return d.data[:len(d.data):len(d.data)] }

// Retain admits at most one loan per callback. After the callback returns,
// Retain reports [ErrStale], including when the connection core is reused.
// If the loan pool is full, Retain returns [iox.ErrWouldBlock]. Before
// OnData returns, consume or copy the chunk, or return a loan you have
// finished reading and retry Retain on this chunk.
func (d DataChunk) Retain() (DataLoan, error) {
	c := d.conn
	if c == nil || d.parent != c.generation || d.borrow != c.borrow || c.borrowRetained {
		return DataLoan{}, ErrStale
	}
	i := int(c.freeLoan)
	if i >= len(c.loans) {
		return DataLoan{}, iox.ErrWouldBlock
	}
	x := &c.loans[i]
	c.freeLoan = x.nextFree
	x.used, x.generation = true, x.generation+1
	c.holds++
	x.n, x.credit, x.stream = copy(x.data, d.data), d.credit, d.stream
	x.streamID = c.streams[d.stream].stream.ID
	c.borrowRetained = true
	return DataLoan{c, c.generation, x.generation, i}, nil
}

// DataLoan retains a DATA payload and its complete flow-control charge until
// Return, including padding. It remains readable after parent closure.
type DataLoan struct {
	conn               *Conn
	parent, generation uint64
	slot               int
}

func (d DataLoan) lookup() *dataSlot {
	if d.conn == nil || d.parent != d.conn.generation {
		return nil
	}
	x := &d.conn.loans[d.slot]
	if !x.used || x.generation != d.generation {
		return nil
	}
	return x
}

// Bytes borrows retained data until Return.
func (d DataLoan) Bytes() []byte {
	x := d.lookup()
	if x == nil {
		return nil
	}
	return x.data[:x.n:x.n]
}

// Return restores receive capacity once. A live connection recovers the full
// charge. Stream credit goes to the originating incarnation while its receive
// direction is open. After connection closure, Return releases the loan storage.
func (d DataLoan) Return() error {
	x := d.lookup()
	if x == nil {
		return ErrStale
	}
	c := d.conn
	x.used = false
	c.holds--
	if x.generation != ^uint64(0) {
		x.nextFree = c.freeLoan
		c.freeLoan = uint16(d.slot)
	}
	if c.Closed() || x.credit == 0 {
		// Releasing storage wakes the owner. Only a live, positive
		// charge can make a WINDOW_UPDATE eligible.
		c.notifyOwner()
		return nil
	}
	stream := int(x.stream)
	if c.streams[stream].stream.ID != x.streamID {
		stream = -1
	}
	c.returnCredit(stream, x.credit)
	return nil
}

func (c *Conn) returnCredit(stream int, credit int32) {
	if c.Closed() {
		return
	}
	c.credit += credit
	if stream >= 0 && credit > 0 && c.streams[stream].stream.canRecvData() {
		s := &c.streams[stream]
		if s.credit == 0 {
			c.credits.Add(stream)
		}
		s.credit += credit
	}
	c.wake()
}

// takeCredit moves the accumulated grant to a prepared update or retires
// it when the receive direction closes.
func (c *Conn) takeCredit(i int) int32 {
	s := &c.streams[i]
	credit := s.credit
	if credit > 0 {
		c.credits.Remove(i)
		s.credit = 0
	}
	return credit
}

// A WINDOW_UPDATE cannot authorize DATA that already started arriving.
// Store the distance from the previous grant, or from the current frame
// start for the head. Grants at the same input position have zero gap.
type receiveGrant struct {
	gap    uint
	id     uint32
	credit int32
	stream int
}

func (c *Conn) deferCredit(x *outputState, pending int) {
	older := uint(c.inputN) + uint(pending)
	// The single output borrow reserves a place until first acceptance.
	i := c.grantHead + c.grantCount
	if i >= len(c.grants) {
		i -= len(c.grants)
	}
	g := &c.grants[i]
	*g = receiveGrant{gap: older - c.grantTail, stream: x.stream, credit: x.credit}
	if x.stream >= 0 {
		g.id = c.streams[x.stream].stream.ID
	}
	c.grantTail = older
	c.grantCount++
}

// A frame spends the windows at its first byte. Only its successor may
// spend grants passed while consuming the frame, including its header.
func (c *Conn) advanceGrants(n uint) {
	full := c.grantCount == len(c.grants)
	c.grantTail -= min(c.grantTail, n)
	for c.grantCount > 0 {
		g := &c.grants[c.grantHead]
		if g.gap > n {
			g.gap -= n
			break
		}
		n -= g.gap
		if g.stream < 0 {
			c.recvWindow += g.credit
		} else if s := &c.streams[g.stream]; s.used && s.stream.ID == g.id && s.stream.canRecvData() {
			s.stream.RecvWindow.size += g.credit
		}
		c.grantCount--
		c.grantHead++
		if c.grantHead == len(c.grants) {
			c.grantHead = 0
		}
	}
	if full && c.grantCount < len(c.grants) && (c.credit > 0 || !c.credits.IsEmpty()) {
		c.wake()
	}
}
