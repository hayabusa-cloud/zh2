// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import "code.hybscloud.com/iox"

type dataSlot struct {
	data             []byte
	generation       uint64
	used             bool
	nextFree         uint16
	stream           int
	streamGeneration uint64
	n                int
	credit           int32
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
// On pressure, the caller can still consume or copy the chunk during the callback.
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
	x.n, x.credit, x.stream = copy(x.data, d.data), d.credit, int(d.stream)
	x.streamGeneration = c.streams[d.stream].generation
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
	if c.Closed() {
		c.wake()
		return nil
	}
	stream := x.stream
	if c.streams[stream].generation != x.streamGeneration {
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
	if stream >= 0 && c.streams[stream].stream.canRecvData() {
		c.streams[stream].credit += credit
	}
	c.wake()
}
