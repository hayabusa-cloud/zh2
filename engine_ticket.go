// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import "code.hybscloud.com/iox"

type command struct {
	generation      uint64
	order           uint64
	written         uint32 // DATA payload is bounded by CommandBytes
	stream          uint16
	prev, next      uint16 // unfinished on the same stream, slot plus one
	older, newer    uint16 // unfinished on the connection, slot plus one
	resetNext       uint16 // temporary link within a page during stream reset
	used, done, end bool
	kind            uint8
	err             error
	headers         []Header
	size, pos       int // DATA or encoded field block length and fully released payload prefix
	wireWritten     int
}

// Result separates logical completion from release of the command's source.
// Accepted commands copy their input, so Released is immediately true. Written
// counts DATA payload bytes; WireWritten includes framing. Both count exact
// local progress, including a partial frame reported with an error.
type Result struct {
	Done, Released       bool
	Written, WireWritten int
	Err                  error
}

// Ticket identifies an accepted command until Return. Return reclaims bounded
// command capacity only after completion; it does not cancel the command.
type Ticket struct {
	conn               *Conn
	parent, generation uint64
	slot               int
}

func (t Ticket) lookup() *command {
	if t.conn == nil || t.parent != t.conn.generation {
		return nil
	}
	x := &t.conn.commands[t.slot]
	if !x.used || x.generation != t.generation {
		return nil
	}
	return x
}

// Observe returns false for a stale ticket.
func (t Ticket) Observe() (Result, bool) {
	x := t.lookup()
	if x == nil {
		return Result{}, false
	}
	return Result{x.done, true, int(x.written), x.wireWritten, x.err}, true
}

// Return reclaims a completed command. Copies become stale together.
func (t Ticket) Return() error {
	x := t.lookup()
	if x == nil {
		return ErrStale
	}
	if !x.done {
		return iox.ErrWouldBlock
	}
	clear(x.headers)
	x.err = nil
	x.used = false
	if x.generation != ^uint64(0) {
		t.conn.freeCommands.Add(t.slot)
	}
	t.conn.holds--
	x.headers = x.headers[:0]
	// Completion already unlinked this command. Only admission gains capacity.
	t.conn.notifyOwner()
	return nil
}

func (c *Conn) ticket(i int) Ticket { return Ticket{c, c.generation, c.commands[i].generation, i} }

// Guards cannot reenter the connection, so the selected slot stays available
// until this owner either rejects the command or reserves it.
func (c *Conn) availableCommand() int {
	if c.serial == ^uint64(0) {
		return -1
	}
	return c.freeCommands.First()
}

// A new head or restored stream window can enable an older command.
func (c *Conn) markHead(stream int) commandGate {
	s := &c.streams[stream]
	gate := c.headGate(s)
	if gate != noCommand {
		c.candidates.Add(stream)
		c.commandCursor[gate] = c.older(c.commandCursor[gate], s.commandHead)
	}
	return gate
}

func (c *Conn) commandStart(slot int) int { return c.blockSize + slot*c.commandStride }

// The first frame header precedes the admitted bytes. Field names and
// values stay here while the encoder writes to the shared field block.
func (c *Conn) commandStorage(slot int) []byte {
	start := c.commandStart(slot)
	end := start + c.commandStride
	return c.output[start+frameHeaderSize : end : end]
}

func (c *Conn) reserveCommand(slot, stream int, kind uint8, payload []byte, end bool) *command {
	x := &c.commands[slot]
	c.freeCommands.Remove(slot)
	if kind == FrameData {
		copy(c.commandStorage(slot), payload)
	}
	s := &c.streams[stream]
	c.serial++
	*x = command{used: true, generation: x.generation + 1, stream: uint16(stream), prev: s.commandTail,
		kind: kind, end: end, size: len(payload), headers: x.headers[:0], order: c.serial, older: c.newest}
	c.holds++
	c.newest = uint16(slot + 1)
	if x.older != 0 {
		c.commands[x.older-1].newer = c.newest
	}
	s.commandTail = c.newest
	if x.prev != 0 {
		c.commands[x.prev-1].next = s.commandTail
	} else {
		s.commandHead = s.commandTail
		c.markHead(stream)
	}
	return x
}

// Once admission stops, callbacks can only shrink the unfinished set.
// Its sole member is already in slot order, even if it awaits a receipt.
func (c *Conn) commandRange() (uint16, uint16) {
	last := c.newest
	if last == 0 {
		return 0, 0
	}
	if c.commands[last-1].older == 0 {
		return last - 1, last
	}
	return 0, uint16(len(c.commands))
}

func (c *Conn) complete(i int, err error) {
	x := &c.commands[i]
	if x.done {
		return
	}
	x.done, x.err = true, err
	s := &c.streams[x.stream]
	// Unlink from both orders before a callback can reuse this slot.
	// A reset or a blocked sibling can settle commands out of order.
	for gate := range c.commandCursor {
		if c.commandCursor[gate] == uint16(i+1) {
			c.commandCursor[gate] = x.newer
		}
	}
	if x.older != 0 {
		c.commands[x.older-1].newer = x.newer
	}
	if x.newer != 0 {
		c.commands[x.newer-1].older = x.older
	} else {
		c.newest = x.older
	}
	if x.prev != 0 {
		c.commands[x.prev-1].next = x.next
	} else {
		s.commandHead = x.next
		if x.next != 0 {
			c.markHead(int(x.stream))
		}
	}
	if x.next != 0 {
		c.commands[x.next-1].prev = x.prev
	} else {
		s.commandTail = x.prev
	}
	c.releaseClosedRequest(s)
	c.reap(int(x.stream))
	if c.opts.OnComplete != nil {
		c.opts.OnComplete(c.ticket(i))
	}
}
