// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import (
	"math/bits"

	"code.hybscloud.com/iox"
)

// Each bit marks an available slot or a nonempty child word. The default
// pool fits in root. Larger pools need one or two levels below it.
type commandSlots struct {
	root   uint64
	levels *[2][]uint64 // leaf words first
}

func newCommandSlots(count int) commandSlots {
	var p commandSlots
	if count > 64 {
		p.levels = new([2][]uint64)
		for h := range p.levels {
			n := (count + 63) / 64
			words := make([]uint64, n)
			for i := range words {
				words[i] = ^uint64(0) >> (64 - min(64, count-64*i))
			}
			p.levels[h] = words
			count = n
			if count <= 64 {
				break
			}
		}
	}
	p.root = ^uint64(0) >> (64 - count)
	return p
}

func (p *commandSlots) first() int {
	if p.root == 0 {
		return -1
	}
	i := bits.TrailingZeros64(p.root)
	if levels := p.levels; levels != nil {
		if groups := levels[1]; len(groups) != 0 {
			i = 64*i + bits.TrailingZeros64(groups[i])
		}
		i = 64*i + bits.TrailingZeros64(levels[0][i])
	}
	return i
}

// Toggle once on reservation and once on a return that can serve a new
// generation. A parent bit changes only when the child crosses empty.
func (p *commandSlots) toggle(i int) {
	if levels := p.levels; levels != nil {
		for _, words := range levels {
			if len(words) == 0 {
				break
			}
			group := i / 64
			before := words[group]
			after := before ^ (uint64(1) << (i % 64))
			words[group] = after
			if before != 0 && after != 0 {
				return
			}
			i = group
		}
	}
	p.root ^= uint64(1) << i
}

type command struct {
	generation                uint64
	streamGeneration          uint64
	stream, prev, next        uint16 // stream index, then unfinished command links (slot plus one)
	used, done, end           bool
	kind                      uint8
	err                       error
	data                      []byte
	headers                   []Header
	pos, written, wireWritten int
	order                     uint64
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
	return Result{x.done, true, x.written, x.wireWritten, x.err}, true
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
		t.conn.freeCommands.toggle(t.slot)
	}
	t.conn.holds--
	x.data, x.headers = x.data[:0], x.headers[:0]
	t.conn.wake()
	return nil
}

func (c *Conn) ticket(i int) Ticket { return Ticket{c, c.generation, c.commands[i].generation, i} }

// Guards cannot reenter the connection, so the selected slot stays available
// until this owner either rejects the command or reserves it.
func (c *Conn) availableCommand() int {
	if c.serial == ^uint64(0) {
		return -1
	}
	return c.freeCommands.first()
}

func (c *Conn) reserveCommand(slot, stream int, kind uint8, end bool) *command {
	x := &c.commands[slot]
	c.freeCommands.toggle(slot)
	data, headers, gen := x.data[:0], x.headers[:0], x.generation+1
	s := &c.streams[stream]
	c.serial++
	*x = command{used: true, generation: gen, stream: uint16(stream), streamGeneration: s.generation, prev: s.commandTail,
		kind: kind, end: end, data: data, headers: headers, order: c.serial}
	c.holds++
	s.commandTail = uint16(slot + 1)
	if x.prev != 0 {
		c.commands[x.prev-1].next = s.commandTail
	} else {
		s.commandHead = s.commandTail
	}
	return x
}

func (c *Conn) complete(i int, err error) {
	x := &c.commands[i]
	if x.done {
		return
	}
	x.done, x.err = true, err
	s := &c.streams[x.stream]
	// Reset can settle commands out of order. Unlink before exposing the
	// ticket to a completion callback, which may immediately reuse its slot.
	if x.prev != 0 {
		c.commands[x.prev-1].next = x.next
	} else {
		s.commandHead = x.next
	}
	if x.next != 0 {
		c.commands[x.next-1].prev = x.prev
	} else {
		s.commandTail = x.prev
	}
	c.reap(int(x.stream))
	if c.opts.OnComplete != nil {
		c.opts.OnComplete(c.ticket(i))
	}
}
