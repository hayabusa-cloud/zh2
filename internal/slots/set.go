// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

// Package slots tracks ordered subsets of fixed pools of up to 65,535 slots.
package slots

import "math/bits"

// Set stores one bit per slot and summarizes nonempty words.
// Pools of up to 64 slots fit in the root word.
type Set struct {
	root   uint64
	levels *[2][]uint64 // leaf words first
}

// Full returns a set containing every slot in [0, count).
func Full(count int) Set {
	p := Empty(count)
	if p.levels != nil {
		for _, words := range p.levels {
			if len(words) == 0 {
				break
			}
			for i := range words {
				words[i] = ^uint64(0) >> (64 - min(64, count-64*i))
			}
			count = len(words)
		}
	}
	p.root = ^uint64(0) >> (64 - count)
	return p
}

// Empty reserves space for count slots without setting any bits.
func Empty(count int) Set {
	var p Set
	if count > 64 {
		p.levels = new([2][]uint64)
		n := (count + 63) / 64
		p.levels[0] = make([]uint64, n)
		if n > 64 {
			p.levels[1] = make([]uint64, (n+63)/64)
		}
	}
	return p
}

// IsEmpty reports whether no slots are set.
func (p *Set) IsEmpty() bool { return p.root == 0 }

// First returns the lowest set slot or -1 if the set is empty.
func (p *Set) First() int {
	if p.IsEmpty() {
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

// Has reports membership for a slot in the initialized prefix.
func (p *Set) Has(i int) bool {
	if p.levels == nil {
		return p.root&(uint64(1)<<i) != 0
	}
	return p.levels[0][i/64]&(uint64(1)<<(i%64)) != 0
}

// UnsetWord returns the unset slots in [base, min(base+64, end)).
// The base must be word-aligned and inside the initialized prefix [0, end).
func (p *Set) UnsetWord(base, end int) uint64 {
	word := p.root
	if p.levels != nil {
		word = p.levels[0][base/64]
	}
	return ^word & (^uint64(0) >> max(0, base+64-end))
}

// FirstFrom returns the first set slot at or after start, wrapping to
// the lowest slot. It returns -1 for an empty set. The start position
// can equal the length of the initialized prefix.
func (p *Set) FirstFrom(start int) int {
	if p.root == 0 {
		return -1
	}
	if p.levels == nil {
		return firstBit(p.root, start)
	}
	leaves, groups := p.levels[0], p.levels[1]
	if i := suffixBit(leaves, start); i >= 0 {
		return i
	}
	word := (start + 63) / 64
	if len(groups) == 0 {
		word = firstBit(p.root, word)
	} else if i := suffixBit(groups, word); i >= 0 {
		word = i
	} else {
		group := firstBit(p.root, (word+63)/64)
		word = 64*group + bits.TrailingZeros64(groups[group])
	}
	return 64*word + bits.TrailingZeros64(leaves[word])
}

// A boundary starts a whole word, possibly outside the initialized
// prefix. Let the summary choose it. Only read a partial word here.
func suffixBit(words []uint64, start int) int {
	if offset := start % 64; offset != 0 {
		if rest := words[start/64] >> offset; rest != 0 {
			return start + bits.TrailingZeros64(rest)
		}
	}
	return -1
}

func firstBit(word uint64, start int) int {
	if rest := word >> start; rest != 0 {
		return start + bits.TrailingZeros64(rest)
	}
	return bits.TrailingZeros64(word)
}

// Reset starts a new empty prefix. Call Extend in order for each new
// position before adding it. Words outside that prefix can hold old bits.
func (p *Set) Reset() { p.root = 0 }

// Extend admits the next position i, initially absent. The first
// position of a word clears it before any bit can make it visible.
func (p *Set) Extend(i int) {
	if i%64 == 0 && p.levels != nil {
		p.levels[0][i/64] = 0
		if i%4096 == 0 && len(p.levels[1]) != 0 {
			p.levels[1][i/4096] = 0
		}
	}
}

// Add sets slot i.
func (p *Set) Add(i int) {
	if levels := p.levels; levels != nil {
		for _, words := range levels {
			if len(words) == 0 {
				break
			}
			group := i / 64
			before := words[group]
			words[group] |= uint64(1) << (i % 64)
			if before != 0 {
				return
			}
			i = group
		}
	}
	p.root |= uint64(1) << i
}

// Words visits nonempty words in slot order. The caller may clear
// bits in the current word. No other slot changes during a search.
func (p *Set) Words(yield func(int, uint64) bool) {
	if p.IsEmpty() {
		return
	}
	if p.levels == nil {
		yield(0, p.root)
		return
	}
	for root := p.root; root != 0; root &= root - 1 {
		i := bits.TrailingZeros64(root)
		if len(p.levels[1]) == 0 {
			if !yield(64*i, p.levels[0][i]) {
				return
			}
			continue
		}
		for group := p.levels[1][i]; group != 0; group &= group - 1 {
			j := 64*i + bits.TrailingZeros64(group)
			if !yield(64*j, p.levels[0][j]) {
				return
			}
		}
	}
}

// Remove drops a present slot. Only an empty word changes its parent.
func (p *Set) Remove(i int) {
	if levels := p.levels; levels != nil {
		for _, words := range levels {
			if len(words) == 0 {
				break
			}
			group := i / 64
			words[group] &^= uint64(1) << (i % 64)
			if words[group] != 0 {
				return
			}
			i = group
		}
	}
	p.root &^= uint64(1) << i
}
