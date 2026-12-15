// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

const tableBytes = 4096
const tableEntries = tableBytes / staticEntrySize

// After eviction, the surviving fields and the new field together use at
// most tableBytes octets and tableEntries positions. Both ranges advance
// in insertion order. Only their logical indices change on insertion.
type fieldRing struct {
	data             [tableBytes]byte
	fields           [tableEntries]fieldPosition
	next, count, end int
}

type fieldPosition struct {
	start, name, value uint16
}

// at takes a zero-based rank, newest first.
func (r *fieldRing) at(rank int) fieldPosition {
	return r.fields[(r.next-1-rank)&(tableEntries-1)]
}

func (r *fieldRing) add(h Header) {
	r.fields[r.next] = fieldPosition{uint16(r.end), uint16(len(h.Name)), uint16(len(h.Value))}
	r.next = (r.next + 1) & (tableEntries - 1)
	r.count++
	r.write(h.Name)
	r.write(h.Value)
}

func (r *fieldRing) write(s string) {
	n := copy(r.data[r.end:], s)
	if n < len(s) {
		copy(r.data[:], s[n:])
	}
	r.end = (r.end + len(s)) & (tableBytes - 1)
}

func (r *fieldRing) equal(start int, s string) bool {
	if start+len(s) <= len(r.data) {
		return string(r.data[start:start+len(s)]) == s
	}
	n := len(r.data) - start
	return string(r.data[start:]) == s[:n] && string(r.data[:len(s)-n]) == s[n:]
}

func (r *fieldRing) lookup(name, value string) (int, bool) {
	nameIndex := 0
	for i := range r.count {
		f := r.at(i)
		if int(f.name) != len(name) {
			continue
		}
		start := int(f.start)
		v := (start + len(name)) & (tableBytes - 1)
		// After finding a name, only an exact match can improve the result.
		possible := int(f.value) == len(value) && (len(value) == 0 ||
			r.data[(v+len(value)-1)&(tableBytes-1)] == value[len(value)-1])
		if nameIndex != 0 && !possible || !r.equal(start, name) {
			continue
		}
		if possible && r.equal(v, value) {
			return i + 1, false
		}
		if nameIndex == 0 {
			nameIndex = i + 1
		}
	}
	return nameIndex, nameIndex != 0
}

// read copies the requested parts directly into field-section storage.
// A literal can reference a name that its own insertion will evict.
func (r *fieldRing) read(dst []byte, rank uint64, full bool) ([]byte, Header, error) {
	if rank >= uint64(r.count) {
		return dst, Header{}, ErrHpackIndexBounds
	}
	f := r.at(int(rank))
	n := int(f.name)
	if full {
		n += int(f.value)
	}
	if n > cap(dst)-len(dst) {
		return dst, Header{}, ErrCapacity
	}
	b := dst[len(dst) : len(dst)+n]
	if k := copy(b, r.data[f.start:]); k < n {
		copy(b[k:], r.data[:])
	}
	return dst[:len(dst)+n], Header{borrowedString(b[:f.name]), borrowedString(b[f.name:])}, nil
}
