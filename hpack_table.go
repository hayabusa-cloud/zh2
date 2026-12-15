// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import "unsafe"

// Header represents a single HTTP header field.
type Header struct {
	Name  string
	Value string
}

// staticTable holds the predefined 61 entries per RFC 7541 Appendix A.
// Index 1 maps to staticTable[0].
var staticTable = [61]Header{
	{":authority", ""},
	{":method", "GET"},
	{":method", "POST"},
	{":path", "/"},
	{":path", "/index.html"},
	{":scheme", "http"},
	{":scheme", "https"},
	{":status", "200"},
	{":status", "204"},
	{":status", "206"},
	{":status", "304"},
	{":status", "400"},
	{":status", "404"},
	{":status", "500"},
	{"accept-charset", ""},
	{"accept-encoding", "gzip, deflate"},
	{"accept-language", ""},
	{"accept-ranges", ""},
	{"accept", ""},
	{"access-control-allow-origin", ""},
	{"age", ""},
	{"allow", ""},
	{"authorization", ""},
	{"cache-control", ""},
	{"content-disposition", ""},
	{"content-encoding", ""},
	{"content-language", ""},
	{"content-length", ""},
	{"content-location", ""},
	{"content-range", ""},
	{"content-type", ""},
	{"cookie", ""},
	{"date", ""},
	{"etag", ""},
	{"expect", ""},
	{"expires", ""},
	{"from", ""},
	{"host", ""},
	{"if-match", ""},
	{"if-modified-since", ""},
	{"if-none-match", ""},
	{"if-range", ""},
	{"if-unmodified-since", ""},
	{"last-modified", ""},
	{"link", ""},
	{"location", ""},
	{"max-forwards", ""},
	{"proxy-authenticate", ""},
	{"proxy-authorization", ""},
	{"range", ""},
	{"referer", ""},
	{"refresh", ""},
	{"retry-after", ""},
	{"server", ""},
	{"set-cookie", ""},
	{"strict-transport-security", ""},
	{"transfer-encoding", ""},
	{"user-agent", ""},
	{"vary", ""},
	{"via", ""},
	{"www-authenticate", ""},
}

// HPACK charges each entry for its decoded octets and 32 more bytes (§4.1).
const staticEntrySize = 32

// The standalone codecs retain strings. A connection owns its field bytes
// because the source command or decoded field section can be reused.
type dynamicTable struct {
	entries []Header
	size    uint32
	maxSize uint32
	ring    *fieldRing
}

func newBoundedTable() dynamicTable {
	return dynamicTable{ring: new(fieldRing), maxSize: tableBytes}
}

func (dt *dynamicTable) reset() {
	dt.ring.next, dt.ring.count, dt.ring.end = 0, 0, 0
	dt.size, dt.maxSize = 0, tableBytes
}

func borrowedString(b []byte) string { return unsafe.String(unsafe.SliceData(b), len(b)) }

// entrySize returns the HPACK size of a header entry: len(name) + len(value) + 32.
func entrySize(h Header) uint32 {
	return uint32(len(h.Name)) + uint32(len(h.Value)) + staticEntrySize
}

// add gives a field the newest index, evicting the oldest fields first.
func (dt *dynamicTable) add(h Header) {
	sz := entrySize(h)
	dt.evict(sz)
	if sz > dt.maxSize {
		return
	}
	if dt.ring != nil {
		dt.ring.add(h)
	} else {
		dt.entries = append(dt.entries, Header{})
		copy(dt.entries[1:], dt.entries[:len(dt.entries)-1])
		dt.entries[0] = h
	}
	dt.size += sz
}

// evict removes entries from the end until there is room for need bytes.
func (dt *dynamicTable) evict(need uint32) {
	if r := dt.ring; r != nil {
		for dt.size+need > dt.maxSize && r.count != 0 {
			r.count--
			last := r.at(r.count)
			dt.size -= uint32(last.name+last.value) + staticEntrySize
		}
		return
	}
	for dt.size+need > dt.maxSize && len(dt.entries) > 0 {
		last := dt.entries[len(dt.entries)-1]
		dt.size -= entrySize(last)
		dt.entries[len(dt.entries)-1] = Header{}
		dt.entries = dt.entries[:len(dt.entries)-1]
	}
}

// setMaxSize updates the dynamic table capacity and evicts as needed.
func (dt *dynamicTable) setMaxSize(maxSize uint32) {
	if dt.ring != nil {
		maxSize = min(maxSize, tableBytes)
	}
	dt.maxSize = maxSize
	dt.evict(0)
}

// lookup searches for a match. Returns (index, nameMatch).
// index is 1-based relative to the dynamic table (caller adds len(staticTable) for
// the combined index). nameMatch=true means the name matched but value
// did not.
func (dt *dynamicTable) lookup(name, value string) (int, bool) {
	if dt.ring != nil {
		return dt.ring.lookup(name, value)
	}
	nameIdx := -1
	for i, e := range dt.entries {
		if e.Name == name {
			if e.Value == value {
				return i + 1, false
			}
			if nameIdx < 0 {
				nameIdx = i + 1
			}
		}
	}
	if nameIdx >= 0 {
		return nameIdx, true
	}
	return 0, false
}

// staticLookup searches the static table for a match.
// Returns (index, nameOnly). Index is 1-based.
func staticLookup(name, value string) (int, bool) {
	nameIdx := 0
	for i, e := range &staticTable {
		if e.Name == name {
			if e.Value == value {
				return i + 1, false
			}
			if nameIdx == 0 {
				nameIdx = i + 1
			}
		}
	}
	if nameIdx > 0 {
		return nameIdx, true
	}
	return 0, false
}
