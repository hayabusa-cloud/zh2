// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

// boundedDecoder keeps strings for one delivery separate from the mutable
// dynamic table. Table insertion cannot invalidate earlier fields in a block.
type boundedDecoder struct{ table dynamicTable }

func (d *boundedDecoder) lookup(dst []byte, index uint64, full bool) ([]byte, Header, error) {
	if index == 0 {
		return dst, Header{}, ErrHpackIndexZero
	}
	if index > uint64(len(staticTable)) {
		return d.table.ring.read(dst, index-uint64(len(staticTable))-1, full)
	}
	// Static strings survive every table change. Charge them against
	// the tail of dst so copied bytes stay contiguous at the front.
	h := staticTable[index-1]
	if !full {
		h.Value = ""
	}
	n := len(h.Name) + len(h.Value)
	if n > cap(dst)-len(dst) {
		return dst, Header{}, ErrCapacity
	}
	return dst[: len(dst) : cap(dst)-n], h, nil
}

func decodeBoundedString(src, dst []byte) ([]byte, []byte, string, error) {
	if len(src) == 0 {
		return nil, dst, "", ErrHpackTruncated
	}
	huffman := src[0]&0x80 != 0
	n, rest, err := decodeInteger(src, 7)
	if err != nil {
		return nil, dst, "", err
	}
	if n > uint64(len(rest)) {
		return nil, dst, "", ErrHpackStringTruncated
	}
	start := len(dst)
	if huffman {
		dst, err = decodeHuffmanBounded(dst, rest[:n])
	} else if n > uint64(cap(dst)-len(dst)) {
		err = ErrCapacity
	} else {
		dst = append(dst, rest[:n]...)
	}
	if err != nil {
		return nil, dst, "", err
	}
	return rest[n:], dst, borrowedString(dst[start:]), nil
}

func decodeHuffmanBounded(dst, src []byte) ([]byte, error) {
	return decodeHuffman(dst, src, true)
}

func (d *boundedDecoder) decode(src []byte, fields []Header, storage []byte) ([]Header, []byte, error) {
	fields, storage = fields[:0], storage[:0]
	seen := false
	for len(src) > 0 {
		b := src[0]
		if b&0xe0 == 0x20 {
			if seen {
				return fields, storage, ErrHpackTableSizeUpdate
			}
			n, rest, err := decodeInteger(src, 5)
			if err != nil {
				return fields, storage, err
			}
			if n > tableBytes {
				return fields, storage, ErrHpackTableSizeLimit
			}
			d.table.setMaxSize(uint32(n))
			src = rest
			continue
		}
		seen = true
		if len(fields) == cap(fields) {
			return fields, storage, ErrCapacity
		}
		prefix := uint8(4)
		indexed, insert := b&0x80 != 0, b&0xc0 == 0x40
		if indexed {
			prefix = 7
		} else if insert {
			prefix = 6
		}
		index, rest, err := decodeInteger(src, prefix)
		if err != nil {
			return fields, storage, err
		}
		src = rest
		var h Header
		if indexed || index != 0 {
			storage, h, err = d.lookup(storage, index, indexed)
		} else {
			src, storage, h.Name, err = decodeBoundedString(src, storage)
		}
		if err != nil {
			return fields, storage, err
		}
		if !indexed {
			src, storage, h.Value, err = decodeBoundedString(src, storage)
			if err != nil {
				return fields, storage, err
			}
		}
		if insert {
			d.table.add(h)
		}
		fields = append(fields, h)
	}
	return fields, storage, nil
}
