// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

// boundedDecoder keeps strings for one delivery separate from the mutable
// dynamic table. Table insertion cannot invalidate earlier fields in a block.
type boundedDecoder struct{ table dynamicTable }

func (d *boundedDecoder) lookup(index uint64) (Header, error) {
	if index == 0 {
		return Header{}, ErrHpackIndexZero
	}
	if index <= uint64(len(staticTable)) {
		return staticTable[index-1], nil
	}
	index -= uint64(len(staticTable)) + 1
	if index >= uint64(len(d.table.entries)) {
		return Header{}, ErrHpackIndexBounds
	}
	return d.table.entries[index], nil
}

func appendBounded(dst []byte, s string) ([]byte, string, error) {
	if len(s) > cap(dst)-len(dst) {
		return dst, "", ErrCapacity
	}
	n := len(dst)
	dst = append(dst, s...)
	return dst, borrowedString(dst[n:]), nil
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
			if n > 4096 {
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
			h, err = d.lookup(index)
			if err != nil {
				return fields, storage, err
			}
			storage, h.Name, err = appendBounded(storage, h.Name)
			if err != nil {
				return fields, storage, err
			}
		} else {
			src, storage, h.Name, err = decodeBoundedString(src, storage)
			if err != nil {
				return fields, storage, err
			}
		}
		if indexed {
			storage, h.Value, err = appendBounded(storage, h.Value)
		} else {
			src, storage, h.Value, err = decodeBoundedString(src, storage)
		}
		if err != nil {
			return fields, storage, err
		}
		if insert {
			d.table.add(h)
		}
		fields = append(fields, h)
	}
	return fields, storage, nil
}
