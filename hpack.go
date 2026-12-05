// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import "errors"

// HPACK decoding errors.
var (
	ErrHpackIntegerOverflow = errors.New("zh2: hpack integer overflow")
	ErrHpackStringTruncated = errors.New("zh2: hpack string truncated")
	ErrHpackIndexZero       = errors.New("zh2: hpack index zero")
	ErrHpackIndexBounds     = errors.New("zh2: hpack index out of bounds")
	ErrHpackTableSizeLimit  = errors.New("zh2: hpack table size exceeds limit")
	ErrHpackTableSizeUpdate = errors.New("zh2: hpack dynamic table size update after field")
	ErrHpackTruncated       = errors.New("zh2: hpack field truncated")
)

// HpackEncoder encodes header fields using HPACK (RFC 7541).
type HpackEncoder struct {
	dynTable               dynamicTable
	pendingTableSizeUpdate bool
	pendingTableSize       uint32
	pendingMinTableSize    uint32
	huffman                bool
}

// NewHpackEncoder creates a new HPACK encoder with the given maximum
// dynamic table size.
func NewHpackEncoder(maxTableSize uint32) *HpackEncoder {
	return &HpackEncoder{
		dynTable: dynamicTable{maxSize: maxTableSize},
		huffman:  true,
	}
}

// SetMaxTableSize updates the encoder's dynamic table capacity.
// A size-update instruction will be emitted at the start of the
// next Encode call.
func (e *HpackEncoder) SetMaxTableSize(size uint32) {
	e.dynTable.setMaxSize(size)
	if !e.pendingTableSizeUpdate {
		e.pendingTableSizeUpdate = true
		e.pendingTableSize = size
		e.pendingMinTableSize = size
		return
	}
	if size < e.pendingMinTableSize {
		e.pendingMinTableSize = size
	}
	e.pendingTableSize = size
}

// SetHuffman controls whether the encoder uses Huffman coding for
// string literals. Huffman is enabled by default.
func (e *HpackEncoder) SetHuffman(enabled bool) {
	e.huffman = enabled
}

// Encode encodes headers into dst using HPACK. Returns the extended dst.
func (e *HpackEncoder) Encode(dst []byte, headers []Header) []byte {
	if e.pendingTableSizeUpdate {
		if e.pendingMinTableSize != e.pendingTableSize {
			dst = encodeInteger(dst, 0x20, 5, uint64(e.pendingMinTableSize))
		}
		dst = encodeInteger(dst, 0x20, 5, uint64(e.pendingTableSize))
		e.pendingTableSizeUpdate = false
	}
	for _, h := range headers {
		dst = e.encodeField(dst, h)
	}
	return dst
}

// encodeField encodes a single header field.
func (e *HpackEncoder) encodeField(dst []byte, h Header) []byte {
	idx, nameOnly := staticLookup(h.Name, h.Value)
	if idx > 0 && !nameOnly {
		return encodeInteger(dst, 0x80, 7, uint64(idx))
	}
	if dynamic, nameOnly := e.dynTable.lookup(h.Name, h.Value); dynamic > 0 {
		if !nameOnly {
			return encodeInteger(dst, 0x80, 7, uint64(dynamic+len(staticTable)))
		}
		if idx == 0 {
			idx = dynamic + len(staticTable)
		}
	}
	// A literal uses the lower static name index when both tables match it.
	dst = encodeInteger(dst, 0x40, 6, uint64(idx))
	if idx == 0 {
		dst = e.encodeString(dst, h.Name)
	}
	dst = e.encodeString(dst, h.Value)
	e.dynTable.add(h)
	return dst
}

// encodeString encodes an HPACK string literal, optionally Huffman-coded.
func (e *HpackEncoder) encodeString(dst []byte, s string) []byte {
	if e.huffman {
		hlen := HuffmanEncodedLen([]byte(s))
		dst = encodeInteger(dst, 0x80, 7, uint64(hlen))
		dst = HuffmanEncode(dst, []byte(s))
	} else {
		dst = encodeInteger(dst, 0x00, 7, uint64(len(s)))
		dst = append(dst, s...)
	}
	return dst
}

// encodeInteger encodes an HPACK integer with the given prefix mask and
// prefix bit width per RFC 7541 §5.1.
func encodeInteger(dst []byte, mask byte, prefixBits uint8, value uint64) []byte {
	maxPrefix := uint64(1<<prefixBits) - 1

	if value < maxPrefix {
		return append(dst, mask|byte(value))
	}

	dst = append(dst, mask|byte(maxPrefix))
	value -= maxPrefix
	for value >= 128 {
		dst = append(dst, byte(value&0x7F)|0x80)
		value >>= 7
	}
	dst = append(dst, byte(value))
	return dst
}

// HpackDecoder decodes HPACK-encoded header blocks.
type HpackDecoder struct {
	dynTable dynamicTable
	maxSize  uint32
	emitFunc func(Header)
}

// NewHpackDecoder creates a new HPACK decoder with the given maximum
// dynamic table size and a callback for decoded headers.
func NewHpackDecoder(maxTableSize uint32, emit func(Header)) *HpackDecoder {
	return &HpackDecoder{
		dynTable: dynamicTable{maxSize: maxTableSize},
		maxSize:  maxTableSize,
		emitFunc: emit,
	}
}

// SetMaxTableSize updates the decoder's dynamic table capacity.
func (d *HpackDecoder) SetMaxTableSize(size uint32) {
	d.maxSize = size
	d.dynTable.setMaxSize(size)
}

// Decode decodes an HPACK-encoded header block and emits each decoded
// header via the emit callback.
func (d *HpackDecoder) Decode(data []byte) error {
	seenField := false
	for len(data) > 0 {
		b := data[0]

		switch {
		case b&0x80 != 0:
			// §6.1 Indexed Header Field
			seenField = true
			idx, rest, err := decodeInteger(data, 7)
			if err != nil {
				return err
			}
			if idx == 0 {
				return ErrHpackIndexZero
			}
			h, err := d.lookupIndex(idx)
			if err != nil {
				return err
			}
			d.emitFunc(h)
			data = rest

		case b&0xC0 == 0x40:
			// §6.2.1 Literal with Incremental Indexing
			seenField = true
			idx, rest, err := decodeInteger(data, 6)
			if err != nil {
				return err
			}
			data = rest
			var name string
			if idx > 0 {
				h, lookErr := d.lookupIndex(idx)
				if lookErr != nil {
					return lookErr
				}
				name = h.Name
			} else {
				name, data, err = decodeString(data)
				if err != nil {
					return err
				}
			}
			value, rest2, err := decodeString(data)
			if err != nil {
				return err
			}
			h := Header{Name: name, Value: value}
			d.dynTable.add(h)
			d.emitFunc(h)
			data = rest2

		case b&0xF0 == 0x00:
			// §6.2.2 Literal without Indexing
			seenField = true
			idx, rest, err := decodeInteger(data, 4)
			if err != nil {
				return err
			}
			data = rest
			var name string
			if idx > 0 {
				h, lookErr := d.lookupIndex(idx)
				if lookErr != nil {
					return lookErr
				}
				name = h.Name
			} else {
				name, data, err = decodeString(data)
				if err != nil {
					return err
				}
			}
			value, rest2, err := decodeString(data)
			if err != nil {
				return err
			}
			d.emitFunc(Header{Name: name, Value: value})
			data = rest2

		case b&0xF0 == 0x10:
			// §6.2.3 Literal Never Indexed
			seenField = true
			idx, rest, err := decodeInteger(data, 4)
			if err != nil {
				return err
			}
			data = rest
			var name string
			if idx > 0 {
				h, lookErr := d.lookupIndex(idx)
				if lookErr != nil {
					return lookErr
				}
				name = h.Name
			} else {
				name, data, err = decodeString(data)
				if err != nil {
					return err
				}
			}
			value, rest2, err := decodeString(data)
			if err != nil {
				return err
			}
			d.emitFunc(Header{Name: name, Value: value})
			data = rest2

		case b&0xE0 == 0x20:
			// §6.3 Dynamic Table Size Update
			if seenField {
				return ErrHpackTableSizeUpdate
			}
			maxSize, rest, err := decodeInteger(data, 5)
			if err != nil {
				return err
			}
			if maxSize > uint64(d.maxSize) {
				return ErrHpackTableSizeLimit
			}
			d.dynTable.setMaxSize(uint32(maxSize))
			data = rest

		default:
			return ErrHpackTruncated
		}
	}
	return nil
}

// lookupIndex returns the header at the given 1-based HPACK index.
func (d *HpackDecoder) lookupIndex(idx uint64) (Header, error) {
	if idx == 0 {
		return Header{}, ErrHpackIndexZero
	}
	if idx <= uint64(len(staticTable)) {
		return staticTable[idx-1], nil
	}
	dynIdx := int(idx) - len(staticTable) - 1
	if dynIdx < 0 || dynIdx >= len(d.dynTable.entries) {
		return Header{}, ErrHpackIndexBounds
	}
	return d.dynTable.entries[dynIdx], nil
}

// decodeInteger decodes an HPACK integer with the given prefix bits.
// Returns the decoded value and the remaining data.
func decodeInteger(data []byte, prefixBits uint8) (uint64, []byte, error) {
	if len(data) == 0 {
		return 0, nil, ErrHpackTruncated
	}
	maxPrefix := uint64(1<<prefixBits) - 1
	value := uint64(data[0]) & maxPrefix
	data = data[1:]

	if value < maxPrefix {
		return value, data, nil
	}

	var shift uint8
	for {
		if len(data) == 0 {
			return 0, nil, ErrHpackTruncated
		}
		b := data[0]
		data = data[1:]
		value += uint64(b&0x7F) << shift
		if b&0x80 == 0 {
			break
		}
		shift += 7
		if shift > 56 {
			return 0, nil, ErrHpackIntegerOverflow
		}
	}
	return value, data, nil
}

// decodeString decodes an HPACK string literal.
// Returns the decoded string and the remaining data.
func decodeString(data []byte) (string, []byte, error) {
	if len(data) == 0 {
		return "", nil, ErrHpackStringTruncated
	}
	huffmanBit := data[0] & 0x80

	length, rest, err := decodeInteger(data, 7)
	if err != nil {
		return "", nil, err
	}

	if uint64(len(rest)) < length {
		return "", nil, ErrHpackStringTruncated
	}

	raw := rest[:length]
	rest = rest[length:]

	if huffmanBit != 0 {
		decoded, err := HuffmanDecode(nil, raw)
		if err != nil {
			return "", nil, err
		}
		return string(decoded), rest, nil
	}

	return string(raw), rest, nil
}
