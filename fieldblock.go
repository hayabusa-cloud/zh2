// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import "errors"

// ErrFieldBlockInterleave indicates an attempt to interleave frames from
// different streams while a field-block assembly is open.
var ErrFieldBlockInterleave = errors.New("zh2: field block interleave forbidden")

// ErrFieldBlockNotOpen indicates Continue was called without a preceding Begin.
var ErrFieldBlockNotOpen = errors.New("zh2: field block not open")

// ErrFieldBlockAlreadyOpen indicates Begin was called while a prior block
// is still open (missing END_HEADERS).
var ErrFieldBlockAlreadyOpen = errors.New("zh2: field block already open")

// HeadersKind distinguishes initial headers from trailers.
type HeadersKind uint8

const (
	HeadersInitial HeadersKind = iota
	HeadersTrailers
)

// FieldBlockAssembler reassembles HEADERS + CONTINUATION fragments into
// a complete field block per RFC 9113 §4.3. It enforces the rule that
// no interleaving frames from other streams are allowed while a field
// block is open.
type FieldBlockAssembler struct {
	streamID  uint32
	kind      HeadersKind
	endStream bool
	open      bool
	buf       []byte
}

// Begin starts a new field-block assembly from a HEADERS frame.
// fragment is the initial header block fragment; endHeaders indicates
// whether END_HEADERS was set (completing the block immediately).
func (a *FieldBlockAssembler) Begin(streamID uint32, kind HeadersKind, endStream bool, fragment []byte, endHeaders bool) error {
	if a.open {
		return ErrFieldBlockAlreadyOpen
	}
	a.streamID = streamID
	a.kind = kind
	a.endStream = endStream
	a.buf = append(a.buf[:0], fragment...)
	a.open = !endHeaders
	return nil
}

// Continue appends a CONTINUATION frame fragment. streamID must match
// the opening HEADERS stream.
func (a *FieldBlockAssembler) Continue(streamID uint32, fragment []byte, endHeaders bool) error {
	if !a.open {
		return ErrFieldBlockNotOpen
	}
	if streamID != a.streamID {
		return ErrFieldBlockInterleave
	}
	a.buf = append(a.buf, fragment...)
	if endHeaders {
		a.open = false
	}
	return nil
}

// IsOpen returns true if a field block assembly is in progress.
func (a *FieldBlockAssembler) IsOpen() bool {
	return a.open
}

// Complete decodes the assembled field block using the given HPACK decoder.
// Must be called after END_HEADERS has been received (IsOpen returns false).
// Returns the headers kind, decoded headers, and whether END_STREAM was set.
func (a *FieldBlockAssembler) Complete(dec *HpackDecoder) (HeadersKind, []Header, bool, error) {
	if a.open {
		return 0, nil, false, ErrFieldBlockNotOpen
	}

	var headers []Header
	origEmit := dec.emitFunc
	dec.emitFunc = func(h Header) {
		headers = append(headers, h)
	}
	err := dec.Decode(a.buf)
	dec.emitFunc = origEmit
	if err != nil {
		return 0, nil, false, err
	}

	kind := a.kind
	endStream := a.endStream
	a.buf = a.buf[:0]
	return kind, headers, endStream, nil
}
