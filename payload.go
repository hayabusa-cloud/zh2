// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import (
	"encoding/binary"
	"slices"
)

// DataPayload represents a parsed DATA frame payload.
type DataPayload struct {
	Data      []byte
	EndStream bool
}

// HeadersPayload represents a parsed HEADERS frame payload.
type HeadersPayload struct {
	Fragment    []byte
	EndHeaders  bool
	EndStream   bool
	Padded      bool
	PrioritySet bool
}

// PriorityPayload represents a parsed PRIORITY frame payload.
type PriorityPayload struct {
	StreamDependency uint32
	Exclusive        bool
	Weight           uint8
}

// ParseDataPayload extracts DATA semantics from a parsed frame.
// It handles the optional padding per RFC 9113 §6.1.
func ParseDataPayload(frame Frame) (DataPayload, error) {
	start, end, err := dataBounds(frame)
	if err != nil {
		return DataPayload{}, err
	}
	return DataPayload{
		Data:      frame.Payload[start:end:end],
		EndStream: frame.HasFlag(FlagEndStream),
	}, nil
}

func dataBounds(frame Frame) (int, int, error) {
	n := len(frame.Payload)
	if !frame.HasFlag(FlagPadded) {
		return 0, n, nil
	}
	if n == 0 || int(frame.Payload[0]) >= n {
		return 0, 0, ErrInvalidPadding
	}
	return 1, n - int(frame.Payload[0]), nil
}

// ParseHeadersPayload extracts HEADERS semantics from a parsed frame.
// It handles optional padding and priority per RFC 9113 §6.2.
func ParseHeadersPayload(frame Frame) (HeadersPayload, error) {
	payload := frame.Payload
	endHeaders := frame.HasFlag(FlagEndHeaders)
	endStream := frame.HasFlag(FlagEndStream)
	padded := frame.HasFlag(FlagPadded)
	prioritySet := frame.HasFlag(FlagPriority)

	if padded {
		if len(payload) < 1 {
			return HeadersPayload{}, ErrInvalidPadding
		}
		padLen := int(payload[0])
		payload = payload[1:]
		if padLen > len(payload) {
			return HeadersPayload{}, ErrInvalidPadding
		}
		payload = payload[:len(payload)-padLen]
	}

	if prioritySet {
		// Priority: 4-byte stream dependency + 1-byte weight = 5 bytes
		if len(payload) < 5 {
			return HeadersPayload{}, ErrInvalidPriorityLen
		}
		payload = payload[5:]
	}

	return HeadersPayload{
		Fragment:    slices.Clip(payload),
		EndHeaders:  endHeaders,
		EndStream:   endStream,
		Padded:      padded,
		PrioritySet: prioritySet,
	}, nil
}

// ParseContinuationPayload extracts the fragment and END_HEADERS flag
// from a CONTINUATION frame per RFC 9113 §6.10.
func ParseContinuationPayload(frame Frame) (fragment []byte, endHeaders bool, err error) {
	return slices.Clip(frame.Payload), frame.HasFlag(FlagEndHeaders), nil
}

// ParsePriorityPayload extracts priority metadata from a PRIORITY frame
// per RFC 9113 §6.3.
func ParsePriorityPayload(frame Frame) (PriorityPayload, error) {
	if len(frame.Payload) != 5 {
		return PriorityPayload{}, ErrInvalidPriorityLen
	}
	dep := binary.BigEndian.Uint32(frame.Payload[:4])
	return PriorityPayload{
		StreamDependency: dep & 0x7FFFFFFF,
		Exclusive:        dep&0x80000000 != 0,
		Weight:           frame.Payload[4],
	}, nil
}

// ParseWindowUpdate extracts the window size increment from a
// WINDOW_UPDATE frame per RFC 9113 §6.9.
func ParseWindowUpdate(frame Frame) (uint32, error) {
	if len(frame.Payload) != 4 {
		return 0, ErrInvalidWindowUpdateLen
	}
	inc := binary.BigEndian.Uint32(frame.Payload) & 0x7FFFFFFF
	if inc == 0 {
		return 0, ErrWindowUpdateZero
	}
	return inc, nil
}

// ParseGoAway extracts the last stream ID, error code, and optional
// debug data from a GOAWAY frame per RFC 9113 §6.8.
func ParseGoAway(frame Frame) (lastStreamID uint32, errorCode uint32, debug []byte, err error) {
	if len(frame.Payload) < 8 {
		return 0, 0, nil, ErrInvalidGoAwayLen
	}
	lastStreamID = binary.BigEndian.Uint32(frame.Payload[:4]) & 0x7FFFFFFF
	errorCode = binary.BigEndian.Uint32(frame.Payload[4:8])
	if len(frame.Payload) > 8 {
		debug = slices.Clip(frame.Payload[8:])
	}
	return lastStreamID, errorCode, debug, nil
}

// ParseRSTStream extracts the error code from a RST_STREAM frame
// per RFC 9113 §6.4.
func ParseRSTStream(frame Frame) (uint32, error) {
	if len(frame.Payload) != 4 {
		return 0, ErrInvalidRSTStreamLen
	}
	return binary.BigEndian.Uint32(frame.Payload), nil
}

// ParsePing extracts the 8-byte opaque data from a PING frame
// per RFC 9113 §6.7.
func ParsePing(frame Frame) ([8]byte, error) {
	if len(frame.Payload) != 8 {
		return [8]byte{}, ErrInvalidPingLen
	}
	var data [8]byte
	copy(data[:], frame.Payload)
	return data, nil
}
