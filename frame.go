// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import (
	"encoding/binary"

	"code.hybscloud.com/iox"
)

// Frame represents a parsed HTTP/2 frame.
type Frame struct {
	Type     uint8
	Flags    uint8
	StreamID uint32
	Payload  []byte
}

// HasFlag returns true if the specified flag bit is set.
func (f *Frame) HasFlag(flag uint8) bool {
	return f.Flags&flag != 0
}

// framePayloadLen reads the 24-bit length from a complete frame header.
func framePayloadLen(buf []byte) int {
	return int(buf[0])<<16 | int(buf[1])<<8 | int(buf[2])
}

// ParseFrame parses an HTTP/2 frame from buf.
// Returns the frame and the total number of bytes consumed.
// The payload borrows buf with its capacity limited to the frame payload length.
// If the buffer is incomplete, returns (Frame{}, 0, [iox.ErrWouldBlock])
// following the iox non-blocking algebra.
func ParseFrame(buf []byte) (Frame, int, error) {
	if len(buf) < frameHeaderSize {
		return Frame{}, 0, iox.ErrWouldBlock
	}
	total := frameHeaderSize + framePayloadLen(buf)
	if len(buf) < total {
		return Frame{}, 0, iox.ErrWouldBlock
	}
	return decodeFrame(buf[:total]), total, nil
}

// decodeFrame takes exactly one complete frame.
func decodeFrame(buf []byte) Frame {
	return Frame{
		Type:     buf[3],
		Flags:    buf[4],
		StreamID: binary.BigEndian.Uint32(buf[5:9]) & 0x7FFFFFFF,
		Payload:  buf[frameHeaderSize:len(buf):len(buf)],
	}
}

// EncodeFrame writes an HTTP/2 frame to dst and returns the number of bytes
// written. The destination must have at least FrameSize(len(payload)) bytes
// and may overlap payload.
func EncodeFrame(dst []byte, frameType, flags uint8, streamID uint32, payload []byte) int {
	// Move the payload before the header can overwrite any of its source bytes.
	copy(dst[frameHeaderSize:], payload)
	return encodeFrameHeader(dst, frameType, flags, streamID, len(payload))
}

func encodeFrameHeader(dst []byte, frameType, flags uint8, streamID uint32, plen int) int {
	// 3-byte length
	dst[0] = byte(plen >> 16)
	dst[1] = byte(plen >> 8)
	dst[2] = byte(plen)

	dst[3] = frameType
	dst[4] = flags

	binary.BigEndian.PutUint32(dst[5:9], streamID&0x7FFFFFFF)

	return frameHeaderSize + plen
}

// FrameSize returns the total encoded size for a frame with the given
// payload length.
func FrameSize(payloadLen int) int {
	return frameHeaderSize + payloadLen
}
