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

func framePayloadLen(buf []byte) (int, error) {
	if len(buf) < frameHeaderSize {
		return 0, iox.ErrWouldBlock
	}
	return int(buf[0])<<16 | int(buf[1])<<8 | int(buf[2]), nil
}

// ParseFrame parses an HTTP/2 frame from buf.
// Returns the frame and the total number of bytes consumed.
// The payload borrows buf with its capacity limited to the frame payload length.
// If the buffer is incomplete, returns (Frame{}, 0, [iox.ErrWouldBlock])
// following the iox non-blocking algebra.
func ParseFrame(buf []byte) (Frame, int, error) {
	payloadLen, err := framePayloadLen(buf)
	if err != nil {
		return Frame{}, 0, err
	}

	frameType := buf[3]
	flags := buf[4]
	streamID := binary.BigEndian.Uint32(buf[5:9]) & 0x7FFFFFFF

	total := frameHeaderSize + payloadLen
	if len(buf) < total {
		return Frame{}, 0, iox.ErrWouldBlock
	}

	payload := buf[frameHeaderSize:total:total]

	return Frame{
		Type:     frameType,
		Flags:    flags,
		StreamID: streamID,
		Payload:  payload,
	}, total, nil
}

// EncodeFrame writes an HTTP/2 frame to dst and returns the number of bytes
// written. The destination must have at least FrameSize(len(payload)) bytes
// and may overlap payload.
func EncodeFrame(dst []byte, frameType, flags uint8, streamID uint32, payload []byte) int {
	plen := len(payload)
	// Move the payload before the header can overwrite any of its source bytes.
	copy(dst[frameHeaderSize:], payload)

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
