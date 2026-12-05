// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import "encoding/binary"

// EncodePing creates a PING frame payload from the 8-byte opaque data.
func EncodePing(data [8]byte) []byte {
	buf := make([]byte, 8)
	copy(buf, data[:])
	return buf
}

// EncodeGoAway creates a GOAWAY frame payload.
func EncodeGoAway(lastStreamID, errorCode uint32) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint32(buf, lastStreamID&0x7FFFFFFF)
	binary.BigEndian.PutUint32(buf[4:], errorCode)
	return buf
}

// EncodeWindowUpdate creates a WINDOW_UPDATE frame payload.
// increment must be in [1, 2^31-1]; invalid values panic.
func EncodeWindowUpdate(increment uint32) []byte {
	if increment == 0 {
		panic(ErrWindowUpdateZero)
	}
	if increment > 0x7FFFFFFF {
		panic(ErrFlowControlError)
	}
	buf := make([]byte, 4)
	binary.BigEndian.PutUint32(buf, increment)
	return buf
}

// EncodeRSTStream creates a RST_STREAM frame payload.
func EncodeRSTStream(errorCode uint32) []byte {
	buf := make([]byte, 4)
	binary.BigEndian.PutUint32(buf, errorCode)
	return buf
}
