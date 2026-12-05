// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import (
	"errors"
	"strconv"
)

// GoAwayError is the nonzero HTTP/2 error code received in a peer GOAWAY.
// It retains the wire value, including unknown codes, after connection reuse.
type GoAwayError uint32

func (e GoAwayError) Error() string {
	return "zh2: peer GOAWAY code 0x" + strconv.FormatUint(uint64(e), 16)
}

// Is matches ErrProtocolError when the peer reported PROTOCOL_ERROR.
func (e GoAwayError) Is(target error) bool {
	return uint32(e) == ErrCodeProtocolError && target == ErrProtocolError
}

// Protocol-level errors.
var (
	// ErrFrameTooLarge indicates a frame payload exceeds the negotiated
	// SETTINGS_MAX_FRAME_SIZE.
	ErrFrameTooLarge = errors.New("zh2: frame exceeds max size")

	// ErrInvalidSettingsLen indicates the SETTINGS payload length is
	// not a multiple of 6, violating RFC 9113 §6.5.
	ErrInvalidSettingsLen = errors.New("zh2: settings payload length not multiple of 6")

	// ErrInvalidPingLen indicates a PING frame payload is not exactly
	// 8 bytes per RFC 9113 §6.7.
	ErrInvalidPingLen = errors.New("zh2: ping payload length not 8")

	// ErrInvalidWindowUpdateLen indicates a WINDOW_UPDATE frame payload
	// is not exactly 4 bytes per RFC 9113 §6.9.
	ErrInvalidWindowUpdateLen = errors.New("zh2: window update payload length not 4")

	// ErrInvalidRSTStreamLen indicates a RST_STREAM frame payload is
	// not exactly 4 bytes per RFC 9113 §6.4.
	ErrInvalidRSTStreamLen = errors.New("zh2: rst stream payload length not 4")

	// ErrInvalidGoAwayLen indicates a GOAWAY frame payload is fewer
	// than 8 bytes per RFC 9113 §6.8.
	ErrInvalidGoAwayLen = errors.New("zh2: goaway payload too short")

	// ErrInvalidPriorityLen indicates a PRIORITY frame payload is not
	// exactly 5 bytes per RFC 9113 §6.3.
	ErrInvalidPriorityLen = errors.New("zh2: priority payload length not 5")

	// ErrWindowUpdateZero indicates a WINDOW_UPDATE with zero increment
	// per RFC 9113 §6.9.
	ErrWindowUpdateZero = errors.New("zh2: window update increment zero")

	// ErrSettingsACKNotEmpty indicates a SETTINGS ACK frame has non-empty
	// payload per RFC 9113 §6.5.
	ErrSettingsACKNotEmpty = errors.New("zh2: settings ack payload not empty")

	// ErrInvalidPadding indicates frame padding exceeds the payload
	// length per RFC 9113 §4.2.
	ErrInvalidPadding = errors.New("zh2: padding exceeds payload")

	// ErrProtocolError indicates a general protocol-level violation.
	ErrProtocolError = errors.New("zh2: protocol error")

	// ErrFlowControlError indicates a flow-control limit or window
	// delta violation per RFC 9113 §6.9.
	ErrFlowControlError = errors.New("zh2: flow control error")
)
