// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import "errors"

// Flow control errors.
var (
	ErrFlowControlOverflow = errors.New("zh2: flow control window overflow")
	ErrFlowControlExhaust  = errors.New("zh2: flow control window exhausted")
)

// FlowWindow implements per-stream and per-connection flow control
// per RFC 9113 §6.9. The window size uses int32 because a
// SETTINGS_INITIAL_WINDOW_SIZE reduction can drive it negative
// per RFC 9113 §6.9.2.
type FlowWindow struct {
	size int32
}

// NewFlowWindow creates a flow window with the given initial size.
func NewFlowWindow(initial int32) FlowWindow {
	return FlowWindow{size: initial}
}

// Available returns the current window size.
func (w *FlowWindow) Available() int32 {
	return w.size
}

// Consume subtracts n bytes from the window. n must be non-negative.
// Zero consumes no credit, including after a SETTINGS reduction below zero.
// A positive debit returns [ErrFlowControlExhaust] if the window is insufficient.
func (w *FlowWindow) Consume(n int32) error {
	if n < 0 {
		return ErrFlowControlError
	}
	if w.size < n && n != 0 {
		return ErrFlowControlExhaust
	}
	w.size -= n
	return nil
}

// Update adds a WINDOW_UPDATE increment to the window. increment must be
// in [1, 2^31-1]. Returns [ErrFlowControlOverflow] if the result exceeds
// 2^31-1.
func (w *FlowWindow) Update(increment int32) error {
	if increment <= 0 {
		return ErrFlowControlError
	}
	newSize := int64(w.size) + int64(increment)
	if newSize > 0x7FFFFFFF {
		return ErrFlowControlOverflow
	}
	w.size = int32(newSize)
	return nil
}
