// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package route

import (
	"slices"

	"code.hybscloud.com/zh2"
)

// Handler handles the initial headers of one server request. The target
// is borrowed for this call. end reports whether the request ends here.
type Handler func(s zh2.StreamRef, target Target, end bool)

// Middleware wraps a request handler. For each opening, either call next
// once before returning or take responsibility for the request. If a send
// would block, keep the pending command and retry it without calling next again.
type Middleware func(next Handler) Handler

// Apply builds a handler at setup. As in urex.Apply, the first middleware
// is outermost. A layer can handle a request without entering the inner layers.
func Apply(h Handler, middleware ...Middleware) Handler {
	if len(middleware) > 1 {
		// A constructor can reuse the caller's slice.
		middleware = slices.Clone(middleware)
	}
	for _, wrap := range slices.Backward(middleware) {
		h = wrap(h)
	}
	return h
}

// Wrap returns an OnHeaders callback that routes each server opening to h.
// It passes trailers and all client responses to the previous callback, if set.
// A route miss is for h to handle.
func (h Handler) Wrap(previous func(zh2.StreamRef, []zh2.Header, bool)) func(zh2.StreamRef, []zh2.Header, bool) {
	return func(s zh2.StreamRef, fields []zh2.Header, end bool) {
		if s.Connection().Role() == zh2.ServerRole {
			if target, ok := Opening(fields); ok {
				h(s, target, end)
				return
			}
		}
		if previous != nil {
			previous(s, fields, end)
		}
	}
}
