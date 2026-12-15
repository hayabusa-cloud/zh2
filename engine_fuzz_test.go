// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
)

func FuzzCoreInput(f *testing.F) {
	prefix := append([]byte(zh2.ClientPreface), wire(zh2.FrameSettings, 0, 0, nil)...)
	f.Add(prefix, uint8(1))
	f.Add(append(append([]byte(nil), prefix...), fieldsWire(1, zh2.FlagEndHeaders|zh2.FlagEndStream, requestFields)...), uint8(17))
	f.Add(append(append([]byte(nil), prefix...), wire(zh2.FrameHeaders, zh2.FlagEndHeaders, 1, []byte{0xff, 0xff, 0xff})...), uint8(9))
	// The two-frame budget leaves DATA for the next turn.
	request := append(append([]byte(nil), prefix...), fieldsWire(1, zh2.FlagEndHeaders, requestFields)...)
	f.Add(append(request, wire(zh2.FrameData, zh2.FlagEndStream, 1, []byte("x"))...), uint8(255))
	f.Fuzz(func(t *testing.T, data []byte, fragment uint8) {
		if len(data) > 1<<17 {
			return
		}
		c := core(t, zh2.ServerRole, zh2.Options{Streams: 2, Commands: 2, CommandBytes: 1024, HeaderFields: 16, HeaderBytes: 1024, HeaderBlockBytes: 4096, Loans: 2, OnComplete: returning(t), OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
			_, _ = s.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true)
		}})
		for len(data) > 0 {
			part := data[:min(len(data), int(fragment)+1)]
			n, err := c.Input(part, 2)
			if n < 0 || n > len(part) {
				t.Fatalf("consumed %d of %d offered bytes", n, len(part))
			}
			data = data[n:]
			outputs(t, c)
			if err != nil && err != iox.ErrMore && err != iox.ErrWouldBlock {
				break
			}
			if n == 0 || (err == iox.ErrMore) != (n < len(part)) {
				t.Fatalf("live input consumed %d of %d bytes with %v", n, len(part), err)
			}
		}
		c.InputEnd()
		outputs(t, c)
		if !c.Retired() {
			t.Fatal("terminal core retained unowned resources")
		}
	})
}
