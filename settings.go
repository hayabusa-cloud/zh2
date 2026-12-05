// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import "encoding/binary"

// Setting represents a single HTTP/2 SETTINGS parameter.
type Setting struct {
	ID    uint16
	Value uint32
}

// ParseSettings extracts settings from a SETTINGS frame payload.
// Each setting is a 6-byte pair (2-byte ID, 4-byte value).
// Returns [ErrInvalidSettingsLen] if the payload is not a multiple of 6.
func ParseSettings(payload []byte) ([]Setting, error) {
	if len(payload)%6 != 0 {
		return nil, ErrInvalidSettingsLen
	}
	n := len(payload) / 6
	settings := make([]Setting, n)
	for i := range n {
		off := i * 6
		settings[i] = Setting{
			ID:    binary.BigEndian.Uint16(payload[off:]),
			Value: binary.BigEndian.Uint32(payload[off+2:]),
		}
	}
	return settings, nil
}

// EncodeSettings encodes settings into a SETTINGS frame payload.
func EncodeSettings(settings []Setting) []byte {
	buf := make([]byte, len(settings)*6)
	for i, s := range settings {
		off := i * 6
		binary.BigEndian.PutUint16(buf[off:], s.ID)
		binary.BigEndian.PutUint32(buf[off+2:], s.Value)
	}
	return buf
}
