// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

// Package route exposes the request target in a zh2 server's OnHeaders callback.
// Use Opening directly in OnHeaders or compose handlers at setup with Apply.
// Use the StreamRef to match subsequent DATA and trailers to the request.
package route

import "code.hybscloud.com/zh2"

// Form distinguishes HTTP/2 request targets that need separate routing decisions.
type Form uint8

const (
	Path            Form = iota // An ordinary request, including OPTIONS on a path.
	Asterisk                    // OPTIONS * for the server.
	Connect                     // CONNECT to an authority, without a path.
	ExtendedConnect             // CONNECT with a negotiated :protocol.
)

// Source identifies the field that supplied the request authority.
type Source uint8

const (
	Absent          Source = iota // Neither field was present.
	PseudoAuthority               // :authority was present, even if empty.
	Host                          // host supplied the authority in the absence of :authority.
)

// Target is a view of one server request. Its fields and the strings returned
// by its methods are borrowed until OnHeaders returns.
type Target struct {
	fields []zh2.Header
	// At most five distinct pseudo-fields precede the ordinary fields.
	// Positions are one-based so that zero denotes an absent field.
	method, ordinary uint8
	pseudo           struct{ scheme, authority, path, protocol uint8 }
}

// Opening projects a validated server field section. It returns a zero target
// and false for trailers. On a mixed binding, check the connection role first.
// The service chooses which origins it serves and who may invoke each action.
func Opening(fields []zh2.Header) (t Target, ok bool) {
scan:
	for i := range fields {
		pos := uint8(i + 1)
		switch fields[i].Name {
		case ":method":
			t.method, t.fields = pos, fields
		case ":scheme":
			t.pseudo.scheme = pos
		case ":authority":
			t.pseudo.authority = pos
		case ":path":
			t.pseudo.path = pos
		case ":protocol":
			t.pseudo.protocol = pos
		default:
			break scan
		}
		t.ordinary = pos
	}
	return t, t.method != 0
}

func (t Target) value(pos uint8) string {
	if pos == 0 {
		return ""
	}
	return t.fields[pos-1].Value
}

// Fields returns the original request fields, including pseudo-fields.
// The slice and its contents are read-only and expire when OnHeaders returns.
func (t Target) Fields() []zh2.Header { return t.fields[:len(t.fields):len(t.fields)] }

// Method returns the original method token.
func (t Target) Method() string { return t.value(t.method) }

// Scheme returns :scheme or the empty string for ordinary CONNECT.
func (t Target) Scheme() string { return t.value(t.pseudo.scheme) }

// RawPath returns :path verbatim, including the query. Ordinary CONNECT
// has no path. Use strings.Cut on "?" to split it without decoding escapes.
func (t Target) RawPath() string { return t.value(t.pseudo.path) }

// Protocol returns the :protocol token or the empty string.
func (t Target) Protocol() string { return t.value(t.pseudo.protocol) }

// Authority returns the original destination and its source. Only when
// :authority is absent does it look for the first host field.
func (t Target) Authority() (string, Source) {
	if i := t.pseudo.authority; i != 0 {
		return t.fields[i-1].Value, PseudoAuthority
	}
	for _, h := range t.fields[t.ordinary:] {
		if h.Name == "host" {
			return h.Value, Host
		}
	}
	return "", Absent
}

// Form distinguishes ordinary and extended CONNECT, OPTIONS * and path requests.
func (t Target) Form() Form {
	if t.pseudo.protocol != 0 {
		return ExtendedConnect
	}
	switch t.Method() {
	case "CONNECT":
		return Connect
	case "OPTIONS":
		if t.RawPath() == "*" {
			return Asterisk
		}
	}
	return Path
}
