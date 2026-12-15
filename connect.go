// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import (
	"errors"
	"net/netip"
	"strconv"
	"strings"
)

// Extended CONNECT errors per RFC 8441.
var (
	ErrConnectNotEnabled    = errors.New("zh2: extended CONNECT not enabled")
	ErrConnectMissingField  = errors.New("zh2: extended CONNECT missing required pseudo-header")
	ErrConnectInvalidField  = errors.New("zh2: extended CONNECT invalid pseudo-header value")
	ErrConnectInvalidStatus = errors.New("zh2: extended CONNECT invalid response status")
)

// ConnectRequest holds the pseudo-headers for an Extended CONNECT
// request per RFC 8441 §4.
type ConnectRequest struct {
	Protocol  string // :protocol (e.g., "websocket")
	Scheme    string // :scheme
	Path      string // :path
	Authority string // :authority
}

// ValidateConnectRequest validates the WebSocket profile of Extended CONNECT.
// The target must use HTTP or HTTPS and carry an absolute path.
// The enabled parameter reports the peer's SETTINGS_ENABLE_CONNECT_PROTOCOL.
// [Conn.Request] accepts general negotiated Extended CONNECT protocols.
func ValidateConnectRequest(headers []Header, enabled bool) (ConnectRequest, error) {
	if !enabled {
		return ConnectRequest{}, ErrConnectNotEnabled
	}

	target := requestTarget{fields: headers}
	fields, ok := target.readPseudo()
	if !ok || target.value(target.method) != "CONNECT" {
		return ConnectRequest{}, ErrConnectInvalidField
	}
	for _, h := range fields {
		if !validRequestField(h) || h.Name == "sec-websocket-key" || h.Name == "sec-websocket-accept" {
			return ConnectRequest{}, ErrConnectInvalidField
		}
	}
	req := ConnectRequest{
		Protocol:  target.value(target.protocol),
		Scheme:    target.value(target.scheme),
		Path:      target.value(target.path),
		Authority: target.value(target.authority),
	}
	if req.Protocol == "" {
		return ConnectRequest{}, ErrConnectMissingField
	}
	if req.Protocol != "websocket" {
		return ConnectRequest{}, ErrConnectInvalidField
	}
	if req.Scheme == "" || req.Path == "" || req.Authority == "" {
		return ConnectRequest{}, ErrConnectMissingField
	}
	if !strings.EqualFold(req.Scheme, "http") && !strings.EqualFold(req.Scheme, "https") {
		return ConnectRequest{}, ErrConnectInvalidField
	}
	if !validDestination("CONNECT", req.Scheme, req.Path, req.Authority, fields) {
		return ConnectRequest{}, ErrConnectInvalidField
	}
	return req, nil
}

// requestTarget records one-based positions in the pseudo-field prefix.
// Zero distinguishes an absent field from a present field with an empty value.
type requestTarget struct {
	fields                                    []Header
	method, scheme, path, authority, protocol uint8
}

// readPseudo recognizes the five exact names, so an accepted prefix has at
// most five entries. A pseudo-field after this prefix fails validRequestField.
func (r *requestTarget) readPseudo() ([]Header, bool) {
	for i, h := range r.fields {
		if len(h.Name) == 0 || h.Name[0] != ':' {
			return r.fields[i:], true
		}
		var pos *uint8
		switch h.Name {
		case ":method":
			pos = &r.method
		case ":protocol":
			pos = &r.protocol
		case ":scheme":
			pos = &r.scheme
		case ":path":
			pos = &r.path
		case ":authority":
			pos = &r.authority
		default:
			return nil, false
		}
		if *pos != 0 || !validHTTP2FieldValue(h.Value) {
			return nil, false
		}
		*pos = uint8(i + 1)
	}
	return nil, true
}

func (r *requestTarget) value(pos uint8) string {
	if pos == 0 {
		return ""
	}
	return r.fields[pos-1].Value
}

func validRequestField(h Header) bool {
	return validHTTP2FieldName(h.Name) && h.Name[0] != ':' && validHTTP2FieldValue(h.Value) &&
		!invalidConnectionSpecificField(h.Name, h.Value, true)
}

func (r *requestTarget) valid(hosts []Header, role Role, enabled bool) bool {
	method := r.value(r.method)
	authority := r.value(r.authority)
	path := r.value(r.path)
	switch {
	case r.protocol != 0:
		if !enabled || method != "CONNECT" || !validToken(r.value(r.protocol)) || authority == "" || path == "" {
			return false
		}
	case method == "CONNECT":
		return r.scheme == 0 && r.path == 0 && validAuthority(hosts, authority, "", true)
	default:
		if r.path == 0 || !validToken(method) {
			return false
		}
		if role == ClientRole && r.authority != 0 && authority == "" {
			return false
		}
		// An explicitly empty :authority still rules out Host fallback.
		if role == ServerRole && r.authority == 0 && len(hosts) != 0 {
			authority = hosts[0].Value
		}
	}
	return validDestination(method, r.value(r.scheme), path, authority, hosts)
}

// Each Host field must agree with the request destination. Ordinary CONNECT
// requires an explicit positive port. An unknown scheme has no assumed port.
func validAuthority(headers []Header, authority, defaultPort string, requirePort bool) bool {
	host, port := splitAuthority(authority, defaultPort, requirePort)
	if host == "" {
		return false
	}
	for _, h := range headers {
		if h.Name != "host" || h.Value == authority {
			continue
		}
		otherHost, otherPort := splitAuthority(h.Value, defaultPort, requirePort)
		if otherHost == "" || port != otherPort || !equalURIHost(host, otherHost) {
			return false
		}
	}
	return true
}

// A bracketed IP literal can contain colons of its own. With a scheme,
// both an omitted port and an empty port select the default.
func splitAuthority(authority, defaultPort string, requirePort bool) (string, string) {
	host, port := authority, ""
	if !strings.HasSuffix(authority, "]") {
		if i := strings.LastIndexByte(authority, ':'); i >= 0 {
			host, port = authority[:i], authority[i+1:]
		}
	}
	if host == "" || !validURIHost(host) || requirePort && port == "" {
		return "", ""
	}
	if port == "" {
		return host, defaultPort
	}
	for i := range len(port) {
		if port[i] < '0' || port[i] > '9' {
			return "", ""
		}
	}
	port = strings.TrimLeft(port, "0")
	if port == "" {
		if requirePort {
			return "", ""
		}
		port = "0"
	}
	// A generic URI port is a sequence of decimal digits. Only apply the
	// transport limit when the scheme or CONNECT establishes one.
	if (requirePort || defaultPort != "") && (len(port) > 5 || len(port) == 5 && port > "65535") {
		return "", ""
	}
	return host, port
}

func validURIHost(host string) bool {
	if host[0] == '[' {
		if host[len(host)-1] != ']' || len(host) < 3 {
			return false
		}
		literal := host[1 : len(host)-1]
		if literal[0] != 'v' && literal[0] != 'V' {
			return validIPv6Literal(literal)
		}
		version, address, ok := strings.Cut(literal[1:], ".")
		if !ok || version == "" || address == "" {
			return false
		}
		for _, b := range []byte(version) {
			if !hexDigit(b) {
				return false
			}
		}
		return validURIBytes(address, uriFuture)
	}
	return validURIBytes(host, uriName)
}

// Both hosts have already passed the URI host grammar.
func equalURIHost(a, b string) bool {
	if strings.EqualFold(a, b) {
		return true
	}
	if a[0] == '[' || b[0] == '[' {
		if a[0] != '[' || b[0] != '[' || a[1] == 'v' || a[1] == 'V' || b[1] == 'v' || b[1] == 'V' {
			return false
		}
		left, _ := netip.ParseAddr(a[1 : len(a)-1])
		right, _ := netip.ParseAddr(b[1 : len(b)-1])
		return left.IsValid() && left == right
	}
	for a != "" && b != "" {
		var x, y int
		x, a = regNameOctet(a)
		y, b = regNameOctet(b)
		if x != y {
			return false
		}
	}
	return a == b
}

// RFC 3986 §6.2.2 permits decoding unreserved octets when comparing names.
// An escaped reserved octet remains distinct from its literal spelling.
func regNameOctet(s string) (int, string) {
	b, rest := s[0], s[1:]
	if b == '%' {
		n, _ := strconv.ParseUint(rest[:2], 16, 8)
		b, rest = byte(n), rest[2:]
		if !unreserved(b) {
			return 256 + int(b), rest
		}
	}
	if b >= 'A' && b <= 'Z' {
		b += 'a' - 'A'
	}
	return int(b), rest
}

func unreserved(b byte) bool {
	return b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' ||
		strings.IndexByte("-._~", b) >= 0
}

const (
	uriName byte = 1 << iota
	uriFuture
	uriTarget
)

// RFC 3986 reg-name, IPvFuture address and path/query share unreserved
// bytes and sub-delimiters. Only the latter two allow a literal colon.
var uriByte = func() (allowed [256]byte) {
	for i := range allowed {
		if b := byte(i); unreserved(b) || strings.IndexByte("!$&'()*+,;=", b) >= 0 {
			allowed[i] = uriName | uriFuture | uriTarget
		}
	}
	allowed[':'] = uriFuture | uriTarget
	allowed['@'], allowed['/'], allowed['?'] = uriTarget, uriTarget, uriTarget
	return allowed
}()

func validURIBytes(s string, part byte) bool {
	for i := 0; i < len(s); i++ {
		if uriByte[s[i]]&part != 0 {
			continue
		}
		if s[i] != '%' || part == uriFuture || len(s)-i < 3 || !hexDigit(s[i+1]) || !hexDigit(s[i+2]) {
			return false
		}
		i += 2
	}
	return true
}

func hexDigit(b byte) bool {
	return b >= '0' && b <= '9' || b >= 'a' && b <= 'f' || b >= 'A' && b <= 'F'
}

// Each IPv6 field occupies one 16-bit group, a final IPv4 address occupies
// two, and a single "::" must stand for at least one missing group.
func validIPv6Literal(literal string) bool {
	rest, compressed := strings.CutPrefix(literal, "::")
	groups := 0
	for rest != "" {
		field, suffix, more := strings.Cut(rest, ":")
		if !more && strings.Contains(field, ".") {
			if !validIPv4Tail(field) {
				return false
			}
			groups += 2
			break
		}
		if field == "" || len(field) > 4 || more && suffix == "" || groups == 8 {
			return false
		}
		for i := range len(field) {
			if !hexDigit(field[i]) {
				return false
			}
		}
		groups++
		var elided bool
		rest, elided = strings.CutPrefix(suffix, ":")
		if elided {
			if compressed {
				return false
			}
			compressed = true
		}
	}
	return compressed && groups < 8 || !compressed && groups == 8
}

func validIPv4Tail(host string) bool {
	count := 0
	for octet := range strings.SplitSeq(host, ".") {
		if count == 4 || len(octet) > 1 && octet[0] == '0' || boundedDecimal(octet, 255) < 0 {
			return false
		}
		count++
	}
	return count == 4
}

// boundedDecimal returns -1 for an empty, nondecimal or out-of-range field.
func boundedDecimal(s string, limit int) int {
	if s == "" {
		return -1
	}
	n := 0
	for i := range len(s) {
		b := s[i]
		if b < '0' || b > '9' {
			return -1
		}
		n = n*10 + int(b-'0')
		if n > limit {
			return -1
		}
	}
	return n
}

// The first '?' starts the query. Further question marks and slashes are
// legal there, so one scan covers both parts (RFC 3986 §§3.3–3.4).
func validHTTPPath(method, path string) bool {
	if path == "" || path[0] != '/' {
		return path == "*" && method == "OPTIONS"
	}
	return validURIBytes(path[1:], uriTarget)
}

func validDestination(method, scheme, path, authority string, hosts []Header) bool {
	if scheme == "" {
		return false
	}
	for i := range len(scheme) {
		b := scheme[i]
		if b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' {
			continue
		}
		if i > 0 && (b >= '0' && b <= '9' || b == '+' || b == '-' || b == '.') {
			continue
		}
		return false
	}
	secure := strings.EqualFold(scheme, "https")
	if secure || strings.EqualFold(scheme, "http") {
		if !validHTTPPath(method, path) {
			return false
		}
		port := "80"
		if secure {
			port = "443"
		}
		return validAuthority(hosts, authority, port, false)
	}
	// Other schemes can be authority-free. A later Host cannot supply a
	// destination if the first was empty.
	if authority == "" {
		for _, h := range hosts {
			if h.Name == "host" && h.Value != "" {
				return false
			}
		}
		return true
	}
	var port string
	switch {
	case strings.EqualFold(scheme, "coap"):
		port = "5683"
	case strings.EqualFold(scheme, "coaps"):
		port = "5684"
	case strings.EqualFold(scheme, "ws"):
		port = "80"
	case strings.EqualFold(scheme, "wss"):
		port = "443"
	}
	return validAuthority(hosts, authority, port, false)
}

func validateTrailingHeaders(headers []Header) error {
	for _, h := range headers {
		if !validHTTP2FieldName(h.Name) || !validHTTP2FieldValue(h.Value) || invalidConnectionSpecificField(h.Name, h.Value, false) {
			return ErrProtocolError
		}
		if h.Name[0] == ':' || h.Name == "content-length" || h.Name == "host" {
			return ErrProtocolError
		}
	}
	return nil
}

func validHTTP2FieldName(name string) bool {
	if name == "" {
		return false
	}
	if name[0] == ':' {
		name = name[1:]
	}
	if !validToken(name) {
		return false
	}
	for i := range len(name) {
		if name[i] >= 'A' && name[i] <= 'Z' {
			return false
		}
	}
	return true
}

func validToken(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		b := s[i]
		if b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' {
			continue
		}
		switch b {
		case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
		default:
			return false
		}
	}
	return true
}

func validHTTP2FieldValue(value string) bool {
	if len(value) == 0 {
		return true
	}
	first, last := value[0], value[len(value)-1]
	if first == ' ' || first == '\t' || last == ' ' || last == '\t' {
		return false
	}
	// A single pass is cheap for short values. For longer values use
	// the standard library's bulk byte searches.
	if len(value) >= 16 {
		return strings.IndexByte(value, 0) < 0 &&
			strings.IndexByte(value, '\n') < 0 &&
			strings.IndexByte(value, '\r') < 0
	}
	for i := 0; i < len(value); i++ {
		switch value[i] {
		case 0, '\n', '\r':
			return false
		}
	}
	return true
}

func invalidConnectionSpecificField(name, value string, requestHeaders bool) bool {
	switch name {
	case "connection", "keep-alive", "proxy-connection", "transfer-encoding", "upgrade":
		return true
	case "te":
		const trailers = "trailers"
		if !requestHeaders || len(value) != len(trailers) {
			return true
		}
		// Every byte of the allowed token is an ASCII letter.
		for i := range len(trailers) {
			if value[i]|0x20 != trailers[i] {
				return true
			}
		}
		return false
	default:
		return false
	}
}

// IsExtendedConnect checks whether a set of headers represents an
// Extended CONNECT request (:method=CONNECT with :protocol present).
func IsExtendedConnect(headers []Header) bool {
	hasMethod := false
	hasProtocol := false
	for _, h := range headers {
		switch h.Name {
		case ":method":
			if h.Value == "CONNECT" {
				hasMethod = true
			}
		case ":protocol":
			if h.Value != "" {
				hasProtocol = true
			}
		}
	}
	return hasMethod && hasProtocol
}

// ConnectResponse builds the response headers for accepting an
// Extended CONNECT request. The caller should send these as a
// HEADERS frame with or without END_STREAM.
func ConnectResponse(status string) []Header {
	return []Header{
		{Name: ":status", Value: status},
	}
}

func validHTTPStatus(status string) bool {
	if len(status) != 3 || status[0] < '1' || status[0] > '5' {
		return false
	}
	for i := 0; i < len(status); i++ {
		if status[i] < '0' || status[i] > '9' {
			return false
		}
	}
	return true
}

func successHTTPStatus(status string) bool {
	return validHTTPStatus(status) && status[0] == '2'
}
