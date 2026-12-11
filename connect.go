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

const (
	pseudoMethod uint8 = 1 << iota
	pseudoProtocol
	pseudoScheme
	pseudoPath
	pseudoAuthority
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

	var method, protocol, scheme, path, authority string
	var seen uint8
	seenRegular := false

	for _, h := range headers {
		if !validHTTP2FieldName(h.Name) || !validHTTP2FieldValue(h.Value) || invalidConnectionSpecificField(h.Name, h.Value, true) {
			return ConnectRequest{}, ErrConnectInvalidField
		}
		if h.Name[0] == ':' {
			if seenRegular {
				return ConnectRequest{}, ErrConnectInvalidField
			}
			bit := pseudoHeaderBit(h.Name)
			if bit == 0 || seen&bit != 0 {
				return ConnectRequest{}, ErrConnectInvalidField
			}
			seen |= bit
		} else {
			seenRegular = true
		}
		switch h.Name {
		case ":method":
			method = h.Value
		case ":protocol":
			protocol = h.Value
		case ":scheme":
			scheme = h.Value
		case ":path":
			path = h.Value
		case ":authority":
			authority = h.Value
		case "sec-websocket-key", "sec-websocket-accept":
			return ConnectRequest{}, ErrConnectInvalidField
		}
	}

	if method != "CONNECT" {
		return ConnectRequest{}, ErrConnectInvalidField
	}
	if protocol == "" {
		return ConnectRequest{}, ErrConnectMissingField
	}
	if protocol != "websocket" {
		return ConnectRequest{}, ErrConnectInvalidField
	}
	if scheme == "" || path == "" || authority == "" {
		return ConnectRequest{}, ErrConnectMissingField
	}
	if !(strings.EqualFold(scheme, "http") || strings.EqualFold(scheme, "https")) || validateTarget(headers, ClientRole) != nil {
		return ConnectRequest{}, ErrConnectInvalidField
	}

	return ConnectRequest{
		Protocol:  protocol,
		Scheme:    scheme,
		Path:      path,
		Authority: authority,
	}, nil
}

func validateRegularRequestHeaders(headers []Header, role Role) (string, error) {
	var method string
	var seen uint8
	seenRegular := false

	for _, h := range headers {
		if !validHTTP2FieldName(h.Name) || !validHTTP2FieldValue(h.Value) || invalidConnectionSpecificField(h.Name, h.Value, true) {
			return "", ErrProtocolError
		}
		if h.Name[0] != ':' {
			seenRegular = true
			continue
		}
		if seenRegular {
			return "", ErrProtocolError
		}
		bit := pseudoHeaderBit(h.Name)
		if bit == 0 || seen&bit != 0 {
			return "", ErrProtocolError
		}
		if bit == pseudoProtocol {
			return "", ErrProtocolError
		}
		seen |= bit
		if h.Name == ":method" {
			method = h.Value
		}
		if bit == pseudoAuthority && h.Value == "" && (role == ClientRole || headerValue(headers, "host") != "") {
			return "", ErrProtocolError
		}
	}
	if !validToken(method) {
		return "", ErrProtocolError
	}

	if method == "CONNECT" {
		if seen&(pseudoScheme|pseudoPath|pseudoProtocol) != 0 || !validAuthority(headers, headerValue(headers, ":authority"), "", true) {
			return "", ErrProtocolError
		}
		return method, nil
	}

	required := pseudoMethod | pseudoScheme | pseudoPath
	if seen&required != required {
		return "", ErrProtocolError
	}
	return method, validateTarget(headers, role)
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
		return validURIHostName(address, true)
	}
	return validURIHostName(host, false)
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

// RFC 3986 permits percent-encoding in reg-name and colons in IPvFuture.
func validURIHostName(name string, ipvFuture bool) bool {
	for i := 0; i < len(name); i++ {
		b := name[i]
		if unreserved(b) || strings.IndexByte("!$&'()*+,;=", b) >= 0 || ipvFuture && b == ':' {
			continue
		}
		if !ipvFuture && b == '%' && i+2 < len(name) && hexDigit(name[i+1]) && hexDigit(name[i+2]) {
			i += 2
			continue
		}
		return false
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

func validateTarget(headers []Header, role Role) error {
	scheme, path := headerValue(headers, ":scheme"), headerValue(headers, ":path")
	if scheme == "" {
		return ErrProtocolError
	}
	for i := range len(scheme) {
		b := scheme[i]
		if b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' {
			continue
		}
		if i > 0 && (b >= '0' && b <= '9' || b == '+' || b == '-' || b == '.') {
			continue
		}
		return ErrProtocolError
	}
	authority := headerValue(headers, ":authority")
	if authority == "" {
		authority = headerValue(headers, "host")
		if role == ClientRole && authority != "" {
			return ErrProtocolError
		}
	}
	secure := strings.EqualFold(scheme, "https")
	if secure || strings.EqualFold(scheme, "http") {
		if path == "" || path[0] != '/' && !(path == "*" && headerValue(headers, ":method") == "OPTIONS") {
			return ErrProtocolError
		}
		if strings.ContainsAny(path, " #\t\r\n") {
			return ErrProtocolError
		}
		port := "80"
		if secure {
			port = "443"
		}
		if !validAuthority(headers, authority, port, false) {
			return ErrProtocolError
		}
		return nil
	}
	// Other schemes can be authority-free. Validate a supplied authority
	// independently; validAuthority also compares every Host occurrence.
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
	if authority != "" {
		if !validAuthority(headers, authority, port, false) {
			return ErrProtocolError
		}
	} else {
		for _, h := range headers {
			if h.Name == "host" && h.Value != "" {
				return ErrProtocolError
			}
		}
	}
	return nil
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
	if len(value) != 0 {
		first := value[0]
		last := value[len(value)-1]
		if first == ' ' || first == '\t' || last == ' ' || last == '\t' {
			return false
		}
	}
	for i := 0; i < len(value); i++ {
		switch value[i] {
		case 0, '\n', '\r':
			return false
		}
	}
	return true
}

func pseudoHeaderBit(name string) uint8 {
	switch name {
	case ":method":
		return pseudoMethod
	case ":protocol":
		return pseudoProtocol
	case ":scheme":
		return pseudoScheme
	case ":path":
		return pseudoPath
	case ":authority":
		return pseudoAuthority
	default:
		return 0
	}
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
