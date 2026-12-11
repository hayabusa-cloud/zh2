// ©Hayabusa Cloud Co., Ltd. 2026.  All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import "code.hybscloud.com/iox"

// Request atomically admits client request HEADERS and returns a stream and
// completion ticket. Every error leaves stream IDs and encoder state unchanged.
// Ordinary requests may follow Start immediately; Extended CONNECT waits for
// the peer's enabling setting. Supply a known authority in :authority and an
// explicit destination port for ordinary CONNECT. Any Host field must agree
// with that destination. Fields are copied before return.
func (c *Conn) Request(headers []Header, end bool) (StreamRef, Ticket, error) {
	if c.role != ClientRole {
		return StreamRef{}, Ticket{}, ErrRole
	}
	if !c.started || c.Closed() || c.outputEnded {
		return StreamRef{}, Ticket{}, ErrClosed
	}
	if c.phase == ConnDraining || c.nextLocal > c.lastGoAway || c.nextLocal > 0x7fffffff {
		return StreamRef{}, Ticket{}, ErrDraining
	}
	if c.atPeerStreamLimit(false) {
		return StreamRef{}, Ticket{}, iox.ErrWouldBlock
	}
	method, length, err := validateRequest(headers, c.peer.EnableConnectProtocol, ClientRole)
	if err != nil {
		return StreamRef{}, Ticket{}, err
	}
	if end && length > 0 {
		return StreamRef{}, Ticket{}, ErrHeaders
	}
	if err := c.checkHeaders(headers); err != nil {
		return StreamRef{}, Ticket{}, err
	}
	slot := c.availableCommand()
	if slot < 0 {
		return StreamRef{}, Ticket{}, iox.ErrWouldBlock
	}
	if err := c.check(StreamRef{}, RequestFrontier, headers, nil); err != nil {
		return StreamRef{}, Ticket{}, err
	}
	i := c.allocateStream(c.nextLocal)
	if i < 0 {
		return StreamRef{}, Ticket{}, iox.ErrWouldBlock
	}
	s := &c.streams[i]
	s.connect = method == "CONNECT"
	s.head = method == "HEAD"
	s.localLength = length
	c.admitHeaders(slot, i, headers, end)
	s.localHeaders = true
	_ = s.stream.SendHeaders(end)
	c.nextLocal += 2
	c.wake()
	return c.ref(i), c.ticket(slot), nil
}

func (c *Conn) checkHeaders(headers []Header) error {
	if len(headers) > c.opts.HeaderFields {
		return ErrCapacity
	}
	bytes, encoded := 0, 12
	for _, h := range headers {
		bytes += len(h.Name) + len(h.Value)
		encoded += len(h.Name) + len(h.Value) + 22
		if bytes > c.opts.HeaderBytes || encoded > c.opts.HeaderBlockBytes {
			return ErrCapacity
		}
	}
	listSize := uint64(bytes) + 32*uint64(len(headers))
	if listSize > uint64(c.opts.HeaderBytes) || c.peer.MaxHeaderListSizeSet && listSize > uint64(c.peer.MaxHeaderListSize) {
		return ErrCapacity
	}
	return nil
}

func (c *Conn) admitHeaders(slot, stream int, headers []Header, end bool) {
	x := c.reserveCommand(slot, stream, FrameHeaders, end)
	for _, h := range headers {
		start := len(x.data)
		x.data = append(x.data, h.Name...)
		name := borrowedString(x.data[start:])
		start = len(x.data)
		x.data = append(x.data, h.Value...)
		x.headers = append(x.headers, Header{name, borrowedString(x.data[start:])})
	}
}

// SendHeaders admits response headers or trailers. A server may send 1xx
// responses before its final response. Trailers require END_STREAM. Admission
// copies fields; completion follows the entire HEADERS/CONTINUATION sequence.
func (r StreamRef) SendHeaders(headers []Header, end bool) (Ticket, error) {
	s := r.lookup()
	if s == nil || r.conn.Closed() {
		return Ticket{}, ErrStale
	}
	c := r.conn
	if c.outputEnded {
		return Ticket{}, ErrClosed
	}
	if !s.stream.canSendData() {
		return Ticket{}, ErrStreamClosed
	}
	if s.stream.Mode == StreamModeTunnel {
		return Ticket{}, ErrInvalidTransition
	}
	initial := c.role == ServerRole && !s.localHeaders
	status := 0
	length := s.localLength
	if initial {
		var err error
		status, length, err = s.validateResponse(headers, ServerRole)
		if err != nil || status < 200 && end {
			return Ticket{}, ErrHeaders
		}
	} else if !end || c.role == ServerRole && s.noResponseTrailers || validateTrailingHeaders(headers) != nil {
		return Ticket{}, ErrHeaders
	}
	if err := c.checkHeaders(headers); err != nil {
		return Ticket{}, err
	}
	i := c.availableCommand()
	if i < 0 {
		return Ticket{}, iox.ErrWouldBlock
	}
	if initial && status >= 200 && end && length > 0 {
		return Ticket{}, ErrHeaders
	}
	if !initial && s.localLength >= 0 && s.sent != s.localLength {
		return Ticket{}, ErrHeaders
	}
	if err := c.check(r, SendHeadersFrontier, headers, nil); err != nil {
		return Ticket{}, err
	}
	c.admitHeaders(i, r.slot, headers, end)
	s.localLength = length
	if initial && status >= 200 {
		s.noResponseTrailers = responseForbidsTrailers(status)
	}
	if !initial || status >= 200 {
		s.localHeaders = true
	}
	if s.connect && initial && status >= 200 && status < 300 {
		s.stream.Mode = StreamModeTunnel
		s.remoteLength = -1
	}
	_ = s.stream.SendHeaders(end)
	c.wake()
	return c.ticket(i), nil
}

// SendConnectResponse admits response headers for CONNECT. HTTP/2 permits
// informational responses other than 101. They require end=false and leave
// the request awaiting its final response.
// Admitting a 2xx response permits tunnel output ordered behind those headers.
func (r StreamRef) SendConnectResponse(status string, end bool) (Ticket, error) {
	s := r.lookup()
	if s == nil || !s.connect {
		return Ticket{}, ErrInvalidTransition
	}
	c := r.conn
	c.connectResponse[0] = Header{Name: ":status", Value: status}
	ticket, err := r.SendHeaders(c.connectResponse[:], end)
	c.connectResponse[0] = Header{}
	return ticket, err
}

// SendData copies and atomically admits the entire DATA command. Flow pressure
// after admission belongs to its ticket; never retry that accepted command.
func (r StreamRef) SendData(data []byte, end bool) (Ticket, error) {
	s := r.lookup()
	if s == nil || r.conn.Closed() {
		return Ticket{}, ErrStale
	}
	c := r.conn
	if c.outputEnded {
		return Ticket{}, ErrClosed
	}
	if !s.localHeaders || !s.stream.canSendData() {
		return Ticket{}, ErrInvalidTransition
	}
	if c.role == ClientRole && s.connect && !r.Tunnel() && len(data) != 0 {
		return Ticket{}, ErrInvalidTransition
	}
	if len(data) > c.opts.CommandBytes {
		return Ticket{}, ErrCapacity
	}
	if s.stream.Mode != StreamModeTunnel && s.localLength >= 0 &&
		(s.sent+int64(len(data)) > s.localLength || end && s.sent+int64(len(data)) != s.localLength) {
		return Ticket{}, ErrHeaders
	}
	if err := c.check(r, SendDataFrontier, nil, data); err != nil {
		return Ticket{}, err
	}
	i := c.availableCommand()
	if i < 0 {
		return Ticket{}, iox.ErrWouldBlock
	}
	x := c.reserveCommand(i, r.slot, FrameData, end)
	x.data = append(x.data, data...)
	s.sent += int64(len(data))
	_ = s.stream.SendData(end)
	c.wake()
	return c.ticket(i), nil
}

// Reset revokes the stream independently of ordinary command capacity.
// A client opening still awaiting transport admission is withdrawn without
// sending HEADERS or RST_STREAM. While the connection remains live, an
// admitted field block finishes before RST_STREAM.
// After [Conn.OutputEnd], Reset revokes the stream locally. A prepared Output
// remains borrowed until its owner releases it.
func (r StreamRef) Reset(code uint32) error {
	s := r.lookup()
	if s == nil || r.conn.Closed() {
		return ErrStale
	}
	r.conn.resetStream(r.slot, code, !r.conn.outputEnded)
	return nil
}

func (c *Conn) resetStream(i int, code uint32, notifyPeer bool) {
	s := &c.streams[i]
	if s.reset {
		c.reap(i) // Peer shutdown may have withdrawn the last queued reset.
		return
	}
	if notifyPeer {
		c.withdrawStreamOutput(i)
		notifyPeer = c.role == ServerRole || s.localOpened
	}
	s.reset = true
	c.pinStream(s)
	s.stream.Reset()
	s.resetPending, s.resetCode = notifyPeer, code
	if s.commandHead == s.commandTail {
		if s.commandHead != 0 {
			c.resetCommand(int(s.commandHead - 1))
		}
	} else {
		// Several completions can invoke callbacks. Preserve their slot order
		// even when a callback returns a ticket and a sibling reuses its slot.
		for j := range c.commands {
			x := &c.commands[j]
			if !x.used || x.done || int(x.stream) != i || x.streamGeneration != s.generation {
				continue
			}
			c.resetCommand(j)
			if s.commandHead == 0 {
				break
			}
		}
	}
	if c.opts.OnReset != nil {
		c.opts.OnReset(c.ref(i), code)
	}
	c.unpinStream(s)
	c.reap(i)
	c.wake()
}

func (c *Conn) resetCommand(i int) {
	if c.barrier == i || c.out.live && c.out.command == i {
		c.commands[i].err = ErrStreamReset
		return
	}
	c.complete(i, ErrStreamReset)
}

func headerValue(headers []Header, name string) string {
	for _, h := range headers {
		if h.Name == name {
			return h.Value
		}
	}
	return ""
}

func contentLength(headers []Header) (int64, error) {
	value := int64(-1)
	for _, h := range headers {
		if h.Name != "content-length" {
			continue
		}
		if h.Value == "" {
			return 0, ErrHeaders
		}
		n := int64(0)
		for j := range len(h.Value) {
			b := h.Value[j]
			if b < '0' || b > '9' || n > (1<<63-1-int64(b-'0'))/10 {
				return 0, ErrHeaders
			}
			n = n*10 + int64(b-'0')
		}
		if value >= 0 && value != n {
			return 0, ErrHeaders
		}
		value = n
	}
	return value, nil
}

func validateRequest(headers []Header, enabled bool, role Role) (string, int64, error) {
	var method string
	if IsExtendedConnect(headers) {
		if !enabled {
			return "", 0, ErrConnectNotEnabled
		}
		var seen uint8
		regular := false
		for _, h := range headers {
			if !validHTTP2FieldName(h.Name) || !validHTTP2FieldValue(h.Value) || invalidConnectionSpecificField(h.Name, h.Value, true) {
				return "", 0, ErrHeaders
			}
			if h.Name[0] == ':' {
				bit := pseudoHeaderBit(h.Name)
				if regular || bit == 0 || seen&bit != 0 || h.Value == "" {
					return "", 0, ErrHeaders
				}
				seen |= bit
			} else {
				regular = true
			}
		}
		if seen != pseudoMethod|pseudoProtocol|pseudoScheme|pseudoPath|pseudoAuthority {
			return "", 0, ErrHeaders
		}
		if !validToken(headerValue(headers, ":protocol")) || validateTarget(headers, role) != nil {
			return "", 0, ErrHeaders
		}
		method = "CONNECT"
	} else {
		var err error
		method, err = validateRegularRequestHeaders(headers, role)
		if err != nil {
			return "", 0, ErrHeaders
		}
	}
	length, err := contentLength(headers)
	return method, length, err
}

func responseForbidsTrailers(status int) bool {
	return status == 204 || status == 304
}

func (s *streamSlot) validateResponse(headers []Header, role Role) (int, int64, error) {
	status, regular := "", false
	statusSeen, hasLength := false, false
	for _, h := range headers {
		if !validHTTP2FieldName(h.Name) || !validHTTP2FieldValue(h.Value) || invalidConnectionSpecificField(h.Name, h.Value, false) {
			return 0, -1, ErrHeaders
		}
		if h.Name[0] == ':' {
			if regular || h.Name != ":status" || statusSeen {
				return 0, -1, ErrHeaders
			}
			status, statusSeen = h.Value, true
		} else {
			regular = true
			if h.Name == "content-length" {
				hasLength = true
			}
		}
	}
	if !validHTTPStatus(status) || status == "101" {
		return 0, -1, ErrHeaders
	}
	code := int(status[0]-'0')*100 + int(status[1]-'0')*10 + int(status[2]-'0')
	tunnel := s.connect && code >= 200 && code < 300
	if hasLength && role == ServerRole && (code < 200 || code == 204 || tunnel) {
		return 0, -1, ErrHeaders
	}
	if tunnel {
		return code, -1, nil // A recipient ignores Content-Length on successful CONNECT.
	}
	length := int64(-1)
	if hasLength {
		var err error
		length, err = contentLength(headers)
		if err != nil || code == 205 && !s.head && length > 0 {
			return 0, -1, ErrHeaders
		}
	}
	if code >= 200 && (s.head || code == 204 || code == 205 || code == 304) {
		length = 0
	}
	return code, length, nil
}
