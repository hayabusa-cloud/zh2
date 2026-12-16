// ©Hayabusa Cloud Co., Ltd. 2026.  All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import (
	"math/bits"

	"code.hybscloud.com/iox"
)

// Request atomically admits client request HEADERS and returns a stream and
// completion ticket. Every error leaves stream IDs and encoder state unchanged.
// Ordinary requests may follow Start immediately. Supply a known authority
// in :authority and an explicit destination port for ordinary CONNECT. Any
// Host field must agree with that destination. For HTTP and HTTPS, pass
// the escaped path and optional query in :path. Admission copies the fields verbatim.
//
// At the peer's stream limit, Request returns [iox.ErrWouldBlock] before
// validating the fields. Extended CONNECT requires peer opt-in or Request
// returns [ErrConnectNotEnabled]. CONNECT has no request body. The length
// check returns [ErrHeaders] for a positive Content-Length on either form.
//
// After [iox.ErrWouldBlock], recheck all waiting requests on the next Wake.
// A wake can also signal that the connection has closed.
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
	if c.clientOpenings()+uint32(c.queuedRequests) >= c.peer.MaxConcurrentStreams {
		return c.refusedRequest(iox.ErrWouldBlock)
	}
	method, length, err := validateRequest(headers, c.peer.EnableConnectProtocol, ClientRole)
	if err != nil {
		return StreamRef{}, Ticket{}, err
	}
	if length > 0 && (end || method == methodConnect) {
		return StreamRef{}, Ticket{}, ErrHeaders
	}
	if err := c.checkHeaders(headers); err != nil {
		return StreamRef{}, Ticket{}, err
	}
	slot := c.availableCommand()
	if slot < 0 {
		return c.refusedRequest(iox.ErrWouldBlock)
	}
	if err := c.check(StreamRef{}, RequestFrontier, headers, nil); err != nil {
		return c.refusedRequest(err)
	}
	i := c.allocateStream(c.nextLocal)
	if i < 0 {
		return c.refusedRequest(iox.ErrWouldBlock)
	}
	s := &c.streams[i]
	s.method = method
	s.localRemaining = length
	c.admitHeaders(slot, i, headers, end)
	s.localHeaders = true
	_ = s.stream.SendHeaders(end)
	s.requestHeld = true
	c.queuedRequests++
	c.nextLocal += 2
	c.wake()
	return c.ref(i), c.ticket(slot), nil
}

// One wake covers all capacity refusals and guard rejections since the
// previous signal. Only the caller interprets a guard's error.
func (c *Conn) refusedRequest(err error) (StreamRef, Ticket, error) {
	if c.opts.Wake != nil {
		c.pending |= wakeRequest
	}
	return StreamRef{}, Ticket{}, err
}

func (c *Conn) checkHeaders(headers []Header) error {
	if len(headers) > c.opts.HeaderFields {
		return ErrCapacity
	}
	// With raw strings, the field's 32-byte charge also covers
	// the HPACK lengths, representation and pending table updates.
	limit := uint64(c.opts.HeaderBytes)
	if c.peer.MaxHeaderListSizeSet {
		limit = min(limit, uint64(c.peer.MaxHeaderListSize))
	}
	size := uint64(len(headers)) * staticEntrySize
	for _, h := range headers {
		size += uint64(len(h.Name)) + uint64(len(h.Value))
		if size > limit {
			return ErrCapacity
		}
	}
	return nil
}

func (c *Conn) admitHeaders(slot, stream int, headers []Header, end bool) {
	x := c.reserveCommand(slot, stream, FrameHeaders, nil, end)
	data := c.commandStorage(slot)[:0]
	for _, h := range headers {
		start := len(data)
		data = append(data, h.Name...)
		name := borrowedString(data[start:])
		start = len(data)
		data = append(data, h.Value...)
		x.headers = append(x.headers, Header{name, borrowedString(data[start:])})
	}
}

// SendHeaders admits response headers or trailers. A server may send 1xx
// responses before its final response. Trailers require END_STREAM. On a
// CONNECT request, the client can send trailers only after a non-2xx final
// response. Admission copies the fields. Completion follows the last frame
// in the field block.
func (r StreamRef) SendHeaders(headers []Header, end bool) (Ticket, error) {
	s := r.lookup()
	if s == nil {
		return Ticket{}, ErrStale
	}
	return r.sendHeaders(s, headers, end)
}

func (r StreamRef) sendHeaders(s *streamSlot, headers []Header, end bool) (Ticket, error) {
	c := r.conn
	if c.outputEnded {
		return Ticket{}, ErrClosed
	}
	if !s.stream.canSendData() {
		return Ticket{}, ErrStreamClosed
	}
	if s.stream.Mode == StreamModeTunnel || c.role == ClientRole && s.method == methodConnect && !s.remoteHeaders {
		return Ticket{}, ErrInvalidTransition
	}
	initial := c.role == ServerRole && !s.localHeaders
	status := 0
	length := s.localRemaining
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
	if !initial && s.localRemaining > 0 {
		return Ticket{}, ErrHeaders
	}
	if err := c.check(r, SendHeadersFrontier, headers, nil); err != nil {
		return Ticket{}, err
	}
	c.admitHeaders(i, int(r.slot), headers, end)
	s.localRemaining = length
	if initial && status >= 200 {
		s.noResponseTrailers = responseForbidsTrailers(status)
	}
	if !initial || status >= 200 {
		s.localHeaders = true
	}
	if s.method == methodConnect && initial && status >= 200 && status < 300 {
		s.stream.Mode = StreamModeTunnel
		s.remoteRemaining = -1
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
	if s == nil {
		return Ticket{}, ErrStale
	}
	if s.method != methodConnect {
		return Ticket{}, ErrInvalidTransition
	}
	c := r.conn
	c.connectResponse[0] = Header{Name: ":status", Value: status}
	ticket, err := r.sendHeaders(s, c.connectResponse[:], end)
	c.connectResponse[0] = Header{}
	return ticket, err
}

// SendData copies and atomically admits the entire DATA command. Flow pressure
// after admission belongs to its ticket; never retry that accepted command.
func (r StreamRef) SendData(data []byte, end bool) (Ticket, error) {
	s := r.lookup()
	if s == nil {
		return Ticket{}, ErrStale
	}
	c := r.conn
	if c.outputEnded {
		return Ticket{}, ErrClosed
	}
	if !s.localHeaders || !s.stream.canSendData() {
		return Ticket{}, ErrInvalidTransition
	}
	if c.role == ClientRole && s.method == methodConnect && s.stream.Mode != StreamModeTunnel && len(data) != 0 {
		return Ticket{}, ErrInvalidTransition
	}
	if len(data) > c.opts.CommandBytes {
		return Ticket{}, ErrCapacity
	}
	left, ok := bodyRemaining(s.localRemaining, len(data), end)
	if !ok {
		return Ticket{}, ErrHeaders
	}
	if err := c.check(r, SendDataFrontier, nil, data); err != nil {
		return Ticket{}, err
	}
	i := c.availableCommand()
	if i < 0 {
		return Ticket{}, iox.ErrWouldBlock
	}
	c.reserveCommand(i, int(r.slot), FrameData, data, end)
	s.localRemaining = left
	_ = s.stream.SendData(end)
	c.wake()
	return c.ticket(i), nil
}

// Reset revokes the stream independently of ordinary command capacity.
// A client opening still awaiting transport admission is withdrawn without
// sending HEADERS or RST_STREAM. While the connection remains live, an
// admitted field block finishes before RST_STREAM. If the transport has
// accepted the local END_STREAM and the peer ends its direction before
// the reset is admitted, the cancellation stays local.
// After [Conn.OutputEnd], Reset revokes the stream locally. A prepared Output
// remains borrowed until its owner releases it. If a connection failure has
// already closed the stream, Reset on a valid reference has no effect.
func (r StreamRef) Reset(code uint32) error {
	s := r.lookup()
	if s == nil {
		return ErrStale
	}
	if c := r.conn; c.err == nil && !s.reset {
		notify := !c.outputEnded
		if notify && s.localEnded {
			// Only transport admission commits the local end. StreamClosed
			// alone can still include a queued final command.
			notify = s.stream.State != StreamClosed
			s.withdrawOnEnd = notify
		}
		c.resetStream(int(r.slot), code, notify)
	}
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
	if notifyPeer {
		s.resetCode = code
		c.resets.Add(i)
		c.resetSlots++
	}
	c.endReceive(i)
	if s.commandHead == s.commandTail {
		if s.commandHead != 0 {
			c.resetCommand(int(s.commandHead - 1))
		}
	} else {
		c.resetCommands(s.commandHead)
	}
	if c.opts.OnReset != nil {
		c.opts.OnReset(c.ref(i), code)
	}
	c.unpinStream(s)
	c.reap(i)
	c.wake()
}

// A peer reset or a crossed end can retire a pending reset.
func (c *Conn) clearReset(i int) {
	if c.resets.Has(i) {
		c.streams[i].withdrawOnEnd = false
		c.resets.Remove(i)
		c.resetSlots--
	}
}

// The pinned, reset stream cannot acquire new commands. Capture its slots
// before callbacks can unlink them and reuse them on other streams. A run
// of consecutive slots is already in delivery order.
func (c *Conn) resetCommands(head uint16) {
	last := head
	for {
		next := c.commands[last-1].next
		if next == 0 {
			break
		}
		if next != last+1 {
			c.resetPages(head)
			return
		}
		last = next
	}
	for i := int(head) - 1; i < int(last); i++ {
		c.resetCommand(i)
	}
}

// Group the 16-bit slot numbers by high byte. Read a whole page before
// invoking its first callback. Later pages still own their links, even if
// an earlier callback resets a sibling that reused a completed slot.
func (c *Conn) resetPages(head uint16) {
	var pages [256]uint16
	var present [4]uint64
	for link := head; link != 0; link = c.commands[link-1].next {
		page := (link - 1) / 256
		c.commands[link-1].resetNext, pages[page] = pages[page], link
		present[page/64] |= 1 << (page % 64)
	}
	for group, word := range present {
		for ; word != 0; word &= word - 1 {
			page := group*64 + bits.TrailingZeros64(word)
			var slots [4]uint64
			for link := pages[page]; link != 0; link = c.commands[link-1].resetNext {
				offset := (link - 1) % 256
				slots[offset/64] |= 1 << (offset % 64)
			}
			for i, mask := range slots {
				c.resetWord(page*256+i*64, mask)
			}
		}
	}
}

func (c *Conn) resetWord(base int, word uint64) {
	for ; word != 0; word &= word - 1 {
		c.resetCommand(base + bits.TrailingZeros64(word))
	}
}

func (c *Conn) resetCommand(i int) {
	if c.commands[i].done {
		return // A prior completion callback aborted the connection.
	}
	if c.barrier == uint16(i+1) || c.out.live && c.out.command == i {
		c.commands[i].err = ErrStreamReset
		return
	}
	c.complete(i, ErrStreamReset)
}

func contentLength(headers []Header) (int64, error) {
	value := int64(-1)
	for _, h := range headers {
		if h.Name == "content-length" {
			var err error
			value, err = parseContentLength(value, h.Value)
			if err != nil {
				return 0, err
			}
		}
	}
	return value, nil
}

// Each occurrence must name the same nonnegative length.
func parseContentLength(previous int64, value string) (int64, error) {
	if value == "" {
		return 0, ErrHeaders
	}
	n := int64(0)
	for j := range len(value) {
		b := value[j]
		if b < '0' || b > '9' || n > (1<<63-1-int64(b-'0'))/10 {
			return 0, ErrHeaders
		}
		n = n*10 + int64(b-'0')
	}
	if previous >= 0 && previous != n {
		return 0, ErrHeaders
	}
	return n, nil
}

func validateRequest(headers []Header, enabled bool, role Role) (methodKind, int64, error) {
	target := requestTarget{fields: headers}
	fields, ok := target.readPseudo()
	if ok {
		hosts, length, valid := validateRequestFields(fields)
		if valid && target.valid(hosts, role, enabled) {
			switch target.value(target.method) {
			case "HEAD":
				return methodHead, length, nil
			case "CONNECT":
				return methodConnect, length, nil
			default:
				return methodOther, length, nil
			}
		}
	}
	// Disabled Extended CONNECT takes precedence even when a malformed
	// field precedes the method or protocol. Only refusals need this probe.
	if !enabled && IsExtendedConnect(headers) {
		return methodOther, 0, ErrConnectNotEnabled
	}
	return methodOther, 0, ErrHeaders
}

// Only the span from the first Host through the last can require a second
// look for destination agreement. With :authority alone this span is empty.
func validateRequestFields(fields []Header) ([]Header, int64, bool) {
	first, limit := 0, 0
	length := int64(-1)
	for i, h := range fields {
		if !validRequestField(h) {
			return nil, 0, false
		}
		switch h.Name {
		case "host":
			if limit == 0 {
				first = i
			}
			limit = i + 1
		case "content-length":
			var err error
			length, err = parseContentLength(length, h.Value)
			if err != nil {
				return nil, 0, false
			}
		}
	}
	return fields[first:limit], length, true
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
	tunnel := s.method == methodConnect && code >= 200 && code < 300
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
		if err != nil || code == 205 && s.method != methodHead && length > 0 {
			return 0, -1, ErrHeaders
		}
	}
	if code >= 200 && (s.method == methodHead || code == 204 || code == 205 || code == 304) {
		length = 0
	}
	return code, length, nil
}
