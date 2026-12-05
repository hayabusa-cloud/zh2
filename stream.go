// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import "errors"

// StreamState represents the HTTP/2 stream lifecycle per RFC 9113 §5.1.
type StreamState uint8

const (
	StreamIdle StreamState = iota
	StreamOpen
	StreamHalfClosedLocal
	StreamHalfClosedRemote
	StreamClosed
)

// StreamMode distinguishes HTTP messages from ordinary and Extended CONNECT tunnels.
type StreamMode uint8

const (
	StreamModeHTTP StreamMode = iota
	StreamModeTunnel
)

// Stream errors.
var (
	ErrStreamClosed      = errors.New("zh2: stream closed")
	ErrStreamNotOpen     = errors.New("zh2: stream not in open state")
	ErrStreamReset       = errors.New("zh2: stream reset")
	ErrMaxConcurrent     = errors.New("zh2: max concurrent streams exceeded")
	ErrInvalidStreamID   = errors.New("zh2: invalid stream ID")
	ErrInvalidTransition = errors.New("zh2: invalid state transition")
)

// Stream holds per-stream state for an HTTP/2 connection.
type Stream struct {
	ID         uint32
	State      StreamState
	Mode       StreamMode
	RecvWindow FlowWindow
	SendWindow FlowWindow
}

// RecvHeaders transitions the stream on receiving HEADERS.
func (s *Stream) RecvHeaders(endStream bool) error {
	switch s.State {
	case StreamIdle:
		if endStream {
			s.State = StreamHalfClosedRemote
		} else {
			s.State = StreamOpen
		}
		return nil
	case StreamOpen, StreamHalfClosedLocal:
		// Trailing headers
		if endStream {
			return s.recvEndStream()
		}
		return nil
	default:
		return ErrInvalidTransition
	}
}

// RecvEndStream transitions the stream on receiving END_STREAM.
func (s *Stream) RecvEndStream() error {
	return s.recvEndStream()
}

func (s *Stream) canRecvData() bool {
	return s.State == StreamOpen || s.State == StreamHalfClosedLocal
}

func (s *Stream) recvEndStream() error {
	switch s.State {
	case StreamOpen:
		s.State = StreamHalfClosedRemote
		return nil
	case StreamHalfClosedLocal:
		s.State = StreamClosed
		return nil
	default:
		return ErrInvalidTransition
	}
}

// SendHeaders transitions the stream on sending HEADERS.
func (s *Stream) SendHeaders(endStream bool) error {
	switch s.State {
	case StreamIdle:
		if endStream {
			s.State = StreamHalfClosedLocal
		} else {
			s.State = StreamOpen
		}
		return nil
	case StreamOpen, StreamHalfClosedRemote:
		// Trailing headers or response headers
		if endStream {
			return s.sendEndStream()
		}
		return nil
	default:
		return ErrInvalidTransition
	}
}

// SendConnectResponse builds and records a CONNECT response.
// A 2xx response establishes tunnel mode. END_STREAM closes the sender's direction.
// The caller must already have validated the CONNECT request; Stream is a
// standalone state helper. Conn uses its own checked StreamRef capabilities.
func (s *Stream) SendConnectResponse(status string, endStream bool) ([]Header, error) {
	if !validHTTPStatus(status) || status == "101" || status[0] == '1' && endStream {
		return nil, ErrConnectInvalidStatus
	}
	headers := ConnectResponse(status)
	if err := s.SendHeaders(endStream); err != nil {
		return nil, err
	}
	if successHTTPStatus(status) {
		s.Mode = StreamModeTunnel
	}
	return headers, nil
}

// SendEndStream transitions the stream on sending END_STREAM.
func (s *Stream) SendEndStream() error {
	return s.sendEndStream()
}

// SendData transitions the stream on sending DATA.
func (s *Stream) SendData(endStream bool) error {
	if !s.canSendData() {
		return ErrInvalidTransition
	}
	if endStream {
		return s.sendEndStream()
	}
	return nil
}

func (s *Stream) canSendData() bool {
	return s.State == StreamOpen || s.State == StreamHalfClosedRemote
}

func (s *Stream) sendEndStream() error {
	switch s.State {
	case StreamOpen:
		s.State = StreamHalfClosedLocal
		return nil
	case StreamHalfClosedRemote:
		s.State = StreamClosed
		return nil
	default:
		return ErrInvalidTransition
	}
}

// Reset forces the stream to Closed state.
func (s *Stream) Reset() {
	s.State = StreamClosed
}

// StreamMap manages the set of active streams for a connection.
type StreamMap struct {
	streams       map[uint32]*Stream
	maxConcurrent uint32
	recvInitial   int32
	sendInitial   int32
}

// NewStreamMap creates a new stream map with the given limits.
// In this standalone capacity helper, zero maxConcurrent means unlimited;
// a zero HTTP/2 SETTINGS_MAX_CONCURRENT_STREAMS instead prevents new streams.
func NewStreamMap(maxConcurrent uint32, initialWindowSize int32) *StreamMap {
	return &StreamMap{
		streams:       make(map[uint32]*Stream),
		maxConcurrent: maxConcurrent,
		recvInitial:   initialWindowSize,
		sendInitial:   initialWindowSize,
	}
}

// Get returns the stream with the given ID, or nil if not found.
func (m *StreamMap) Get(id uint32) *Stream {
	return m.streams[id]
}

// Open creates or retrieves a stream. If the stream doesn't exist yet,
// it is created in the Idle state. Returns error if the concurrent
// stream limit would be exceeded.
func (m *StreamMap) Open(id uint32) (*Stream, error) {
	if s, ok := m.streams[id]; ok {
		return s, nil
	}

	// Count active (non-closed) streams.
	active := uint32(0)
	for _, s := range m.streams {
		if s.State != StreamClosed {
			active++
		}
	}
	if m.maxConcurrent > 0 && active >= m.maxConcurrent {
		return nil, ErrMaxConcurrent
	}

	s := &Stream{
		ID:         id,
		State:      StreamIdle,
		RecvWindow: FlowWindow{size: m.recvInitial},
		SendWindow: FlowWindow{size: m.sendInitial},
	}
	m.streams[id] = s
	return s, nil
}

// Remove removes a stream from the map.
func (m *StreamMap) Remove(id uint32) {
	delete(m.streams, id)
}

// ActiveCount returns the number of non-closed streams.
func (m *StreamMap) ActiveCount() int {
	count := 0
	for _, s := range m.streams {
		if s.State != StreamClosed {
			count++
		}
	}
	return count
}

// SetMaxConcurrent updates the capacity limit; zero means unlimited.
func (m *StreamMap) SetMaxConcurrent(max uint32) {
	m.maxConcurrent = max
}

// AdjustInitialWindow applies peer SETTINGS_INITIAL_WINDOW_SIZE to open send
// directions and to the initial send credit of idle and future streams.
// Receive credit remains local. Overflow leaves all windows unchanged.
func (m *StreamMap) AdjustInitialWindow(newSize int32) error {
	delta := newSize - m.sendInitial

	// Pre-check all streams for overflow (RFC 9113 §6.9.2).
	for _, s := range m.streams {
		if s.canSendData() {
			newWindow := int64(s.SendWindow.size) + int64(delta)
			if newWindow > 0x7FFFFFFF {
				return ErrFlowControlOverflow
			}
		}
	}

	m.sendInitial = newSize
	for _, s := range m.streams {
		if s.State == StreamIdle {
			s.SendWindow.size = newSize
		} else if s.canSendData() {
			s.SendWindow.size += delta
		}
	}
	return nil
}

// Cleanup removes all streams in the Closed state.
func (m *StreamMap) Cleanup() {
	for id, s := range m.streams {
		if s.State == StreamClosed {
			delete(m.streams, id)
		}
	}
}
