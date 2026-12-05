// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"testing"

	"code.hybscloud.com/zh2"
)

// --- Stream State Machine ---

func TestStreamIdleToOpen(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamIdle}
	if err := s.RecvHeaders(false); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamOpen {
		t.Fatalf("state=%d, want Open", s.State)
	}
}

func TestStreamIdleToHalfClosedRemote(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamIdle}
	if err := s.RecvHeaders(true); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamHalfClosedRemote {
		t.Fatalf("state=%d", s.State)
	}
}

func TestStreamIdleToOpenSend(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamIdle}
	if err := s.SendHeaders(false); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamOpen {
		t.Fatalf("state=%d", s.State)
	}
}

func TestStreamIdleToHalfClosedLocalSend(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamIdle}
	if err := s.SendHeaders(true); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamHalfClosedLocal {
		t.Fatalf("state=%d", s.State)
	}
}

func TestStreamOpenRecvEndStream(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamOpen}
	if err := s.RecvEndStream(); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamHalfClosedRemote {
		t.Fatalf("state=%d", s.State)
	}
}

func TestStreamOpenSendEndStream(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamOpen}
	if err := s.SendEndStream(); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamHalfClosedLocal {
		t.Fatalf("state=%d", s.State)
	}
}

func TestStreamOpenSendData(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamOpen}
	if err := s.SendData(false); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamOpen {
		t.Fatalf("state=%d, want Open", s.State)
	}
}

func TestStreamOpenSendDataEndStream(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamOpen}
	if err := s.SendData(true); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamHalfClosedLocal {
		t.Fatalf("state=%d, want HalfClosedLocal", s.State)
	}
}

func TestStreamHalfClosedRemoteSendDataEndStream(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamHalfClosedRemote}
	if err := s.SendData(true); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamClosed {
		t.Fatalf("state=%d, want Closed", s.State)
	}
}

func TestStreamHalfClosedLocalRecvEndStream(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamHalfClosedLocal}
	if err := s.RecvEndStream(); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamClosed {
		t.Fatalf("state=%d", s.State)
	}
}

func TestStreamHalfClosedRemoteSendEndStream(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamHalfClosedRemote}
	if err := s.SendEndStream(); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamClosed {
		t.Fatalf("state=%d", s.State)
	}
}

func TestStreamReset(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamOpen}
	s.Reset()
	if s.State != zh2.StreamClosed {
		t.Fatalf("state=%d", s.State)
	}
}

func TestStreamInvalidRecvEndStream(t *testing.T) {
	states := []zh2.StreamState{zh2.StreamIdle, zh2.StreamHalfClosedRemote, zh2.StreamClosed}
	for _, st := range states {
		s := zh2.Stream{State: st}
		if err := s.RecvEndStream(); err == nil {
			t.Fatalf("state=%d: expected error", st)
		}
	}
}

func TestStreamInvalidSendEndStream(t *testing.T) {
	states := []zh2.StreamState{zh2.StreamIdle, zh2.StreamHalfClosedLocal, zh2.StreamClosed}
	for _, st := range states {
		s := zh2.Stream{State: st}
		if err := s.SendEndStream(); err == nil {
			t.Fatalf("state=%d: expected error", st)
		}
	}
}

func TestStreamInvalidSendData(t *testing.T) {
	states := []zh2.StreamState{zh2.StreamIdle, zh2.StreamHalfClosedLocal, zh2.StreamClosed}
	for _, st := range states {
		s := zh2.Stream{State: st}
		if err := s.SendData(false); err == nil {
			t.Fatalf("state=%d: expected error", st)
		}
	}
}

func TestStreamInvalidRecvHeaders(t *testing.T) {
	states := []zh2.StreamState{zh2.StreamHalfClosedRemote, zh2.StreamClosed}
	for _, st := range states {
		s := zh2.Stream{State: st}
		if err := s.RecvHeaders(false); err == nil {
			t.Fatalf("state=%d: expected error", st)
		}
	}
}

func TestStreamInvalidSendHeaders(t *testing.T) {
	states := []zh2.StreamState{zh2.StreamHalfClosedLocal, zh2.StreamClosed}
	for _, st := range states {
		s := zh2.Stream{State: st}
		if err := s.SendHeaders(false); err == nil {
			t.Fatalf("state=%d: expected error", st)
		}
	}
}

func TestStreamTrailingHeaders(t *testing.T) {
	// Trailing headers on open stream with END_STREAM
	s := zh2.Stream{State: zh2.StreamOpen}
	if err := s.RecvHeaders(true); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamHalfClosedRemote {
		t.Fatalf("state=%d", s.State)
	}
}

func TestStreamSendTrailingHeaders(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamOpen}
	if err := s.SendHeaders(true); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamHalfClosedLocal {
		t.Fatalf("state=%d", s.State)
	}
}

func TestStreamRecvHeadersOpenNoES(t *testing.T) {
	// Recv HEADERS on open stream without END_STREAM (e.g., informational)
	s := zh2.Stream{State: zh2.StreamOpen}
	if err := s.RecvHeaders(false); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamOpen {
		t.Fatalf("state=%d", s.State)
	}
}

func TestStreamSendHeadersOpenNoES(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamOpen}
	if err := s.SendHeaders(false); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamOpen {
		t.Fatalf("state=%d", s.State)
	}
}

func TestStreamRecvHeadersHalfClosedLocal(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamHalfClosedLocal}
	if err := s.RecvHeaders(true); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamClosed {
		t.Fatalf("state=%d", s.State)
	}
}

func TestStreamSendHeadersHalfClosedRemoteES(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamHalfClosedRemote}
	if err := s.SendHeaders(true); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamClosed {
		t.Fatalf("state=%d", s.State)
	}
}

func TestStreamRecvHeadersHalfClosedLocalNoES(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamHalfClosedLocal}
	if err := s.RecvHeaders(false); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamHalfClosedLocal {
		t.Fatalf("state=%d", s.State)
	}
}

func TestStreamSendHeadersHalfClosedRemoteNoES(t *testing.T) {
	s := zh2.Stream{State: zh2.StreamHalfClosedRemote}
	if err := s.SendHeaders(false); err != nil {
		t.Fatal(err)
	}
	if s.State != zh2.StreamHalfClosedRemote {
		t.Fatalf("state=%d", s.State)
	}
}

// --- Stream Map ---

func TestStreamMapOpen(t *testing.T) {
	m := zh2.NewStreamMap(100, 65535)
	s, err := m.Open(1)
	if err != nil {
		t.Fatal(err)
	}
	if s.ID != 1 || s.State != zh2.StreamIdle {
		t.Fatalf("stream=%v", s)
	}
}

func TestStreamMapOpenDuplicate(t *testing.T) {
	m := zh2.NewStreamMap(100, 65535)
	s1, _ := m.Open(1)
	s1.State = zh2.StreamOpen
	s2, err := m.Open(1)
	if err != nil {
		t.Fatal(err)
	}
	if s1 != s2 {
		t.Fatal("expected same stream pointer")
	}
}

func TestStreamMapMaxConcurrent(t *testing.T) {
	m := zh2.NewStreamMap(2, 65535)
	s1, _ := m.Open(1)
	s1.State = zh2.StreamOpen
	s2, _ := m.Open(3)
	s2.State = zh2.StreamOpen
	_, err := m.Open(5)
	if err == nil {
		t.Fatal("expected max concurrent error")
	}
}

func TestStreamMapGet(t *testing.T) {
	m := zh2.NewStreamMap(100, 65535)
	if m.Get(1) != nil {
		t.Fatal("expected nil")
	}
	m.Open(1)
	if m.Get(1) == nil {
		t.Fatal("expected stream")
	}
}

func TestStreamMapRemove(t *testing.T) {
	m := zh2.NewStreamMap(100, 65535)
	m.Open(1)
	m.Remove(1)
	if m.Get(1) != nil {
		t.Fatal("expected nil after remove")
	}
}

func TestStreamMapActiveCount(t *testing.T) {
	m := zh2.NewStreamMap(100, 65535)
	s1, _ := m.Open(1)
	s1.State = zh2.StreamOpen
	s2, _ := m.Open(3)
	s2.State = zh2.StreamClosed
	if m.ActiveCount() != 1 {
		t.Fatalf("active=%d, want 1", m.ActiveCount())
	}
}

func TestStreamMapCleanup(t *testing.T) {
	m := zh2.NewStreamMap(100, 65535)
	s1, _ := m.Open(1)
	s1.State = zh2.StreamClosed
	s2, _ := m.Open(3)
	s2.State = zh2.StreamOpen
	m.Cleanup()
	if m.Get(1) != nil {
		t.Fatal("expected stream 1 removed")
	}
	if m.Get(3) == nil {
		t.Fatal("expected stream 3 kept")
	}
}

func TestStreamMapSetMaxConcurrent(t *testing.T) {
	m := zh2.NewStreamMap(10, 65535)
	m.SetMaxConcurrent(1)
	s1, _ := m.Open(1)
	s1.State = zh2.StreamOpen
	_, err := m.Open(3)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestStreamMapAdjustInitialWindow(t *testing.T) {
	m := zh2.NewStreamMap(100, 65535)
	s, _ := m.Open(1)
	s.State = zh2.StreamOpen
	s.SendWindow = zh2.NewFlowWindow(65535)

	// Reduce initial window size by 10000
	if err := m.AdjustInitialWindow(55535); err != nil {
		t.Fatal(err)
	}

	if s.SendWindow.Available() != 55535 {
		t.Fatalf("window=%d, want 55535", s.SendWindow.Available())
	}
}

func TestStreamMapAdjustInitialWindowNegative(t *testing.T) {
	m := zh2.NewStreamMap(100, 1000)
	s, _ := m.Open(1)
	s.State = zh2.StreamOpen
	s.SendWindow = zh2.NewFlowWindow(500) // consumed 500 already

	// Reduce initial window to 0 (delta = 0 - 1000 = -1000)
	if err := m.AdjustInitialWindow(0); err != nil {
		t.Fatal(err)
	}

	// Window was 500, delta is -1000, result is -500
	if s.SendWindow.Available() != -500 {
		t.Fatalf("window=%d, want -500", s.SendWindow.Available())
	}
}

func TestStreamMapInitialWindowsAcrossActivation(t *testing.T) {
	m := zh2.NewStreamMap(100, 65535)
	s1, _ := m.Open(1)
	s1.State = zh2.StreamClosed
	s2, _ := m.Open(3)
	if err := m.AdjustInitialWindow(32768); err != nil {
		t.Fatal(err)
	}
	if s1.SendWindow.Available() != 65535 {
		t.Fatalf("closed stream window changed: %d", s1.SendWindow.Available())
	}
	s3, err := m.Open(5)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []*zh2.Stream{s2, s3} {
		if err := s.SendHeaders(false); err != nil {
			t.Fatal(err)
		}
		if s.SendWindow.Available() != 32768 || s.RecvWindow.Available() != 65535 {
			t.Fatalf("stream %d send=%d recv=%d", s.ID, s.SendWindow.Available(), s.RecvWindow.Available())
		}
	}
}

func TestStreamMapAdjustInitialWindowOverflow(t *testing.T) {
	m := zh2.NewStreamMap(100, 65535)
	s, _ := m.Open(1)
	s.State = zh2.StreamOpen
	s.SendWindow = zh2.NewFlowWindow(0x7FFFFFFF) // at max
	idle, _ := m.Open(3)
	localClosed, _ := m.Open(5)
	localClosed.State = zh2.StreamHalfClosedLocal
	localClosed.SendWindow = zh2.NewFlowWindow(0x7FFFFFFF)

	// Any positive delta should cause overflow
	err := m.AdjustInitialWindow(65536)
	if err != zh2.ErrFlowControlOverflow {
		t.Fatalf("expected ErrFlowControlOverflow, got %v", err)
	}
	fresh, err := m.Open(7)
	if err != nil || fresh.SendWindow.Available() != 65535 || idle.SendWindow.Available() != 65535 {
		t.Fatal("rejected SETTINGS changed an initial window")
	}
	s.State = zh2.StreamClosed
	if err := m.AdjustInitialWindow(65536); err != nil || localClosed.SendWindow.Available() != 0x7FFFFFFF {
		t.Fatalf("retired send direction changed or prevented update: %v", err)
	}
}

func TestStreamMapMaxConcurrentZeroUnlimited(t *testing.T) {
	m := zh2.NewStreamMap(0, 65535)
	for i := uint32(1); i <= 1000; i += 2 {
		s, err := m.Open(i)
		if err != nil {
			t.Fatalf("open stream %d: %v", i, err)
		}
		s.State = zh2.StreamOpen
	}
	if m.ActiveCount() != 500 {
		t.Fatalf("active=%d", m.ActiveCount())
	}
}
