// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"testing"

	"code.hybscloud.com/zh2"
)

func TestDefaultConnSettings(t *testing.T) {
	s := zh2.DefaultConnSettings()
	if s.HeaderTableSize != 4096 {
		t.Fatalf("HeaderTableSize=%d", s.HeaderTableSize)
	}
	if !s.EnablePush {
		t.Fatal("EnablePush should be true by default")
	}
	if s.MaxConcurrentStreams != 100 {
		t.Fatalf("MaxConcurrentStreams=%d", s.MaxConcurrentStreams)
	}
	if s.InitialWindowSize != 65535 {
		t.Fatalf("InitialWindowSize=%d", s.InitialWindowSize)
	}
	if s.MaxFrameSize != 16384 {
		t.Fatalf("MaxFrameSize=%d", s.MaxFrameSize)
	}
	if s.EnableConnectProtocol {
		t.Fatal("EnableConnectProtocol should be false by default")
	}
}

func TestServerSettings(t *testing.T) {
	s := zh2.ServerSettings()
	if s.EnablePush {
		t.Fatal("server should disable push")
	}
	if !s.EnableConnectProtocol {
		t.Fatal("server should enable connect protocol")
	}
}

func TestConnSettingsToSettings(t *testing.T) {
	s := zh2.ServerSettings()
	settings := s.ToSettings()
	if len(settings) < 5 {
		t.Fatalf("expected at least 5 settings, got %d", len(settings))
	}

	found := make(map[uint16]uint32)
	for _, set := range settings {
		found[set.ID] = set.Value
	}

	if v, ok := found[zh2.SettingsEnablePush]; !ok || v != 0 {
		t.Fatalf("EnablePush=%d", v)
	}
	if v, ok := found[zh2.SettingsEnableConnectProtocol]; !ok || v != 1 {
		t.Fatalf("EnableConnectProtocol=%d", v)
	}
}

func TestConnSettingsApply(t *testing.T) {
	s := zh2.DefaultConnSettings()
	if err := s.ApplySettings([]zh2.Setting{
		{zh2.SettingsMaxFrameSize, 32768},
		{zh2.SettingsEnablePush, 0},
		{zh2.SettingsMaxConcurrentStreams, 256},
		{zh2.SettingsInitialWindowSize, 131072},
		{zh2.SettingsHeaderTableSize, 8192},
		{zh2.SettingsMaxHeaderListSize, 65536},
		{zh2.SettingsEnableConnectProtocol, 1},
	}); err != nil {
		t.Fatal(err)
	}

	if s.MaxFrameSize != 32768 {
		t.Fatalf("MaxFrameSize=%d", s.MaxFrameSize)
	}
	if s.EnablePush {
		t.Fatal("EnablePush should be false")
	}
	if s.MaxConcurrentStreams != 256 {
		t.Fatalf("MaxConcurrentStreams=%d", s.MaxConcurrentStreams)
	}
	if s.InitialWindowSize != 131072 {
		t.Fatalf("InitialWindowSize=%d", s.InitialWindowSize)
	}
	if s.HeaderTableSize != 8192 {
		t.Fatalf("HeaderTableSize=%d", s.HeaderTableSize)
	}
	if s.MaxHeaderListSize != 65536 {
		t.Fatalf("MaxHeaderListSize=%d", s.MaxHeaderListSize)
	}
	if !s.EnableConnectProtocol {
		t.Fatal("EnableConnectProtocol should be true")
	}
}

func TestConnSettingsToSettingsRoundTrip(t *testing.T) {
	original := zh2.ServerSettings()
	original.MaxHeaderListSize = 65536

	settings := original.ToSettings()

	applied := zh2.DefaultConnSettings()
	if err := applied.ApplySettings(settings); err != nil {
		t.Fatal(err)
	}

	if applied.EnablePush != original.EnablePush {
		t.Fatal("EnablePush mismatch")
	}
	if applied.MaxFrameSize != original.MaxFrameSize {
		t.Fatal("MaxFrameSize mismatch")
	}
	if applied.EnableConnectProtocol != original.EnableConnectProtocol {
		t.Fatal("EnableConnectProtocol mismatch")
	}
}

func TestConnSettingsToSettingsDefaultPush(t *testing.T) {
	// When EnablePush is true (default), it should NOT appear in settings
	s := zh2.DefaultConnSettings()
	settings := s.ToSettings()
	for _, set := range settings {
		if set.ID == zh2.SettingsEnablePush {
			t.Fatal("EnablePush should not be in settings when true")
		}
	}
}

func TestConnSettingsHeaderListSizePresence(t *testing.T) {
	for _, tc := range []struct {
		limit uint32
		set   bool
	}{
		{0, false}, {0, true}, {4096, false}, {^uint32(0), true},
	} {
		s := zh2.DefaultConnSettings()
		s.MaxHeaderListSize, s.MaxHeaderListSizeSet = tc.limit, tc.set
		want := tc.set || tc.limit != 0
		found := false
		for _, setting := range s.ToSettings() {
			if setting.ID == zh2.SettingsMaxHeaderListSize {
				if found || setting.Value != tc.limit {
					t.Fatalf("incorrect or repeated limit: %+v", setting)
				}
				found = true
			}
		}
		var peer zh2.ConnSettings
		if err := peer.ApplySettings(s.ToSettings()); err != nil {
			t.Fatal(err)
		}
		if err := peer.ApplySettings([]zh2.Setting{{ID: zh2.SettingsHeaderTableSize, Value: 0}}); err != nil {
			t.Fatal(err)
		}
		if found != want || peer.MaxHeaderListSizeSet != want || peer.MaxHeaderListSize != tc.limit {
			t.Fatalf("limit %d set=%t: found=%t, peer=%+v", tc.limit, tc.set, found, peer)
		}
	}
}

func TestConnPhaseValues(t *testing.T) {
	if zh2.ConnExpectPreface != 0 {
		t.Fatal("ConnExpectPreface should be 0")
	}
	if zh2.ConnActive != 2 {
		t.Fatal("ConnActive should be 2")
	}
	if zh2.ConnClosed != 4 {
		t.Fatal("ConnClosed should be 4")
	}
}

func TestApplySettingsRejectsInvalidEnablePush(t *testing.T) {
	s := zh2.DefaultConnSettings()
	err := s.ApplySettings([]zh2.Setting{{zh2.SettingsEnablePush, 2}})
	if err == nil {
		t.Fatal("expected error for ENABLE_PUSH=2")
	}
}

func TestApplySettingsRejectsOversizedWindow(t *testing.T) {
	s := zh2.DefaultConnSettings()
	err := s.ApplySettings([]zh2.Setting{{zh2.SettingsInitialWindowSize, 0x80000000}})
	if err == nil {
		t.Fatal("expected error for window > 2^31-1")
	}
}

func TestApplySettingsRejectsInvalidFrameSize(t *testing.T) {
	s := zh2.DefaultConnSettings()
	err := s.ApplySettings([]zh2.Setting{{zh2.SettingsMaxFrameSize, 100}})
	if err == nil {
		t.Fatal("expected error for frame size < 2^14")
	}
	err = s.ApplySettings([]zh2.Setting{{zh2.SettingsMaxFrameSize, 16777216}})
	if err == nil {
		t.Fatal("expected error for frame size > 2^24-1")
	}
}

func TestApplySettingsRejectsInvalidConnectProtocol(t *testing.T) {
	s := zh2.DefaultConnSettings()
	err := s.ApplySettings([]zh2.Setting{{zh2.SettingsEnableConnectProtocol, 2}})
	if err == nil {
		t.Fatal("expected error for ENABLE_CONNECT_PROTOCOL=2")
	}
}

func TestConnectSettingRemainsEnabled(t *testing.T) {
	off := zh2.Setting{ID: zh2.SettingsEnableConnectProtocol, Value: 0}
	on := zh2.Setting{ID: zh2.SettingsEnableConnectProtocol, Value: 1}
	settings := zh2.DefaultConnSettings()
	if err := settings.ApplySettings([]zh2.Setting{off, on, on}); err != nil || !settings.EnableConnectProtocol {
		t.Fatalf("enable: enabled=%t err=%v", settings.EnableConnectProtocol, err)
	}
	if err := settings.ApplySettings([]zh2.Setting{off}); err != zh2.ErrProtocolError || !settings.EnableConnectProtocol {
		t.Fatalf("reversal: enabled=%t err=%v", settings.EnableConnectProtocol, err)
	}
	fresh := zh2.DefaultConnSettings()
	if err := fresh.ApplySettings([]zh2.Setting{on, off}); err != zh2.ErrProtocolError || !fresh.EnableConnectProtocol {
		t.Fatalf("same batch: enabled=%t err=%v", fresh.EnableConnectProtocol, err)
	}
}
