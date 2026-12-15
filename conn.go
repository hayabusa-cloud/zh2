// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

// ConnPhase represents the HTTP/2 connection lifecycle phase.
type ConnPhase uint8

const (
	ConnExpectPreface ConnPhase = iota
	ConnExpectSettings
	ConnActive
	ConnDraining
	ConnClosed
)

// ConnSettings holds the negotiated HTTP/2 settings for a connection.
type ConnSettings struct {
	HeaderTableSize       uint32
	EnablePush            bool
	MaxConcurrentStreams  uint32
	InitialWindowSize     uint32
	MaxFrameSize          uint32
	MaxHeaderListSize     uint32
	EnableConnectProtocol bool
	// MaxHeaderListSizeSet records an explicit limit, including zero.
	// ToSettings also emits a positive MaxHeaderListSize assigned directly.
	MaxHeaderListSizeSet bool
}

// DefaultConnSettings returns RFC 9113 settings with a local concurrency
// recommendation of 100. The initial peer limit on a Conn is unlimited until
// the peer advertises a limit.
func DefaultConnSettings() ConnSettings {
	return ConnSettings{
		HeaderTableSize:       DefaultHeaderTableSize,
		EnablePush:            true,
		MaxConcurrentStreams:  DefaultMaxConcurrentStreams,
		InitialWindowSize:     DefaultInitialWindowSize,
		MaxFrameSize:          DefaultMaxFrameSize,
		EnableConnectProtocol: false,
	}
}

// ServerSettings returns recommended server-side settings.
// Server push is disabled. Extended CONNECT (RFC 8441) is enabled.
func ServerSettings() ConnSettings {
	s := DefaultConnSettings()
	s.EnablePush = false
	s.EnableConnectProtocol = true
	return s
}

// ToSettings converts ConnSettings to a slice of Setting parameters
// suitable for encoding in a SETTINGS frame. It includes MaxConcurrentStreams
// even when zero prevents new streams. Set MaxHeaderListSizeSet to advertise
// an explicit zero field-section limit.
func (cs ConnSettings) ToSettings() []Setting {
	var settings []Setting
	settings = append(settings, Setting{SettingsHeaderTableSize, cs.HeaderTableSize})
	if !cs.EnablePush {
		settings = append(settings, Setting{SettingsEnablePush, 0})
	}
	settings = append(settings, Setting{SettingsMaxConcurrentStreams, cs.MaxConcurrentStreams})
	settings = append(settings, Setting{SettingsInitialWindowSize, cs.InitialWindowSize})
	settings = append(settings, Setting{SettingsMaxFrameSize, cs.MaxFrameSize})
	if cs.MaxHeaderListSizeSet || cs.MaxHeaderListSize != 0 {
		settings = append(settings, Setting{SettingsMaxHeaderListSize, cs.MaxHeaderListSize})
	}
	if cs.EnableConnectProtocol {
		settings = append(settings, Setting{SettingsEnableConnectProtocol, 1})
	}
	return settings
}

// ApplySettings updates ConnSettings from a slice of received settings.
// Settings take effect in order. Once the peer enables Extended CONNECT,
// a subsequent zero is a protocol error (RFC 8441 §3).
func (cs *ConnSettings) ApplySettings(settings []Setting) error {
	for _, s := range settings {
		if err := cs.applySetting(s); err != nil {
			return err
		}
	}
	return nil
}

func (cs *ConnSettings) applySetting(s Setting) error {
	switch s.ID {
	case SettingsHeaderTableSize:
		cs.HeaderTableSize = s.Value
	case SettingsEnablePush:
		if s.Value > 1 {
			return ErrProtocolError
		}
		cs.EnablePush = s.Value != 0
	case SettingsMaxConcurrentStreams:
		cs.MaxConcurrentStreams = s.Value
	case SettingsInitialWindowSize:
		if s.Value > 0x7FFFFFFF {
			return ErrFlowControlError
		}
		cs.InitialWindowSize = s.Value
	case SettingsMaxFrameSize:
		if s.Value < 16384 || s.Value > 16777215 {
			return ErrProtocolError
		}
		cs.MaxFrameSize = s.Value
	case SettingsMaxHeaderListSize:
		cs.MaxHeaderListSize = s.Value
		cs.MaxHeaderListSizeSet = true
	case SettingsEnableConnectProtocol:
		if s.Value > 1 || cs.EnableConnectProtocol && s.Value == 0 {
			return ErrProtocolError
		}
		cs.EnableConnectProtocol = s.Value != 0
	}
	return nil
}
