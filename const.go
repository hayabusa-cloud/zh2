// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

// HTTP/2 frame types per RFC 9113 §4.
const (
	FrameData         uint8 = 0x0
	FrameHeaders      uint8 = 0x1
	FramePriority     uint8 = 0x2
	FrameRSTStream    uint8 = 0x3
	FrameSettings     uint8 = 0x4
	FramePushPromise  uint8 = 0x5
	FramePing         uint8 = 0x6
	FrameGoAway       uint8 = 0x7
	FrameWindowUpdate uint8 = 0x8
	FrameContinuation uint8 = 0x9
)

// HTTP/2 flags per RFC 9113 §4.
const (
	FlagEndStream  uint8 = 0x1
	FlagACK        uint8 = 0x1
	FlagEndHeaders uint8 = 0x4
	FlagPadded     uint8 = 0x8
	FlagPriority   uint8 = 0x20
)

// HTTP/2 settings identifiers per RFC 9113 §6.5.2.
const (
	SettingsHeaderTableSize       uint16 = 0x1
	SettingsEnablePush            uint16 = 0x2
	SettingsMaxConcurrentStreams  uint16 = 0x3
	SettingsInitialWindowSize     uint16 = 0x4
	SettingsMaxFrameSize          uint16 = 0x5
	SettingsMaxHeaderListSize     uint16 = 0x6
	SettingsEnableConnectProtocol uint16 = 0x8
)

// HTTP/2 error codes per RFC 9113 §7.
const (
	ErrCodeNoError            uint32 = 0x0
	ErrCodeProtocolError      uint32 = 0x1
	ErrCodeInternalError      uint32 = 0x2
	ErrCodeFlowControlError   uint32 = 0x3
	ErrCodeSettingsTimeout    uint32 = 0x4
	ErrCodeStreamClosed       uint32 = 0x5
	ErrCodeFrameSizeError     uint32 = 0x6
	ErrCodeRefusedStream      uint32 = 0x7
	ErrCodeCancel             uint32 = 0x8
	ErrCodeCompressionError   uint32 = 0x9
	ErrCodeConnectError       uint32 = 0xA
	ErrCodeEnhanceYourCalm    uint32 = 0xB
	ErrCodeInadequateSecurity uint32 = 0xC
	ErrCodeHTTP11Required     uint32 = 0xD
)

// frameHeaderSize is the fixed 9-byte HTTP/2 frame header size.
const frameHeaderSize = 9

// HTTP/2 connection preface per RFC 9113 §3.4.
var ClientPreface = []byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")

// Default HTTP/2 settings values. The concurrency value is the local
// recommendation from RFC 9113 §6.5.2, not the initially unlimited peer limit.
const (
	DefaultHeaderTableSize      = 4096
	DefaultInitialWindowSize    = 65535
	DefaultMaxFrameSize         = 16384
	DefaultMaxConcurrentStreams = 100
)
