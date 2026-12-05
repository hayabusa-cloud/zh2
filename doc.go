// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

// Package zh2 implements HTTP/2 framing, HPACK and a bounded client/server core.
//
// [NewConn] provisions execution storage before [Conn.Start]. Callers serialize
// all operations. [Conn.Input] returns an exact consumed prefix; [Conn.NextOutput]
// exposes one immutable output with explicit admission and progress feedback.
// The core performs no I/O, waiting or background work.
//
// [Conn.Request] and [StreamRef] commands copy their inputs on admission.
// Rejection accepts nothing; acceptance returns a [Ticket] for local completion.
// [Result] distinguishes source release from completion and reports partial
// local progress. Returning a completed ticket reclaims command capacity.
//
// Headers and [DataChunk] are callback-scoped borrows. [DataChunk.Retain] copies
// DATA into separate provisioned storage. A [DataLoan] survives parent closure
// and must be returned once. Stream handles and loans check their incarnation.
//
// The native code.hybscloud.com/zh2/urex subpackage supplies a Linux ByteStream
// binding and owner Driver. TLS/ALPN establishment and higher protocol framing
// remain outside this package. Both roles support CONNECT; server push and
// HTTP/1 Upgrade are excluded.
//
// The standalone wire helpers remain available. [ParseFrame] borrows its input;
// [EncodeFrame] copies payload into caller-provided destination storage.
// [HpackEncoder], [HpackDecoder], [StreamMap] and [FieldBlockAssembler] are
// convenience APIs and can allocate independently of the provisioned core.
package zh2
