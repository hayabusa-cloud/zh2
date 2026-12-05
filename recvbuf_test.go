// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

import "testing"

func TestRecvBufWritePeek(t *testing.T) {
	b := newRecvBuf(64)
	n := b.write([]byte("hello"))
	if n != 5 {
		t.Fatalf("wrote=%d", n)
	}
	data := b.peek()
	if string(data) != "hello" {
		t.Fatalf("peek=%q", data)
	}
}

func TestRecvBufConsume(t *testing.T) {
	b := newRecvBuf(64)
	b.write([]byte("hello world"))
	b.consume(6)
	if string(b.peek()) != "world" {
		t.Fatalf("peek=%q", b.peek())
	}
}

func TestRecvBufConsumeAll(t *testing.T) {
	b := newRecvBuf(64)
	b.write([]byte("abc"))
	b.consume(3)
	if b.available() != 0 {
		t.Fatalf("available=%d", b.available())
	}
	if b.free() != 64 {
		t.Fatalf("free=%d", b.free())
	}
}

func TestRecvBufAutoCompact(t *testing.T) {
	b := newRecvBuf(16)
	b.write([]byte("0123456789ABCDEF")) // fill entire buffer
	b.consume(10)                       // consume >50%, triggers compact
	if b.available() != 6 {
		t.Fatalf("available=%d", b.available())
	}
	// After compact, free space should be large
	if b.free() < 10 {
		t.Fatalf("free=%d", b.free())
	}
}

func TestRecvBufWriteCompactsWhenTailInsufficient(t *testing.T) {
	b := newRecvBuf(8)
	b.write([]byte("abcdef"))
	b.consume(4)

	n := b.write([]byte("1234"))
	if n != 4 {
		t.Fatalf("wrote=%d, want 4", n)
	}
	if got := string(b.peek()); got != "ef1234" {
		t.Fatalf("peek=%q, want %q", got, "ef1234")
	}
}

func TestRecvBufPartialWrite(t *testing.T) {
	b := newRecvBuf(8)
	n := b.write([]byte("0123456789"))
	if n != 8 {
		t.Fatalf("wrote=%d, want 8", n)
	}
	if b.available() != 8 {
		t.Fatalf("available=%d", b.available())
	}
}

func TestRecvBufWriteWhenFull(t *testing.T) {
	b := newRecvBuf(4)
	b.write([]byte("abcd"))
	n := b.write([]byte("x"))
	if n != 0 {
		t.Fatalf("wrote=%d on full buffer", n)
	}
}

func TestRecvBufReset(t *testing.T) {
	b := newRecvBuf(32)
	b.write([]byte("test"))
	b.reset()
	if b.available() != 0 {
		t.Fatalf("available=%d", b.available())
	}
	if b.free() != 32 {
		t.Fatalf("free=%d", b.free())
	}
}

func TestRecvBufCompactNoop(t *testing.T) {
	b := newRecvBuf(16)
	b.write([]byte("hello"))
	b.compact() // rpos=0, should be noop
	if string(b.peek()) != "hello" {
		t.Fatalf("peek=%q", b.peek())
	}
}

func TestRecvBufFreeAvailable(t *testing.T) {
	b := newRecvBuf(100)
	b.write([]byte("12345678901234567890")) // 20 bytes
	if b.available() != 20 {
		t.Fatalf("available=%d", b.available())
	}
	if b.free() != 80 {
		t.Fatalf("free=%d", b.free())
	}
}
