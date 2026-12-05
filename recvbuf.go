// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2

// recvBuf is a sliding-window receive buffer for framing protocols.
// It provides zero-copy peek access to buffered data and compacts
// when the tail cannot fit the next write.
type recvBuf struct {
	buf  []byte
	rpos int
	wpos int
}

// newRecvBuf allocates a receive buffer with the given capacity.
func newRecvBuf(capacity int) recvBuf {
	return recvBuf{buf: make([]byte, capacity)}
}

// write appends data to the buffer. Returns the number of bytes
// written. Partial writes occur when the buffer is full after compaction.
func (b *recvBuf) write(data []byte) int {
	if len(b.buf)-b.wpos < len(data) && b.rpos > 0 {
		b.compact()
	}
	free := len(b.buf) - b.wpos
	if free <= 0 {
		return 0
	}
	n := copy(b.buf[b.wpos:], data)
	b.wpos += n
	return n
}

// peek returns the unread portion of the buffer. The returned slice
// is valid until the next write, consume, or compact call.
func (b *recvBuf) peek() []byte {
	return b.buf[b.rpos:b.wpos]
}

// consume advances the read position by n bytes. The caller must
// ensure n <= available().
func (b *recvBuf) consume(n int) {
	b.rpos += n
	if b.rpos >= b.wpos {
		b.rpos = 0
		b.wpos = 0
	} else if b.rpos > len(b.buf)/2 {
		b.compact()
	}
}

// compact moves unread data to the front of the buffer.
func (b *recvBuf) compact() {
	if b.rpos == 0 {
		return
	}
	n := copy(b.buf, b.buf[b.rpos:b.wpos])
	b.rpos = 0
	b.wpos = n
}

// available returns the number of buffered unread bytes.
func (b *recvBuf) available() int {
	return b.wpos - b.rpos
}

// free returns the number of bytes that can be written without
// compacting.
func (b *recvBuf) free() int {
	return len(b.buf) - b.wpos
}

// reset clears the buffer.
func (b *recvBuf) reset() {
	b.rpos = 0
	b.wpos = 0
}
