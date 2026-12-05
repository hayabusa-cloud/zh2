// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex

import (
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
)

// A policy can finalize its connection before Check returns its reason.
func (b *Binding) canResume(c *connection) bool {
	c.checking = true
	err := b.check(c.endpoint, urex.ResumeFrontier)
	c.checking = false
	if c.revoked {
		c.closeCause.Cause = err
		if err == nil {
			c.closeCause.Cause = zh2.ErrClosed
		}
		return false
	}
	if err != nil {
		c.core.Revoke(err)
		_ = b.stream.Abort(c.endpoint)
		c.revoked = true
		return false
	}
	return true
}

func (b *Binding) step(now time.Time, stopping bool) urex.DriverState {
	state := urex.DriverState{Retired: stopping}
	for i := range b.rejectN {
		_ = b.stream.Abort(b.reject[i])
		b.reject[i] = urex.Endpoint{}
	}
	b.rejectN = 0
	for i := range b.conns {
		c := &b.conns[i]
		if !c.used {
			continue
		}
		if stopping || c.revoked {
			c.core.Abort(c.core.Err())
		} else if !c.started && b.canResume(c) {
			_ = c.core.Start()
			c.started = true
		}
		if !stopping && !c.revoked {
			b.canResume(c)
		}
		if c.receipt != (urex.Receipt{}) {
			result, ok := c.receipt.Observe()
			if ok && result.Done && result.Released {
				_ = c.output.Advance(result.Written, result.Err)
				_ = c.receipt.Return()
				c.receipt = urex.Receipt{}
				c.output = zh2.Output{}
			}
		}
		if c.started && !c.revoked && !stopping {
			if c.input.size > 0 && c.core.Err() == nil {
				// One span per turn preserves the frame budget across a buffer wrap.
				n, _ := c.core.Input(c.input.first(), b.opts.Quantum)
				c.input.consume(n)
				state.Ready = state.Ready || c.input.size > 0
			}
			if c.inputEnd && c.input.size == 0 {
				c.core.InputEnd()
				c.inputEnd = false
			}
			if c.core.Draining() && c.core.Deadline().IsZero() {
				_ = c.core.Drain(now.Add(b.opts.DrainTimeout))
			}
			c.core.Tick(now)
			if !c.core.Closed() && c.receipt == (urex.Receipt{}) {
				b.write(c)
			}
			if c.core.Drained() && !c.ending {
				if err := b.stream.End(c.endpoint, urex.Output); err == nil {
					c.ending = true
				}
			}
			if c.outputEnd {
				c.core.Abort(nil)
			}
		}
		if c.core.Closed() || c.revoked || stopping {
			c.core.Abort(c.core.Err())
			if c.record != (urex.Record{}) {
				_ = c.record.Return()
				c.record = urex.Record{}
			}
			if c.receipt == (urex.Receipt{}) {
				if out, err := c.core.NextOutput(); err == nil {
					if out.Discard() == zh2.ErrInvalidTransition {
						_ = out.Advance(0, zh2.ErrClosed)
					}
				}
			}
			if !c.revoked {
				_ = b.stream.Abort(c.endpoint)
				c.revoked = true
			}
			c.core.NotifyClosed()
			if c.core.Retired() && c.receipt == (urex.Receipt{}) {
				c.used = false
			}
		}
		if c.used {
			state.Retired = false
			if !c.core.Closed() && !c.revoked && !stopping {
				deadline := c.core.Deadline()
				if !deadline.IsZero() && (state.Deadline.IsZero() || deadline.Before(state.Deadline)) {
					state.Deadline = deadline
				}
			}
		}
	}
	return state
}

func (b *Binding) write(c *connection) {
	out, err := c.core.NextOutput()
	if err != nil {
		return
	}
	ready, err := out.Ready()
	if err != nil {
		if c.record != (urex.Record{}) {
			_ = c.record.Return()
			c.record = urex.Record{}
		}
		if out.Discard() == zh2.ErrInvalidTransition {
			_ = out.Advance(0, err)
		}
		return
	}
	if !ready {
		if c.record != (urex.Record{}) {
			_ = c.record.Return()
			c.record = urex.Record{}
		}
		_ = out.Discard()
		return
	}
	if c.record == (urex.Record{}) {
		c.n = min(len(out.Bytes()), 16384)
		draft, err := b.stream.Borrow(c.endpoint, c.n)
		if err != nil {
			if err != iox.ErrWouldBlock {
				c.core.Abort(err)
			}
			return
		}
		p := out.Bytes()[:c.n]
		n := copy(draft.Bytes(0), p)
		copy(draft.Bytes(1), p[n:])
		c.record, err = draft.Commit(c.n)
		if err != nil {
			_ = draft.Abort()
			c.core.Abort(err)
			return
		}
	}
	receipt, err := b.stream.TrySend(c.endpoint, c.record)
	if err != nil {
		if err != iox.ErrWouldBlock {
			_ = c.record.Return()
			c.record = urex.Record{}
			c.core.Abort(err)
		}
		return
	}
	_ = out.Accept()
	c.output, c.receipt, c.record = out, receipt, urex.Record{}
}
