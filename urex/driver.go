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

// A native policy operation can finalize this resident before returning its cause.
func (c *connection) finishPolicyCall(err error) {
	c.inPolicyCall = false
	if c.revoked {
		if err == nil {
			err = zh2.ErrClosed
		}
		c.closeCause.Cause = err
	}
}

func (b *Binding) canResume(c *connection) bool {
	c.inPolicyCall = true
	err := b.check(c.endpoint, urex.ResumeFrontier)
	c.finishPolicyCall(err)
	if err != nil {
		c.resumeDenied = true
		if !c.revoked {
			c.core.Revoke(err)
			_ = b.stream.Abort(c.endpoint)
			c.revoked = true
		}
	}
	return !c.revoked
}

func (b *Binding) step(now time.Time, stopping bool) urex.DriverState {
	state := urex.DriverState{Retired: stopping}
	for i := range b.rejectN {
		_ = b.stream.Abort(b.reject[i])
		b.reject[i] = urex.Endpoint{}
	}
	b.rejectN = 0
	for i := 0; i < len(b.conns); i++ {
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
		if c.receipt != (urex.Receipt{}) {
			if !stopping && !c.revoked {
				b.canResume(c)
			}
			c.settleReceipt()
		}
		// A pending receipt keeps the check above. Settling it can run
		// OnComplete, which may change policy before the next parser quantum.
		if c.started && !c.revoked && !stopping && !c.core.Closed() && (c.receipt != (urex.Receipt{}) || b.canResume(c)) {
			if c.input.size > 0 && c.core.Err() == nil {
				// One span per turn preserves the frame budget across a buffer wrap.
				c.feedInput(b.opts.Quantum)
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
			if !c.core.Closed() && !c.drainEndRequested && !c.outputEnd && c.receipt == (urex.Receipt{}) {
				b.write(c)
			}
			if c.input.size == 0 || c.core.Err() != nil {
				drained := c.core.Drained()
				if drained && !c.drainEndRequested && !c.outputEnd {
					if err := b.stream.End(c.endpoint, urex.Output); err == nil {
						c.drainEndRequested = true
					}
				}
				// A peer drain can finish after transport output has already ended.
				if c.outputEnd && (drained || c.drainEndRequested || c.core.Err() != nil) {
					c.core.Abort(nil)
				}
			}
		}
		if c.core.Closed() || c.revoked || stopping {
			cause := c.core.Err()
			c.core.Abort(cause)
			c.releaseOutput(cause)
			if !c.revoked {
				_ = b.stream.Abort(c.endpoint)
				c.revoked = true
			}
			c.core.NotifyClosed()
			if c.core.Retired() && c.receipt == (urex.Receipt{}) {
				c.used = false
				end := len(b.conns)
				for end > 0 && !b.conns[end-1].used {
					end--
				}
				b.conns = b.conns[:end]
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

func (c *connection) settleReceipt() {
	result, ok := c.receipt.Observe()
	if ok && result.Done && result.Released {
		if c.resumeDenied && result.Err == urex.ErrClosed {
			// Host release fixes the final byte count after a policy stop.
			result.Err = c.core.Err()
		}
		_ = c.output.Advance(result.Written, result.Err)
		_ = c.receipt.Return()
		c.receipt = urex.Receipt{}
		c.output = zh2.Output{}
	}
}

// Once output admission has ended, NextOutput can only return a prior borrow.
func (c *connection) releaseOutput(cause error) {
	if c.record != (urex.Record{}) {
		_ = c.record.Return()
		c.record = urex.Record{}
	}
	if c.receipt == (urex.Receipt{}) {
		if out, err := c.core.NextOutput(); err == nil {
			if out.Discard() == zh2.ErrInvalidTransition {
				_ = out.Advance(0, cause)
			}
		}
	}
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
	c.inPolicyCall = true
	err = b.submitRecord(c, out)
	c.finishPolicyCall(err)
	if err == urex.ErrClosed && !c.revoked {
		// End can close admission before ByteStream delivers its output-end hook.
		c.core.OutputEnd()
		c.releaseOutput(nil)
	} else if err != nil && err != iox.ErrWouldBlock {
		c.core.Abort(err)
	}
}

func (b *Binding) submitRecord(c *connection, out zh2.Output) error {
	if c.record == (urex.Record{}) {
		p := out.Bytes()
		size := min(len(p), maxRecordBytes)
		draft, err := b.stream.Borrow(c.endpoint, size)
		if err == iox.ErrWouldBlock && size > outputBlockBytes {
			size = outputBlockBytes
			draft, err = b.stream.Borrow(c.endpoint, size)
		}
		if err != nil {
			return err
		}
		p = p[:size]
		n := copy(draft.Bytes(0), p)
		copy(draft.Bytes(1), p[n:])
		c.record, err = draft.Commit(size)
		if err != nil {
			_ = draft.Abort()
			return err
		}
	}
	receipt, err := b.stream.TrySend(c.endpoint, c.record)
	if err != nil {
		if err != iox.ErrWouldBlock {
			_ = c.record.Return()
			c.record = urex.Record{}
		}
		return err
	}
	_ = out.Accept()
	c.output, c.receipt, c.record = out, receipt, urex.Record{}
	return nil
}
