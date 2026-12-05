// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"testing"

	"code.hybscloud.com/zh2"
)

func TestFlowWindowConsume(t *testing.T) {
	w := zh2.NewFlowWindow(65535)
	if err := w.Consume(1000); err != nil {
		t.Fatal(err)
	}
	if w.Available() != 64535 {
		t.Fatalf("available=%d", w.Available())
	}
}

func TestFlowWindowConsumeExhaust(t *testing.T) {
	w := zh2.NewFlowWindow(100)
	if err := w.Consume(101); err == nil {
		t.Fatal("expected exhaust error")
	}
	// Window should not have changed
	if w.Available() != 100 {
		t.Fatalf("available=%d", w.Available())
	}
}

func TestFlowWindowConsumeExact(t *testing.T) {
	w := zh2.NewFlowWindow(100)
	if err := w.Consume(100); err != nil {
		t.Fatal(err)
	}
	if w.Available() != 0 {
		t.Fatalf("available=%d", w.Available())
	}
}

func TestFlowWindowConsumeRejectsNegative(t *testing.T) {
	w := zh2.NewFlowWindow(100)
	if err := w.Consume(-1); err != zh2.ErrFlowControlError {
		t.Fatalf("err=%v, want ErrFlowControlError", err)
	}
	if w.Available() != 100 {
		t.Fatalf("available=%d", w.Available())
	}
}

func TestFlowWindowUpdate(t *testing.T) {
	w := zh2.NewFlowWindow(65535)
	if err := w.Consume(65535); err != nil {
		t.Fatal(err)
	}
	if err := w.Update(65535); err != nil {
		t.Fatal(err)
	}
	if w.Available() != 65535 {
		t.Fatalf("available=%d", w.Available())
	}
}

func TestFlowWindowUpdateRejectsZero(t *testing.T) {
	w := zh2.NewFlowWindow(100)
	if err := w.Update(0); err != zh2.ErrFlowControlError {
		t.Fatalf("err=%v, want ErrFlowControlError", err)
	}
	if w.Available() != 100 {
		t.Fatalf("available=%d", w.Available())
	}
}

func TestFlowWindowUpdateRejectsNegative(t *testing.T) {
	w := zh2.NewFlowWindow(100)
	if err := w.Update(-1); err != zh2.ErrFlowControlError {
		t.Fatalf("err=%v, want ErrFlowControlError", err)
	}
	if w.Available() != 100 {
		t.Fatalf("available=%d", w.Available())
	}
}

func TestFlowWindowUpdateNegativeWindow(t *testing.T) {
	w := zh2.NewFlowWindow(-10)
	if err := w.Update(5); err != nil {
		t.Fatal(err)
	}
	if w.Available() != -5 {
		t.Fatalf("available=%d", w.Available())
	}
}

func TestFlowWindowEmptyDebitAfterSettingsReduction(t *testing.T) {
	w := zh2.NewFlowWindow(-10)
	if err := w.Consume(0); err != nil || w.Available() != -10 {
		t.Fatalf("empty debit: window=%d err=%v", w.Available(), err)
	}
	if err := w.Consume(1); err != zh2.ErrFlowControlExhaust || w.Available() != -10 {
		t.Fatalf("positive debit: window=%d err=%v", w.Available(), err)
	}
}

func TestFlowWindowUpdateOverflow(t *testing.T) {
	w := zh2.NewFlowWindow(0x7FFFFFFF)
	if err := w.Update(1); err == nil {
		t.Fatal("expected overflow error")
	}
	// Window should not have changed
	if w.Available() != 0x7FFFFFFF {
		t.Fatalf("available=%d", w.Available())
	}
}

func TestFlowWindowUpdateNearMax(t *testing.T) {
	w := zh2.NewFlowWindow(0x7FFFFFFE)
	if err := w.Update(1); err != nil {
		t.Fatal(err)
	}
	if w.Available() != 0x7FFFFFFF {
		t.Fatalf("available=%d", w.Available())
	}
}

func TestFlowWindowZero(t *testing.T) {
	w := zh2.NewFlowWindow(0)
	if err := w.Consume(1); err == nil {
		t.Fatal("expected exhaust on zero window")
	}
	if err := w.Update(1); err != nil {
		t.Fatal(err)
	}
	if w.Available() != 1 {
		t.Fatalf("available=%d", w.Available())
	}
}
