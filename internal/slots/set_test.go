// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package slots_test

import (
	"math/bits"
	"slices"
	"testing"

	"code.hybscloud.com/zh2/internal/slots"
)

// Check all cursors, including the position just past the last slot.
// The flat table gives the expected result independently of the index.
func TestFirstFrom(t *testing.T) {
	for _, capacity := range []int{1, 63, 64, 65, 128, 4095, 4096, 4097, 65535} {
		set := slots.Full(capacity)
		live := make([]bool, capacity)
		for i := range live {
			live[i] = true
		}
		check := func(n int) {
			t.Helper()
			want := slices.Index(live[:n], true)
			for base := 0; base < n; base += 64 {
				var wantWord uint64
				for i := base; i < min(base+64, n); i++ {
					if !live[i] {
						wantWord |= 1 << (i - base)
					}
				}
				if got := set.UnsetWord(base, n); got != wantWord {
					t.Fatalf("capacity %d prefix %d base %d unset %064b, want %064b", capacity, n, base, got, wantWord)
				}
			}
			// Walking every word must give exactly the live slots in order.
			next := 0
			for offset, word := range set.Words {
				for ; word != 0; word &= word - 1 {
					for next < n && !live[next] {
						next++
					}
					if i := offset + bits.TrailingZeros64(word); i != next || i >= n {
						t.Fatalf("capacity %d prefix %d visited %d, want %d", capacity, n, i, next)
					}
					next++
				}
			}
			if slices.Contains(live[next:n], true) {
				t.Fatalf("missing occupied slot at or after %d", next)
			}
			first := -1
			for base, word := range set.Words {
				first = base + bits.TrailingZeros64(word)
				break
			}
			if first != want {
				t.Fatalf("capacity %d prefix %d first word gave %d, want %d", capacity, n, first, want)
			}
			for i := n; i >= 0; i-- {
				if i < n {
					if set.Has(i) != live[i] {
						t.Fatalf("capacity %d prefix %d membership at %d", capacity, n, i)
					}
					if live[i] {
						want = i
					}
				}
				if got := set.FirstFrom(i); got != want {
					t.Fatalf("capacity %d prefix %d from %d got %d, want %d", capacity, n, i, got, want)
				}
			}
		}
		check(capacity)
		// Reuse with a shorter prefix and old bits outside it.
		for _, n := range []int{0, 1, 64, 65, 4096, 4097, capacity} {
			if n > capacity {
				continue
			}
			set.Reset()
			clear(live[:n])
			for i := range n {
				set.Extend(i)
				if i%97 == 0 || i%4096 == 4095 || i == n-1 {
					set.Add(i)
					live[i] = true
				}
			}
			check(n)
			for i := range n {
				if live[i] && i != n-1 {
					set.Remove(i)
					live[i] = false
				}
			}
			check(n)
			if n > 0 {
				set.Remove(n - 1)
				live[n-1] = false
				check(n)
			}
		}
	}
}
