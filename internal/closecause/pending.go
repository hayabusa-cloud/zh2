// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

// Package closecause connects a synchronous transport finalizer to the operation
// that triggered it. Both run on the same serialized owner.
package closecause

// Pending belongs to one resident incarnation. The operation sets Cause once on
// return, before the driver settles tickets or delivers the close callback.
type Pending struct{ Cause error }

func (*Pending) Error() string { return "zh2: awaiting transport close cause" }
