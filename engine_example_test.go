// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zh2_test

import (
	"fmt"

	"code.hybscloud.com/zh2"
)

func ExampleConn_Request() {
	c, err := zh2.NewConn(zh2.ClientRole, zh2.Options{})
	if err != nil {
		panic(err)
	}
	if err = c.Start(); err != nil {
		panic(err)
	}
	s, ticket, err := c.Request([]zh2.Header{
		{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: "example.test"}, {Name: ":path", Value: "/"},
	}, true)
	if err != nil {
		panic(err)
	}
	result, _ := ticket.Observe()
	fmt.Println(s.ID(), result.Done, result.Released)
	// A binding now drives Input and NextOutput. This example cancels instead.
	c.Abort(zh2.ErrClosed)
	result, _ = ticket.Observe()
	fmt.Println(result.Done, result.Err == zh2.ErrClosed)
	if err = ticket.Return(); err != nil {
		panic(err)
	}
	fmt.Println(c.Retired())
	// Output:
	// 1 false true
	// true true
	// true
}
