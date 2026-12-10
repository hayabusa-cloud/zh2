#!/bin/bash
# ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
# Use of this source code is governed by a MIT-style license in LICENSE.
set -euo pipefail

kind=$1
version=$2
binary=${3:-}
if [[ -n "$binary" && "$binary" != /* ]]; then binary="$PWD/$binary"; fi
[[ $version =~ ^v[0-9]+\.[0-9]+\.[0-9]+([-+][0-9A-Za-z.+-]+)?$ ]]
work=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/zh2-consumer.XXXXXXXX")
export GOWORK=off GOMODCACHE="$work/cache" GOTOOLCHAIN=local
mkdir "$work/consumer"
cd "$work/consumer"
go version
go mod init example.org/zh2consumer
case $kind in
  core)
    target=code.hybscloud.com/zh2
    cat > main.go <<'GO'
package main
import (
	"bytes"
	"code.hybscloud.com/zh2"
)
func main() {
	c, err := zh2.NewConn(zh2.ClientRole, zh2.Options{})
	if err != nil { panic(err) }
	if err := c.Start(); err != nil { panic(err) }
	out, err := c.NextOutput()
	if err != nil { panic(err) }
	if !bytes.Equal(out.Bytes(), zh2.ClientPreface) { panic("client preface") }
}
GO
    ;;
  native)
    target=code.hybscloud.com/zh2/urex
    cat > main.go <<'GO'
package main

import (
	"context"

	"code.hybscloud.com/urex"
	h2 "code.hybscloud.com/zh2/urex"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	binding, err := h2.New(h2.Options{Residents: 1})
	check(err)
	options, err := binding.Configure(urex.DefaultRuntimeOptions())
	check(err)
	owner, err := urex.NewRuntime(binding.Middleware()(urex.NoopHandler{}), options)
	check(err)
	defer func() { check(owner.Shutdown()) }()

	if binding.BoundRuntime() != owner {
		panic("HTTP/2 binding did not attach to the runtime")
	}
	check(owner.Start(context.Background()))
	check(owner.Poll()) // Service the newly mounted driver.
	binding.Wake()
	check(owner.Poll())
}
GO
    ;;
  *) exit 2 ;;
esac
go get "$target@$version"
go mod tidy
test "$(go list -m -f '{{.Version}}' code.hybscloud.com/zh2)" = "$version"
test -z "$(go list -m -f '{{if .Replace}}{{.Path}}{{end}}' all)"
go mod verify
if [[ -n "$binary" ]]; then
  go build -mod=readonly -buildvcs=false -o "$binary" .
else
  go run -mod=readonly .
fi
go mod download -json "code.hybscloud.com/zh2@$version"
