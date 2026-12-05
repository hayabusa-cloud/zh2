#!/bin/bash
# ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
# Use of this source code is governed by a MIT-style license in LICENSE.
set -euo pipefail

kind=$1
version=$2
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
	"code.hybscloud.com/urex"
	h2 "code.hybscloud.com/zh2/urex"
)
func main() {
	binding, err := h2.New(h2.Options{Residents: 2})
	if err != nil { panic(err) }
	if _, err := binding.Configure(urex.DefaultRuntimeOptions()); err != nil { panic(err) }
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
go run -mod=readonly .
go mod download -json "code.hybscloud.com/zh2@$version"
