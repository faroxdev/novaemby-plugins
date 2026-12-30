#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
export GOWORK=off GOFLAGS=-buildvcs=false
tool=github.com/Mzxya/novaemby-plugins/tools/mkrepo
go run "$tool" check -plugin plugins/novamesh
go run "$tool" build -plugin plugins/novamesh -out dist
