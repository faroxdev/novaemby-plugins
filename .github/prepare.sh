#!/usr/bin/env bash
# Build and test all pending versions before creating any GitHub releases.
set -euo pipefail
tool="${RUNNER_TEMP:?}/mkrepo"
go build -o "$tool" github.com/Mzxya/novaemby-plugins/tools/mkrepo
: > "$RUNNER_TEMP/pending"

for manifest in plugins/*/manifest.json; do
  dir=${manifest%/*}
  read -r id version < <("$tool" info -plugin "$dir")
  if "$tool" has -index index.json -id "$id" -version "$version"; then
    echo "$id $version 已发布"
    continue
  else
    [[ $? == 1 ]] # Other exit codes indicate an invalid or unreadable index.
  fi
  notes="$dir/CHANGELOG/$version.md"
  if [[ ! -s "$notes" ]]; then
    echo "缺少更新说明 $notes" >&2
    exit 1
  fi
  "$tool" build -plugin "$dir" -out "$RUNNER_TEMP/bundles"
  zip="$RUNNER_TEMP/bundles/$id-$version.zip"
  unzip -t "$zip"
  if [[ -f "$dir/test-bundle.sh" ]]; then
    smoke="$RUNNER_TEMP/smoke/$id"
    mkdir -p "$smoke"
    unzip -q "$zip" -d "$smoke"
    bash "$dir/test-bundle.sh" "$smoke"
  fi
  echo "$id $version" >> "$RUNNER_TEMP/pending"
done
