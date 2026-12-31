#!/usr/bin/env bash
set -euo pipefail
bundle=${1:?}
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj '/CN=localhost' \
  -addext 'subjectAltName=IP:127.0.0.1' -out "$bundle/test.crt" -keyout "$bundle/test.key" 2>/dev/null
node "$(dirname "$0")/test-bundle.mjs" "$bundle/bin/novamesh-linux-amd64" "$bundle/test.crt" "$bundle/test.key"
