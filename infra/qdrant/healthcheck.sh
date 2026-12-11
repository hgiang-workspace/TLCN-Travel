#!/usr/bin/env bash
# Qdrant image includes Bash but neither curl nor wget. Check HTTP readiness,
# not merely whether the TCP listener accepts connections.
set -euo pipefail
exec 3<>/dev/tcp/127.0.0.1/6333
printf 'GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n' >&3
IFS= read -r -t 3 status <&3
case "$status" in
  'HTTP/1.1 200 '*|'HTTP/1.0 200 '*) exit 0 ;;
  *) exit 1 ;;
esac
