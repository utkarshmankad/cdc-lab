#!/usr/bin/env bash
# Springdoc outputs JSON, a YAML 1.2 subset. Keep the committed contract in that subset.
set -euo pipefail
cd "$(dirname "$0")/../.."
actual=modules/control-plane-api/target/generated-openapi.json
test -s "$actual"
temp_dir="$(mktemp -d "$PWD/modules/control-plane-api/target/oasdiff.XXXXXXXX")"
trap 'rm -rf "$temp_dir"' EXIT
case "$(uname -sm)" in
  "Linux x86_64") arch=amd64; digest=bbea2c3c731e5f68fca65d459a239cc8cd55b2e9a0b67322c001c0c2d1ffb4c5 ;;
  "Linux aarch64"|"Darwin arm64") arch=arm64; digest=486ec62e9bbd2c8e4f4223c873f5bac8348440bfb25e8c0b3cb8046e25745817 ;;
  *) echo "Unsupported oasdiff platform" >&2; exit 1 ;;
esac
curl -fsSL --retry 3 "https://github.com/oasdiff/oasdiff/releases/download/v1.43.0/oasdiff_1.43.0_linux_${arch}.tar.gz" -o "$temp_dir/archive"
echo "$digest  $temp_dir/archive" | shasum -a 256 -c -
tar -xzf "$temp_dir/archive" -C "$temp_dir" oasdiff
if [[ "$(uname)" == Darwin ]]; then
  docker run --rm -v "$temp_dir:/tools:ro" -v "$PWD:/repo:ro" -w /repo --entrypoint /tools/oasdiff \
    eclipse-temurin:21-jre-alpine@sha256:5d7689f47d670aca766b9503a70bccc2d73b4eb9221ae8f714ae958313c4ce70 \
    diff --fail-on-diff contracts/openapi.yaml "$actual"
else
  "$temp_dir/oasdiff" diff --fail-on-diff contracts/openapi.yaml "$actual"
fi
python3 -I - "$actual" <<'PY'
import json
from pathlib import Path
import re
import sys
expected = set(re.findall(r"^\| `\d{3}` \| `([A-Z_]+)`", Path("api.md").read_text(), re.M))
for path in ("contracts/openapi.yaml", sys.argv[1]):
    schema = json.loads(Path(path).read_text())["components"]["schemas"]["ErrorResponse"]
    codes = set(schema["properties"]["errorCode"]["enum"])
    if not expected or codes != expected:
        raise SystemExit(f"{path} error catalogue mismatch: {sorted(codes ^ expected)}")
print(f"OpenAPI matches, including all {len(expected)} error codes.")
PY
