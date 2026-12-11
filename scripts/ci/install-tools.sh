#!/usr/bin/env bash
# Install pinned CI tools on a Linux x86_64 runner, verifying each download.
# Every version and SHA-256 below is pinned (ci-cd-rules.md section 5.2); bump them together.
#
# Usage: install-tools.sh TOOL [TOOL ...]
#   TOOL: actionlint | gitleaks | trivy | promtool | amtool | bats
# Binaries go to $CI_TOOLS_DIR (default: $RUNNER_TEMP/ci-tools or /tmp/ci-tools),
# which is appended to $GITHUB_PATH when running in GitHub Actions.
set -euo pipefail

ACTIONLINT_VERSION="1.7.12"
ACTIONLINT_SHA256="8aca8db96f1b94770f1b0d72b6dddcb1ebb8123cb3712530b08cc387b349a3d8"
GITLEAKS_VERSION="8.30.1"
GITLEAKS_SHA256="551f6fc83ea457d62a0d98237cbad105af8d557003051f41f3e7ca7b3f2470eb"
TRIVY_VERSION="0.77.0"
TRIVY_SHA256="c9504e6ff8184b91e8e7266c84ad8538f76347f1e5488e07cb083855883cd9a6"
PROMETHEUS_VERSION="3.17.0"
PROMETHEUS_SHA256="9a73a05033c76ccec9dba2285eabdd897d347186908fa79417356f915fdb9427"
ALERTMANAGER_VERSION="0.35.1"
ALERTMANAGER_SHA256="626bb9ae4486e14044705a6d6a0394f2ad8e3bf40df918f18f15b3d3775aa069"
BATS_VERSION="1.14.0"
BATS_COMMIT="eb7f42f8d608ac693d7a4b67474f6714ea68cfc5"

tools_dir="${CI_TOOLS_DIR:-${RUNNER_TEMP:-/tmp}/ci-tools}"
work_dir="$(mktemp -d)"
trap 'rm -rf "$work_dir"' EXIT
mkdir -p "$tools_dir/bin"

fetch() { # url sha256 dest
  curl -fsSL --retry 3 -o "$3" "$1"
  echo "$2  $3" | sha256sum --check --quiet -
}

install_tarball_bin() { # url sha256 member-path binary-name
  local archive="$work_dir/$4.tar.gz"
  fetch "$1" "$2" "$archive"
  tar -xzf "$archive" -C "$work_dir" "$3"
  install -m 0755 "$work_dir/$3" "$tools_dir/bin/$4"
}

for tool in "$@"; do
  case "$tool" in
    actionlint)
      install_tarball_bin \
        "https://github.com/rhysd/actionlint/releases/download/v${ACTIONLINT_VERSION}/actionlint_${ACTIONLINT_VERSION}_linux_amd64.tar.gz" \
        "$ACTIONLINT_SHA256" actionlint actionlint ;;
    gitleaks)
      install_tarball_bin \
        "https://github.com/gitleaks/gitleaks/releases/download/v${GITLEAKS_VERSION}/gitleaks_${GITLEAKS_VERSION}_linux_x64.tar.gz" \
        "$GITLEAKS_SHA256" gitleaks gitleaks ;;
    trivy)
      install_tarball_bin \
        "https://github.com/aquasecurity/trivy/releases/download/v${TRIVY_VERSION}/trivy_${TRIVY_VERSION}_Linux-64bit.tar.gz" \
        "$TRIVY_SHA256" trivy trivy ;;
    promtool)
      install_tarball_bin \
        "https://github.com/prometheus/prometheus/releases/download/v${PROMETHEUS_VERSION}/prometheus-${PROMETHEUS_VERSION}.linux-amd64.tar.gz" \
        "$PROMETHEUS_SHA256" "prometheus-${PROMETHEUS_VERSION}.linux-amd64/promtool" promtool ;;
    amtool)
      install_tarball_bin \
        "https://github.com/prometheus/alertmanager/releases/download/v${ALERTMANAGER_VERSION}/alertmanager-${ALERTMANAGER_VERSION}.linux-amd64.tar.gz" \
        "$ALERTMANAGER_SHA256" "alertmanager-${ALERTMANAGER_VERSION}.linux-amd64/amtool" amtool ;;
    bats)
      git clone --quiet --depth 1 --branch "v${BATS_VERSION}" https://github.com/bats-core/bats-core.git "$work_dir/bats"
      actual="$(git -C "$work_dir/bats" rev-parse HEAD)"
      if [[ "$actual" != "$BATS_COMMIT" ]]; then
        echo "bats-core v${BATS_VERSION} resolved to $actual, expected $BATS_COMMIT" >&2
        exit 1
      fi
      "$work_dir/bats/install.sh" "$tools_dir" >/dev/null ;;
    *)
      echo "install-tools: unknown tool '$tool'" >&2
      exit 2 ;;
  esac
  echo "installed $tool"
done

if [[ -n "${GITHUB_PATH:-}" ]]; then
  echo "$tools_dir/bin" >>"$GITHUB_PATH"
fi
