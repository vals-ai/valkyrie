#!/bin/bash
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive

here="$(pwd)"
install_dir="/opt/opencode"
opencode_version="${OPENCODE_VERSION:-v1.19.4}"
jq_version="jq-1.8.2"

missing=()
for tool in curl tar; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    missing+=("$tool")
  fi
done
if [ "${#missing[@]}" -gt 0 ]; then
  apt-get update && apt-get install -y --no-install-recommends "${missing[@]}" \
    || yum install -y "${missing[@]}" \
    || apk add --no-cache "${missing[@]}"
fi

case "$(uname -m)" in
  x86_64) arch=x64 jq_arch=amd64 ;;
  aarch64 | arm64) arch=arm64 jq_arch=arm64 ;;
  *) echo "unsupported architecture: $(uname -m)" >&2; exit 1 ;;
esac

musl=""
case "$(ldd --version 2>&1 || true)" in
  *[Mm][Uu][Ss][Ll]*) musl="-musl" ;;
esac
if [ -f /etc/alpine-release ]; then
  musl="-musl"
fi

baseline=""
if [ "$arch" = x64 ] && ! grep -qwi avx2 /proc/cpuinfo 2>/dev/null; then
  baseline="-baseline"
fi

mkdir -p "$install_dir" /logs /usr/local/bin
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

curl -fsSL "https://github.com/jqlang/jq/releases/download/${jq_version}/jq-linux-${jq_arch}" -o "$work/jq"
install -m 0755 "$work/jq" "$install_dir/jq"

asset="opencode-linux-${arch}${baseline}${musl}.tar.gz"
curl -fsSL "https://github.com/anomalyco/opencode/releases/download/${opencode_version}/${asset}" -o "$work/$asset"
tar -xzf "$work/$asset" -C "$install_dir"
chmod a+rx "$install_dir/opencode"

OPENCODE_DISABLE_AUTOUPDATE=1 "$install_dir/opencode" --version

printf '#!/bin/bash\nexec bash %q "$@"\n' "$here/run.sh" > /usr/local/bin/opencode-run
chmod +x /usr/local/bin/opencode-run
