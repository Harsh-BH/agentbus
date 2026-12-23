#!/bin/sh
# Packs this checkout's agentbus for this machine as a release folder that
# install.sh can install from: the tarball and checksums.txt.
#
#   tools/pack-checkout.sh OUT VERSION
#
#   AGENTBUS_RELEASE_URL=file://OUT AGENTBUS_VERSION=VERSION sh install.sh
#
# make launch-check runs it, and CI with it. goreleaser packs the releases; it
# is not run here, since it would have to be downloaded, and it packs only
# with the tools bundles of every platform, which need more downloads and
# docker. The tarball's name, its files and the build's ldflags are read from
# .goreleaser.yaml, so this script holds no copy of them.
#
# The tools bundle goes in when tools/pack-tools.sh has built this platform's
# in build/tools. Without it the installed agentbus finds the wall's tools
# (srt, Node.js, and on Linux bwrap, socat and ripgrep) on PATH.
set -eu

fail() { printf 'pack-checkout: %s\n' "$*" >&2; exit 1; }

[ $# -eq 2 ] && [ -n "$1" ] && [ -n "$2" ] || { echo "usage: tools/pack-checkout.sh OUT VERSION" >&2; exit 2; }
version=$2
root=$(cd "$(dirname "$0")/.." && pwd -P)
conf="$root/.goreleaser.yaml"
umask 022
mkdir -p "$1"
out=$(cd "$1" && pwd -P)

os=$(go env GOHOSTOS)
arch=$(go env GOHOSTARCH)
commit=$(git -C "$root" rev-parse HEAD) || fail "run it inside a git checkout: the build names its commit"

# expand fills in the goreleaser fields of $1, and fails on one it does not
# know.
expand() {
	e=$(printf '%s\n' "$1" | sed "s|{{ .ProjectName }}|agentbus|g; s|{{ .Version }}|$version|g; s|{{ .FullCommit }}|$commit|g; s|{{ .Os }}|$os|g; s|{{ .Arch }}|$arch|g")
	case "$e" in
	"" | *"{{"*) fail "cannot read '$1' from .goreleaser.yaml" ;;
	esac
	printf '%s\n' "$e"
}

# section NAME prints the lines of .goreleaser.yaml's top-level key NAME.
section() { awk -v k="$1:" '/^[a-z]/ { on = ($1 == k) } on' "$conf"; }

ldflags=$(expand "$(section builds | sed -n 's/^ *- \(-s .*\)$/\1/p')")
name=$(expand "$(section archives | sed -n 's/^ *name_template: "\(.*\)"$/\1/p')")
# The archive's files: "- PATH" lines, and the one "- src:" entry, the tools
# bundle. Another src: entry is one this script cannot pack.
entries=$(section archives | awk '$1 == "files:" { on = 1; next } on && $1 == "-" { print ($2 == "src:") ? "src:" $3 : $2 }')
[ -n "$entries" ] || fail "found no archive files in .goreleaser.yaml"

stage=$(mktemp -d "${TMPDIR:-/tmp}/agentbus-checkout.XXXXXX")
trap 'rm -rf "$stage"' EXIT

for f in $entries; do
	case "$f" in
	src:*build/tools/*)
		tools="$root/build/tools/${os}_$arch/agentbus-tools"
		if [ -d "$tools" ]; then
			mkdir -p "$stage/libexec"
			cp -R "$tools" "$stage/libexec/agentbus-tools"
		else
			echo "pack-checkout: no tools bundle in build/tools; the wall's tools come from PATH"
		fi
		;;
	src:*) fail "cannot pack ${f#src:} of .goreleaser.yaml's archive" ;;
	*)
		mkdir -p "$stage/$(dirname "$f")"
		cp "$root/$f" "$stage/$f"
		;;
	esac
done

(cd "$root" && CGO_ENABLED=0 go build -trimpath -ldflags "$ldflags" -o "$stage/agentbus" ./cmd/agentbus)

(cd "$stage" && tar -czf "$out/$name.tar.gz" -- *)
cd "$out"
if command -v sha256sum >/dev/null 2>&1; then
	sha256sum "$name.tar.gz" >checksums.txt
else
	shasum -a 256 "$name.tar.gz" >checksums.txt
fi
echo "pack-checkout: packed $out/$name.tar.gz"
