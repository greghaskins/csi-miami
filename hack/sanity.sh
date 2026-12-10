#!/usr/bin/env bash
# Runs the csi-sanity suite against the identity, controller and node services
# served together on one socket, and the delete-path guards that need a second
# file system.
# The suite provisions plaintext ext4 on NBD, backed by a temporary kernel NFSv3
# server. Its blockd systemd units must see the driver's transport mounts in the
# host mount namespace. The mount-guard tests run separately under unshare.

# csi-sanity is the binary pinned in mise.toml; run as
# `sudo -E env "PATH=$PATH" make sanity` so that root sees the pinned Go and
# csi-sanity. Root builds the test binary too, so Go's build and module caches
# get root-owned files; to keep them out of your own caches, point GOCACHE and
# GOMODCACHE at scratch directories for the run.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

# The Makefile sets these; running this script directly must not differ.
export GOTOOLCHAIN=local
export CGO_ENABLED=0

if [ "$(id -u)" -ne 0 ]; then
  echo "sanity: must run as root (it mounts a transport); try: sudo -E env \"PATH=\$PATH\" make sanity" >&2
  exit 1
fi
for tool in unshare csi-sanity docker modprobe mkfs.ext4 resize2fs e2fsck; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "sanity: $tool not found on PATH" >&2
    exit 1
  fi
done

dir="$(mktemp -d /tmp/miami-sanity.XXXXXXXX)"
export NFS_SERVER_NAME="miami-sanity-nfs-${dir##*.}"
nfs_started=0
cleanup() {
  if [[ "$nfs_started" == 1 ]]; then
    hack/nfs-server/stop.sh || true
  fi
  rm -rf "$dir"
}
trap cleanup EXIT

export MIAMI_E2E_MIAMI="$dir/miami"
go build -o "$MIAMI_E2E_MIAMI" ./cmd/miami
go test -c -tags sanity -o "$dir/csi.test" ./internal/csi

# A renamed test or a changed build tag would make the run below print "no
# tests to run" and exit 0, so the test must be listed first.
listed="$("$dir/csi.test" -test.list '^TestSanity')"
for pattern in '^TestSanity$' '^TestSanityCreate' '^TestSanityDelete'; do
  if ! grep -q "$pattern" <<<"$listed"; then
    echo "sanity: no test matches $pattern in the sanity build" >&2
    exit 1
  fi
done
unshare --mount --propagation private \
  "$dir/csi.test" -test.run '^TestSanity(Create|Delete)' -test.v -test.count=1

modprobe nbd
nfs_started=1
export MIAMI_E2E_NFS_EXPORT="${NFS_EXPORT:-/export}"
MIAMI_E2E_NFS_SERVER="$(hack/nfs-server/run.sh)"
export MIAMI_E2E_NFS_SERVER
TMPDIR=/tmp "$dir/csi.test" -test.run '^TestSanity$' -test.v -test.count=1
