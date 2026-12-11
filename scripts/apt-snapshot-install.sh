#!/bin/sh
# Install only signed Ubuntu packages from the requested dated archive snapshot.
set -eu
snapshot_id=${1:?Snapshot ID is required}
shift
test "$#" -gt 0
printf '%s\n' "$snapshot_id" | grep -Eq '^[0-9]{8}T[0-9]{6}Z$'
. /etc/os-release
: "${VERSION_CODENAME:?Ubuntu codename is required}"
snapshot_url="https://snapshot.ubuntu.com/ubuntu/$snapshot_id"
list_path=$(mktemp /tmp/magrathea-apt.XXXXXX)
trap 'rm -f "$list_path"' EXIT
trap 'exit 1' HUP INT TERM
for suite in "$VERSION_CODENAME" "$VERSION_CODENAME-updates" "$VERSION_CODENAME-backports" "$VERSION_CODENAME-security"; do
  printf 'deb [signed-by=/usr/share/keyrings/ubuntu-archive-keyring.gpg check-valid-until=no] %s %s main restricted universe multiverse\n' "$snapshot_url" "$suite" >> "$list_path"
done
apt-get -o APT::Update::Error-Mode=any -o Dir::Etc::sourcelist="$list_path" -o Dir::Etc::sourceparts=- update
apt-get -o Dir::Etc::sourcelist="$list_path" -o Dir::Etc::sourceparts=- install -y --no-install-recommends "$@"
rm -rf /var/lib/apt/lists/*
