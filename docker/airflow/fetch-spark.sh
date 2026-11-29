#!/bin/sh
# Download a Spark binary distribution and check its SHA-512.
#
# Usage: fetch-spark.sh <spark version> <output .tgz path>
#
# dlcdn.apache.org is a CDN but keeps only the newest release of each line,
# so older versions (4.1.0 once 4.1.1 exists) fall back to archive.apache.org,
# which keeps every release but is often slow.
set -eu

version="$1"
out="$2"
name="spark-${version}-bin-hadoop3.tgz"
path="spark/spark-${version}/${name}"

# --retry covers timeouts and 5xx responses, not a 404 from dlcdn.
fetch() {
    curl -fsSL --retry 5 --retry-delay 10 --connect-timeout 30 --max-time 1200 -o "$2" "$1"
}

if ! fetch "https://dlcdn.apache.org/${path}" "$out"; then
    echo "${name} is not on dlcdn.apache.org, downloading from archive.apache.org" >&2
    fetch "https://archive.apache.org/dist/${path}" "$out"
fi

fetch "https://downloads.apache.org/${path}.sha512" "$out.sha512" \
    || fetch "https://archive.apache.org/dist/${path}.sha512" "$out.sha512"

# Older releases use the gpg --print-md layout ("name: HEX HEX ..."), newer
# ones the sha512sum layout ("hex  name"); compare the bare digests.
expected=$(sed "s/${name}//" "$out.sha512" | tr -d ' :\n' | tr 'A-F' 'a-f')
actual=$(sha512sum "$out" | cut -d' ' -f1)
if [ "$expected" != "$actual" ]; then
    echo "SHA-512 mismatch for ${name}" >&2
    rm -f "$out"
    exit 1
fi
rm -f "$out.sha512"
echo "Downloaded and verified ${name}"
