#!/usr/bin/env bash
# Download a pinned Apache release; every source must match the official digest.
set -euo pipefail
name="$1" destination="$2" expected="$3" relative="$4"
for base in https://repo.huaweicloud.com/apache https://archive.apache.org/dist; do
    if curl -fsSL --connect-timeout 20 --max-time 900 --retry 2 \
        -o "${destination}.partial" "${base}/${relative}/${name}" && \
       printf '%s  %s\n' "$expected" "${destination}.partial" | sha512sum -c -; then
        mv "${destination}.partial" "$destination"
        exit 0
    fi
    rm -f "${destination}.partial"
done
echo "Could not obtain a verified ${name}" >&2
exit 1
