#!/usr/bin/env sh
set -eu

root_dir=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
data_dir=${TFF_DATA_DIR:-"$root_dir/.tff"}
binary=${TFF_BINARY:-"$root_dir/tff"}

mkdir -p "$data_dir"
exec env TFF_DATA_DIR="$data_dir" "$binary" daemon "$@"
