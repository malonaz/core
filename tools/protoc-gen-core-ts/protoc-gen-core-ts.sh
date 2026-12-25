#!/bin/sh
# What protoc runs: the bundled plugin, on the node pinned beside it.
dir=$(dirname "$0")
exec "$dir/node" "$dir/main.cjs" "$@"
