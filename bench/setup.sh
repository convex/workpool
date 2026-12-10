#!/bin/bash
# Usage: ./setup.sh <workpool checkout>  (built with `npm run build`)
# Points the bench app at that checkout's build of the component.
set -eu
cd "$(dirname "$0")"
target=$(cd "$1" && pwd)
test -f "$target/dist/component/convex.config.js" || { echo "build $target first" >&2; exit 1; }
mkdir -p node_modules/@convex-dev
ln -sfn "$(cd .. && pwd)/node_modules/convex" node_modules/convex
ln -sfn "$target" node_modules/@convex-dev/workpool
echo "bench -> $target ($(git -C "$target" rev-parse --short HEAD))"
