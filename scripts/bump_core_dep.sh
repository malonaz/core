#!/usr/bin/env bash
# Pins core to a revision on GitHub: master by default, or the branch, tag or commit given.
# Usage: plz bump [revision]

set -euo pipefail

REVISION="${1:-master}"
MODULE="github.com/malonaz/core"

echo "Resolving $MODULE@$REVISION on GitHub..."
# GOPROXY=direct asks GitHub itself: the proxy caches a branch's head for a while.
read -r VERSION COMMIT < <(GOPROXY=direct GOFLAGS=-mod=mod go list -m -f '{{.Version}} {{.Origin.Hash}}' "$MODULE@$REVISION")
if [[ -z "$COMMIT" ]]; then
    echo "Error: could not resolve $MODULE@$REVISION"
    exit 1
fi

echo "Updating .plzconfig core-revision to $COMMIT..."
sed -i.bak "s/^core-revision = .*/core-revision = $COMMIT/" .plzconfig
rm -f .plzconfig.bak

if [[ -f "go.mod" ]]; then
    echo "Updating go.mod to $MODULE $VERSION..."
    go mod edit -require="$MODULE@$VERSION"
fi

echo "Successfully updated core dependency to commit: $COMMIT"
