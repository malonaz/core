#!/usr/bin/env bash
# Pins core to a revision on GitHub: master by default, or the branch, tag or commit given.
# Usage: plz bump [revision]

set -euo pipefail

MODULE="github.com/malonaz/core"
CORE_VERSION_FILE="plugins/core_version.build_defs"

usage() {
    echo "Usage: plz bump [revision]"
}

REVISION=""

while [[ $# -gt 0 ]]; do
    case "$1" in
        -h|--help)
            usage
            exit 0
            ;;
        --)
            shift
            if [[ $# -gt 0 ]]; then
                if [[ -n "$REVISION" ]]; then
                    echo "Error: unexpected argument: $1" >&2
                    usage >&2
                    exit 1
                fi
                REVISION="$1"
                shift
            fi
            if [[ $# -gt 0 ]]; then
                echo "Error: unexpected argument: $1" >&2
                usage >&2
                exit 1
            fi
            break
            ;;
        -*)
            echo "Error: unknown option: $1" >&2
            usage >&2
            exit 1
            ;;
        *)
            if [[ -n "$REVISION" ]]; then
                echo "Error: unexpected argument: $1" >&2
                usage >&2
                exit 1
            fi
            REVISION="$1"
            ;;
    esac
    shift
done

REVISION="${REVISION:-master}"

echo "Resolving $MODULE@$REVISION on GitHub..."
# GOPROXY=direct asks GitHub itself: the proxy caches a branch's head for a while.
read -r VERSION COMMIT < <(GOPROXY=direct GOFLAGS=-mod=mod go list -m -f '{{.Version}} {{.Origin.Hash}}' "$MODULE@$REVISION")
if [[ -z "$COMMIT" ]]; then
    echo "Error: could not resolve $MODULE@$REVISION" >&2
    exit 1
fi

read_pin() {
    local key="$1"
    sed -nE "s/^${key}[[:space:]]*=[[:space:]]*[\"']([^\"']+)[\"'].*/\1/p" "$CORE_VERSION_FILE" | head -n 1
}

update_pin() {
    local key="$1" value="$2" tmp
    tmp="$(mktemp "${CORE_VERSION_FILE}.XXXXXX")"
    sed -E "s|^(${key}[[:space:]]*=[[:space:]]*[\"'])[^\"']*([\"'].*)|\1${value}\2|" "$CORE_VERSION_FILE" > "$tmp"
    mv "$tmp" "$CORE_VERSION_FILE"
}

if [[ -f "go.mod" ]]; then
    echo "Updating go.mod to $MODULE $VERSION..."
    go mod edit -require="$MODULE@$VERSION"
fi

if [[ ! -f "$CORE_VERSION_FILE" ]]; then
    echo "Updating .plzconfig core-revision to $COMMIT..."
    tmp="$(mktemp ".plzconfig.XXXXXX")"
    sed "s/^core-revision = .*/core-revision = $COMMIT/" .plzconfig > "$tmp"
    mv "$tmp" .plzconfig
    echo "Successfully updated core dependency to commit: $COMMIT"
    exit 0
fi

if [[ -n "$(read_pin CORE_REVISION)" ]]; then
    update_pin CORE_REVISION "$COMMIT"
    echo "Updated CORE_REVISION in $CORE_VERSION_FILE to $COMMIT"
elif [[ -n "$(read_pin CORE_PLUGIN_REVISION)" || -n "$(read_pin CORE_PROTO_REVISION)" ]]; then
    # Legacy split pins: move both together until the repo migrates to CORE_REVISION.
    [[ -n "$(read_pin CORE_PLUGIN_REVISION)" ]] && update_pin CORE_PLUGIN_REVISION "$COMMIT"
    [[ -n "$(read_pin CORE_PROTO_REVISION)" ]] && update_pin CORE_PROTO_REVISION "$COMMIT"
    echo "Updated legacy split pins in $CORE_VERSION_FILE to $COMMIT"
else
    echo "Error: could not find CORE_REVISION in $CORE_VERSION_FILE" >&2
    exit 1
fi
