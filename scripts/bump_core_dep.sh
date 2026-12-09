#!/usr/bin/env bash
# Pins core to a revision on GitHub: master by default, or the branch, tag or commit given.
# Usage: plz bump [--go|--proto|--plugin|--all] [revision]

set -euo pipefail

MODULE="github.com/malonaz/core"
CORE_VERSION_FILE="plugins/core_version.build_defs"
PLUGIN_PATTERN='^(build_defs/|tools/niwa/|tools/protoc-gen-core/|tools/generate-logo/|scripts/|cmd/postgres-migrator/|third_party/misc/|third_party/go/patches/|plugins/|\.plzconfig)'
PROTO_PATTERN='^malonaz/.*\.proto$'

usage() {
    echo "Usage: plz bump [--go|--proto|--plugin|--all] [revision]"
}

MODE=""
REVISION=""

set_mode() {
    if [[ -n "$MODE" ]]; then
        echo "Error: conflicting flags (--$MODE and --$1)" >&2
        usage >&2
        exit 1
    fi
    MODE="$1"
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --go) set_mode "go" ;;
        --proto) set_mode "proto" ;;
        --plugin) set_mode "plugin" ;;
        --all) set_mode "all" ;;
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

MODE="${MODE:-auto}"
REVISION="${REVISION:-master}"

echo "Resolving $MODULE@$REVISION on GitHub..."
# Resolve the immutable commit SHA via git ls-remote first so we can query the Go proxy by SHA
# (never stale like a branch name, and avoids GOPROXY=direct's brittle $GOMODCACHE/cache/vcs shallow git clone).
TARGET_SHA="$(git ls-remote "https://github.com/malonaz/core.git" "refs/heads/$REVISION" | awk 'NR==1 {print $1}')"
if [[ -z "$TARGET_SHA" ]]; then
    TARGET_SHA="$(git ls-remote "https://github.com/malonaz/core.git" "refs/tags/${REVISION}^{}" "refs/tags/$REVISION" | awk '{sha=$1} END {print sha}')"
fi
if [[ -z "$TARGET_SHA" && "$REVISION" =~ ^[0-9a-fA-F]{7,40}$ ]]; then
    TARGET_SHA="$(printf '%s' "$REVISION" | tr '[:upper:]' '[:lower:]')"
fi

QUERY_REF="${TARGET_SHA:-$REVISION}"
VERSION=""
COMMIT=""
if read -r VERSION RESOLVED_COMMIT < <(GOFLAGS=-mod=mod go list -m -f '{{.Version}} {{if .Origin}}{{.Origin.Hash}}{{end}}' "$MODULE@$QUERY_REF" 2>/dev/null); then
    COMMIT="${RESOLVED_COMMIT:-$TARGET_SHA}"
fi
if [[ -z "$VERSION" || -z "$COMMIT" ]]; then
    if ! read -r VERSION RESOLVED_COMMIT < <(GOPROXY=direct GOFLAGS=-mod=mod go list -m -f '{{.Version}} {{if .Origin}}{{.Origin.Hash}}{{end}}' "$MODULE@$QUERY_REF" 2>/dev/null); then
        # Retry with a clean GOMODCACHE when $GOMODCACHE/cache/vcs has a corrupted shallow repo.
        TMP_MODCACHE="$(mktemp -d)"
        trap 'rm -rf "$TMP_MODCACHE"' EXIT
        read -r VERSION RESOLVED_COMMIT < <(GOMODCACHE="$TMP_MODCACHE" GOPROXY=direct GOFLAGS=-mod=mod go list -m -f '{{.Version}} {{if .Origin}}{{.Origin.Hash}}{{end}}' "$MODULE@$QUERY_REF")
    fi
    COMMIT="${RESOLVED_COMMIT:-$TARGET_SHA}"
fi
if [[ -z "$VERSION" || -z "$COMMIT" ]]; then
    echo "Error: could not resolve $MODULE@$REVISION" >&2
    exit 1
fi

# Backwards compatibility: repos without split pins update .plzconfig directly.
if [[ ! -f "$CORE_VERSION_FILE" ]]; then
    echo "Updating .plzconfig core-revision to $COMMIT..."
    tmp="$(mktemp ".plzconfig.XXXXXX")"
    sed "s/^core-revision = .*/core-revision = $COMMIT/" .plzconfig > "$tmp"
    mv "$tmp" .plzconfig

    if [[ -f "go.mod" ]]; then
        echo "Updating go.mod to $MODULE $VERSION..."
        go mod edit -require="$MODULE@$VERSION"
    fi

    echo "Successfully updated core dependency to commit: $COMMIT"
    exit 0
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

# Prints changed file paths between two commits, one per line.
# Returns non-zero if the compare call fails, lacks .files, or is truncated (>=300 files).
fetch_changed_files() {
    local old="$1" new="$2" json=""
    if command -v gh >/dev/null 2>&1; then
        json="$(gh api "repos/malonaz/core/compare/${old}...${new}" 2>/dev/null || true)"
    fi
    if [[ -z "$json" ]] && command -v curl >/dev/null 2>&1; then
        json="$(curl -sfL "https://api.github.com/repos/malonaz/core/compare/${old}...${new}" 2>/dev/null || true)"
    fi
    if [[ -z "$json" ]]; then
        return 1
    fi

    if command -v jq >/dev/null 2>&1; then
        printf '%s' "$json" | jq -r '
            if (.files | type) != "array" or (.files | length) >= 300 then
                halt_error(1)
            else
                .files[] | .filename, (.previous_filename // empty)
            end
        ' 2>/dev/null
    elif command -v python3 >/dev/null 2>&1; then
        printf '%s' "$json" | python3 -c '
import json, sys
data = json.load(sys.stdin)
files = data.get("files")
if not isinstance(files, list) or len(files) >= 300:
    sys.exit(1)
for f in files:
    if f.get("filename"):
        print(f["filename"])
    if f.get("previous_filename"):
        print(f["previous_filename"])
' 2>/dev/null
    else
        return 1
    fi
}

CACHED_OLD=""
CACHED_OK=false
CACHED_FILES=""

get_changed_files() {
    local old="$1"
    if [[ "$old" != "$CACHED_OLD" ]]; then
        CACHED_OLD="$old"
        if CACHED_FILES="$(fetch_changed_files "$old" "$COMMIT")"; then
            CACHED_OK=true
        else
            CACHED_FILES=""
            CACHED_OK=false
        fi
    fi
    [[ "$CACHED_OK" == true ]]
}

OLD_PLUGIN="$(read_pin CORE_PLUGIN_REVISION)"
OLD_PROTO="$(read_pin CORE_PROTO_REVISION)"
if [[ -z "$OLD_PLUGIN" || -z "$OLD_PROTO" ]]; then
    echo "Error: could not read CORE_PLUGIN_REVISION and CORE_PROTO_REVISION from $CORE_VERSION_FILE" >&2
    exit 1
fi

GO_MOD_STATUS="skipped (no go.mod)"
if [[ -f "go.mod" ]]; then
    echo "Updating go.mod to $MODULE $VERSION..."
    go mod edit -require="$MODULE@$VERSION"
    GO_MOD_STATUS="updated to $VERSION"
fi

BUMP_PLUGIN=false
PLUGIN_REASON=""
if [[ "$OLD_PLUGIN" == "$COMMIT" ]]; then
    PLUGIN_REASON="already at target"
else
    case "$MODE" in
        go) PLUGIN_REASON="--go" ;;
        proto) PLUGIN_REASON="--proto" ;;
        plugin|all)
            BUMP_PLUGIN=true
            PLUGIN_REASON="--$MODE"
            ;;
        auto)
            # Repos consuming core Go/protos via ///core (ThirdPartyGo redirect) must move
            # CORE_PLUGIN_REVISION on every bump; Please caches unchanged ///core files granularly.
            if [[ -f ".plzconfig" ]] && grep -Eq "^[[:space:]]*ThirdPartyGo[[:space:]]*=" .plzconfig; then
                BUMP_PLUGIN=true
                PLUGIN_REASON="subrepo mode (ThirdPartyGo)"
            elif get_changed_files "$OLD_PLUGIN"; then
                if printf '%s\n' "$CACHED_FILES" | grep -Eq "$PLUGIN_PATTERN"; then
                    BUMP_PLUGIN=true
                    PLUGIN_REASON="plugin files changed"
                else
                    PLUGIN_REASON="no plugin files changed"
                fi
            else
                BUMP_PLUGIN=true
                PLUGIN_REASON="compare unavailable or >=300 files"
            fi
            ;;
    esac
fi

BUMP_PROTO=false
PROTO_REASON=""
if [[ "$OLD_PROTO" == "$COMMIT" ]]; then
    PROTO_REASON="already at target"
else
    case "$MODE" in
        go) PROTO_REASON="--go" ;;
        plugin) PROTO_REASON="--plugin" ;;
        proto|all)
            BUMP_PROTO=true
            PROTO_REASON="--$MODE"
            ;;
        auto)
            if get_changed_files "$OLD_PROTO"; then
                if printf '%s\n' "$CACHED_FILES" | grep -Eq "$PROTO_PATTERN"; then
                    BUMP_PROTO=true
                    PROTO_REASON="proto files changed"
                else
                    PROTO_REASON="no proto files changed"
                fi
            else
                BUMP_PROTO=true
                PROTO_REASON="compare unavailable or >=300 files"
            fi
            ;;
    esac
fi

if [[ "$BUMP_PLUGIN" == true ]]; then
    update_pin CORE_PLUGIN_REVISION "$COMMIT"
    PLUGIN_SUMMARY="bumped ${OLD_PLUGIN:0:8} -> ${COMMIT:0:8} ($PLUGIN_REASON)"
else
    PLUGIN_SUMMARY="kept   ${OLD_PLUGIN:0:8} ($PLUGIN_REASON)"
fi

if [[ "$BUMP_PROTO" == true ]]; then
    update_pin CORE_PROTO_REVISION "$COMMIT"
    PROTO_SUMMARY="bumped ${OLD_PROTO:0:8} -> ${COMMIT:0:8} ($PROTO_REASON)"
else
    PROTO_SUMMARY="kept   ${OLD_PROTO:0:8} ($PROTO_REASON)"
fi

echo ""
echo "Core bump summary (target ${COMMIT:0:8}, mode $MODE):"
echo "  go.mod:               $GO_MOD_STATUS"
echo "  CORE_PLUGIN_REVISION: $PLUGIN_SUMMARY"
echo "  CORE_PROTO_REVISION:  $PROTO_SUMMARY"
