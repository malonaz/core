# Pinned node and pnpm for protoc-gen-es; see node.build_defs.

config_setting(
    name = "_linux_amd64",
    values = {
        "os": "linux",
        "cpu": "amd64",
    },
)

config_setting(
    name = "_darwin_amd64",
    values = {
        "os": "darwin",
        "cpu": "amd64",
    },
)

config_setting(
    name = "_darwin_arm64",
    values = {
        "os": "darwin",
        "cpu": "arm64",
    },
)

# Versions match onikisu's //tools/node.
_NODE_VERSION = "22.23.5"

_PNPM_VERSION = "10.34.4"

remote_file(
    name = "_node",
    out = "node_dist",
    extract = True,
    hashes = [
        "cdeb8670a0c81f51b4dc4ac61919f9b1ad917b304bf8221eb939570663d240f8",
        "d68bf234a07781141dfca61ae4461c24560f70bd53223d76a41529eb02e8554e",
        "d0c68c321161bb2c6483efea9a343010dea8e5e7f60d73c6a7eba140016d662f",
    ],
    url = select({
        ":_linux_amd64": f"https://nodejs.org/dist/v{_NODE_VERSION}/node-v{_NODE_VERSION}-linux-x64.tar.xz",
        ":_darwin_amd64": f"https://nodejs.org/dist/v{_NODE_VERSION}/node-v{_NODE_VERSION}-darwin-x64.tar.xz",
        ":_darwin_arm64": f"https://nodejs.org/dist/v{_NODE_VERSION}/node-v{_NODE_VERSION}-darwin-arm64.tar.xz",
    }),
)

remote_file(
    name = "_pnpm",
    out = "pnpm",
    extract = True,
    hashes = ["98cd5718dbd8c4b2689156493b9596cecf6b64b1a98d4a087e82135a175b40eb"],
    url = f"https://registry.npmjs.org/pnpm/-/pnpm-{_PNPM_VERSION}.tgz",
)

# A node install with pnpm beside npm: put `node/bin` on PATH.
genrule(
    name = "node",
    srcs = {
        "node": [":_node"],
        "pnpm": [":_pnpm"],
    },
    outs = ["node"],
    cmd = [
        f"mv $SRCS_NODE/node-v{_NODE_VERSION}-* node",
        "mv $SRCS_PNPM/package node/lib/node_modules/pnpm",
        "ln -s ../lib/node_modules/pnpm/bin/pnpm.cjs node/bin/pnpm",
    ],
    output_is_complete = True,
    visibility = [
        "//tools/...",
        "//ts/...",
    ],
)

filegroup(
    name = "build_defs",
    srcs = ["node.build_defs"],
    visibility = [
        "//tools/...",
        "//ts/...",
    ],
)
