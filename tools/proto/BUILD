package(default_visibility = ["PUBLIC"])

subinclude("//build_defs/proto:python", "//tools/node:build_defs")

# Protoc dependency - referenced in .plzconfig.
protoc_binary(
    name = "protoc",
    version = "32.1",
)

# Protoc go plugin - referenced in .plzconfig.
go_module(
    name = "protoc-gen-go",
    binary = True,
    download = "//third_party/go:_google.golang.org__protobuf#download",
    install = ["cmd/protoc-gen-go"],
    module = "google.golang.org/protobuf",
)

# Gathers the proto go dependencies - referenced in .plzconfig.
filegroup(
    name = "protoc-gen-go-dep",
    exported_deps = [
        "//third_party/go:google.golang.org__protobuf__reflect__protoreflect",
        "//third_party/go:google.golang.org__protobuf__runtime__protoimpl",
        "//third_party/go:google.golang.org__protobuf__types__descriptorpb",
        "//third_party/go:google.golang.org__protobuf__types__known__anypb",
        "//third_party/go:google.golang.org__protobuf__types__known__durationpb",
        "//third_party/go:google.golang.org__protobuf__types__known__emptypb",
        "//third_party/go:google.golang.org__protobuf__types__known__fieldmaskpb",
        "//third_party/go:google.golang.org__protobuf__types__known__structpb",
        "//third_party/go:google.golang.org__protobuf__types__known__timestamppb",
    ],
)

# Protoc go grpc plugin - referenced in .plzconfig.
go_module(
    name = "protoc-gen-go-grpc",
    binary = True,
    module = "google.golang.org/grpc/cmd/protoc-gen-go-grpc",
    version = "v1.6.2",
    deps = [
        "//third_party/go:google.golang.org__protobuf__compiler__protogen",
        "//third_party/go:google.golang.org__protobuf__types__descriptorpb",
        "//third_party/go:google.golang.org__protobuf__types__pluginpb",
    ],
)

# Gathers the proto go grpc dependencies - referenced in .plzconfig.
filegroup(
    name = "protoc-gen-go-grpc-dep",
    exported_deps = [
        "//third_party/go:google.golang.org__grpc",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__grpc__status",
    ],
)

# Protoc go grpc plugin - referenced in .plzconfig.
go_module(
    name = "protoc-gen-grpc-gateway",
    binary = True,
    download = "//third_party/go:_github.com__grpc-ecosystem__grpc-gateway__v2#download",
    install = ["protoc-gen-grpc-gateway"],
    module = "github.com/grpc-ecosystem/grpc-gateway/v2",
    deps = ["//third_party/go:github.com__grpc-ecosystem__grpc-gateway__v2__protoc-gen-grpc-gateway"],
)

# Gathers the proto go validate depdencies - referenced in .plzconfig.
filegroup(
    name = "protoc-gen-go-grpc-gateway-dep",
    exported_deps = [
        "//third_party/go:github.com__grpc-ecosystem__grpc-gateway__v2__runtime",
        "//third_party/go:github.com__grpc-ecosystem__grpc-gateway__v2__utilities",
        "//third_party/go:google.golang.org__grpc__grpclog",
        "//third_party/go:google.golang.org__grpc__metadata",
        "//third_party/go:google.golang.org__protobuf__proto",
    ],
)

# Gathers the generated AIP code's dependencies - referenced in .plzconfig.
filegroup(
    name = "protoc-gen-go-aip-dep",
    exported_deps = [
        "//go/aip",
        "//third_party/go:go.einride.tech__aip__resourcename",
    ],
)

# Gathers the proto go nats dependencies - referenced in .plzconfig.
filegroup(
    name = "protoc-gen-go-nats-dep",
    exported_deps = [
        "//go/aip",
        "//go/nats",
        "//go/pbutil",
        "//malonaz/nats/v1",
        "//third_party/go:github.com__google__cel-go__cel",
        "//third_party/go:github.com__google__cel-go__ext",
    ],
)

# JS RULES.
genrule(
    name = "protoc-gen-es",
    srcs = ["protoc-gen-es.json"],
    outs = ["protoc-gen-es"],
    building_description = "fetching node modules for protoc-gen-es",
    cmd = [
        NODE_PATH,
        "mv $SRCS package.json && pnpm install && mkdir protoc-gen-es && mv node_modules protoc-gen-es",
        # js_proto_library runs the pnpm bin shim, which prefers a node beside it over PATH.
        "cp $TOOLS_NODE/bin/node protoc-gen-es/node_modules/.bin/node",
    ],
    output_is_complete = True,
    tools = NODE_TOOLS,
    visibility = ["PUBLIC"],
)

_GRPC_TOOLS_VERSION = "1.86.0"

remote_file(
    name = "grpc_tools_gem",
    hashes = ["20c40373a2ec63354a295218f8042a19714fbbe539f0e69c91eb4615945c0e1f"],
    url = f"https://rubygems.org/downloads/grpc-tools-{_GRPC_TOOLS_VERSION}.gem",
)

_GRPC_RUBY_PLATFORM = "x86_64-macos" if CONFIG.OS == "darwin" else "x86_64-linux"

# Protoc ruby grpc plugin - referenced in .plzconfig.
# Extracted from the pinned grpc-tools gem, which bundles the standalone C++ plugin binary.
genrule(
    name = "protoc-gen-ruby-grpc",
    srcs = [":grpc_tools_gem"],
    outs = ["protoc-gen-ruby-grpc"],
    binary = True,
    cmd = f"tar -xOf $SRCS data.tar.gz | tar -xzOf - bin/{_GRPC_RUBY_PLATFORM}/grpc_ruby_plugin > $OUT && chmod +x $OUT",
    visibility = ["PUBLIC"],
)

grpclib_protoc_plugin(
    name = "protoc-gen-grpc-python",
    protoclib_dep = "//third_party/python:grpclib",
)

filegroup(
    name = "protoc-gen-python-dep",
    exported_deps = [
        "//third_party/python:protobuf",
    ],
)

filegroup(
    name = "protoc-gen-grpc-python-dep",
    exported_deps = [
        "//third_party/python:grpc",
        "//third_party/python:grpclib",
    ],
)
