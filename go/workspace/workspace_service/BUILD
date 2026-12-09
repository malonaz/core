subinclude("//build_defs/codegen/onyx:build_defs")

onyx_manifest(
    name = "manifest",
    visibility = ["PUBLIC"],
)

onyx_service_src(
    name = "service.tmpl.go",
    labels = ["copy_generated_code::"],
    manifest = ":manifest",
)

go_library(
    name = "workspace_service",
    srcs = [
        "edit_file.go",
        "exec.go",
        "runtime.go",
        "secrets.go",
        ":service.tmpl.go",
    ],
    visibility = ["PUBLIC"],
    deps = [
        "//go/grpc/status",
        "//malonaz/workspace/workspace_service/v1",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__protobuf__proto",
    ],
)

go_test(
    name = "test",
    srcs = [
        "edit_file_test.go",
        "exec_test.go",
        "runtime_test.go",
        "secrets_test.go",
    ],
    deps = [
        ":workspace_service",
        "//go/grpc/require",
        "//go/grpc/status",
        "//malonaz/workspace/workspace_service/v1",
        "//third_party/go:github.com__stretchr__testify__assert",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/go:golang.org__x__sync__errgroup",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__protobuf__proto",
        "//third_party/go:google.golang.org__protobuf__types__known__fieldmaskpb",
    ],
)
