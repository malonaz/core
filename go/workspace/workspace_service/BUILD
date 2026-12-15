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
        "chromium.go",
        "edit_file.go",
        "exec.go",
        "fetch.go",
        "fetch_html.go",
        "port.go",
        "read_files.go",
        "ring_buffer.go",
        "runtime.go",
        "secrets.go",
        "terminal.go",
        ":service.tmpl.go",
    ],
    visibility = ["PUBLIC"],
    deps = [
        "//go/ai",
        "//go/grpc/status",
        "//go/http/ssrf",
        "//malonaz/workspace/v1",
        "//malonaz/workspace/workspace_service/v1",
        "//third_party/go:github.com__chromedp__cdproto__browser",
        "//third_party/go:github.com__chromedp__chromedp",
        "//third_party/go:github.com__creack__pty",
        "//third_party/go:golang.org__x__net__html",
        "//third_party/go:golang.org__x__net__html__atom",
        "//third_party/go:golang.org__x__sys__unix",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__protobuf__proto",
        "//third_party/go:google.golang.org__protobuf__types__known__emptypb",
        "//third_party/go:google.golang.org__protobuf__types__known__timestamppb",
        "//third_party/proto:google__rpc__status",
    ],
)

go_test(
    name = "test",
    srcs = [
        "chromium_test.go",
        "edit_file_test.go",
        "exec_test.go",
        "fetch_test.go",
        "port_test.go",
        "read_files_test.go",
        "ring_buffer_test.go",
        "runtime_test.go",
        "secrets_test.go",
        "terminal_test.go",
    ],
    deps = [
        ":workspace_service",
        "//go/ai",
        "//go/grpc/require",
        "//go/grpc/status",
        "//go/http/ssrf",
        "//malonaz/workspace/v1",
        "//malonaz/workspace/workspace_service/v1",
        "//third_party/go:github.com__creack__pty",
        "//third_party/go:github.com__google__go-cmp__cmp",
        "//third_party/go:github.com__stretchr__testify__assert",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/go:golang.org__x__sync__errgroup",
        "//third_party/go:google.golang.org__grpc",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__grpc__credentials__insecure",
        "//third_party/go:google.golang.org__protobuf__proto",
        "//third_party/go:google.golang.org__protobuf__testing__protocmp",
        "//third_party/go:google.golang.org__protobuf__types__known__fieldmaskpb",
        "//third_party/proto:google__rpc__status",
    ],
)
