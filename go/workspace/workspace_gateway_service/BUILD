subinclude("//build_defs/codegen/onyx:build_defs")

onyx_manifest(
    name = "manifest",
    visibility = ["PUBLIC"],
    deps = [
        "//malonaz/scheduler/scheduler_service/v1",
        "//malonaz/workspace/workspace_manager_service/v1",
    ],
)

onyx_service_src(
    name = "service.tmpl.go",
    labels = ["copy_generated_code::"],
    manifest = ":manifest",
)

go_library(
    name = "workspace_gateway_service",
    srcs = [
        "dial.go",
        "edit_file.go",
        "exec.go",
        "pod_session.go",
        "runtime.go",
        "terminal.go",
        ":service.tmpl.go",
    ],
    visibility = ["PUBLIC"],
    deps = [
        "//go/aip",
        "//go/certs",
        "//go/grpc",
        "//go/grpc/status",
        "//go/scheduler",
        "//go/scheduler/longrunning",
        "//go/uuid",
        "//go/workspace/pod",
        "//go/workspace/workspace_gateway_service/rpc",
        "//malonaz/scheduler/scheduler_service/v1",
        "//malonaz/scheduler/v1",
        "//malonaz/workspace/v1",
        "//malonaz/workspace/workspace_gateway_service/v1",
        "//malonaz/workspace/workspace_manager_service/v1",
        "//malonaz/workspace/workspace_service/v1",
        "//third_party/go:google.golang.org__grpc",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__grpc__status",
        "//third_party/go:google.golang.org__protobuf__proto",
        "//third_party/go:google.golang.org__protobuf__types__known__durationpb",
        "//third_party/go:google.golang.org__protobuf__types__known__emptypb",
        "//third_party/go:k8s.io__api__core__v1",
        "//third_party/go:k8s.io__apimachinery__pkg__api__errors",
        "//third_party/go:k8s.io__client-go__kubernetes",
        "//third_party/go:k8s.io__client-go__rest",
        "//third_party/proto:google__longrunning__operations",
    ],
)

go_test(
    name = "test",
    srcs = [
        "dial_test.go",
        "terminal_test.go",
        "workspace_gateway_service_test.go",
    ],
    deps = [
        ":workspace_gateway_service",
        "//go/grpc/require",
        "//go/scheduler",
        "//go/uuid",
        "//go/workspace/pod",
        "//go/workspace/workspace_service",
        "//malonaz/scheduler/scheduler_service/v1",
        "//malonaz/scheduler/v1",
        "//malonaz/workspace/v1",
        "//malonaz/workspace/workspace_gateway_service/v1",
        "//malonaz/workspace/workspace_manager_service/v1",
        "//malonaz/workspace/workspace_service/v1",
        "//third_party/go:github.com__google__go-cmp__cmp",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/go:google.golang.org__grpc",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__grpc__credentials__insecure",
        "//third_party/go:google.golang.org__grpc__metadata",
        "//third_party/go:google.golang.org__grpc__status",
        "//third_party/go:google.golang.org__protobuf__testing__protocmp",
        "//third_party/go:google.golang.org__protobuf__types__known__emptypb",
        "//third_party/go:k8s.io__api__core__v1",
        "//third_party/go:k8s.io__apimachinery__pkg__apis__meta__v1",
        "//third_party/go:k8s.io__client-go__kubernetes__fake",
        "//third_party/proto:google__longrunning__operations",
    ],
)
