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
    name = "ai_service",
    srcs = [
        "chat.go",
        "decision.go",
        "generate_message.go",
        "metrics.go",
        "runtime.go",
        "stats.go",
        "utils.go",
        ":service.tmpl.go",
    ],
    visibility = ["PUBLIC"],
    deps = [
        "//go/ai",
        "//go/ai/ai_service/provider",
        "//go/ai/ai_service/provider/anthropic",
        "//go/ai/ai_service/provider/cartesia",
        "//go/ai/ai_service/provider/deepgram",
        "//go/ai/ai_service/provider/elevenlabs",
        "//go/ai/ai_service/provider/google",
        "//go/ai/ai_service/provider/mock",
        "//go/ai/ai_service/provider/openai",
        "//go/ai/ai_service/provider/typesafe",
        "//go/ai/ai_service/provider/xai",
        "//go/ai/ai_service/rpc",
        "//go/ai/model",
        "//go/ai/store",
        "//go/ai/tool",
        "//go/aip",
        "//go/grpc/grpcinproc",
        "//go/grpc/status",
        "//go/pbutil",
        "//go/pbutil/pbfieldmask",
        "//malonaz/ai/ai_service/v1",
        "//malonaz/ai/v1",
        "//malonaz/audio/v1",
        "//third_party/go:github.com__prometheus__client_golang__prometheus",
        "//third_party/go:github.com__prometheus__client_golang__prometheus__promauto",
        "//third_party/go:golang.org__x__sync__errgroup",
        "//third_party/go:google.golang.org__grpc__codes",
        "//third_party/go:google.golang.org__grpc__status",
        "//third_party/go:google.golang.org__protobuf__proto",
        "//third_party/go:google.golang.org__protobuf__reflect__protoreflect",
        "//third_party/go:google.golang.org__protobuf__types__known__anypb",
        "//third_party/go:google.golang.org__protobuf__types__known__durationpb",
        "//third_party/go:google.golang.org__protobuf__types__known__structpb",
        "//third_party/go:google.golang.org__protobuf__types__known__timestamppb",
        "//third_party/proto:google__type__interval",
    ],
)

go_test(
    name = "test",
    srcs = [
        "generate_message_test.go",
        "utils_test.go",
    ],
    deps = [
        ":ai_service",
        "//go/ai",
        "//go/ai/tool",
        "//malonaz/ai/ai_service/v1",
        "//malonaz/ai/v1",
        "//third_party/go:github.com__google__go-cmp__cmp",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/go:google.golang.org__genproto__googleapis__rpc__errdetails",
        "//third_party/go:google.golang.org__protobuf__proto",
        "//third_party/go:google.golang.org__protobuf__testing__protocmp",
        "//third_party/go:google.golang.org__protobuf__types__known__anypb",
        "//third_party/go:google.golang.org__protobuf__types__known__structpb",
        "//third_party/proto:google__rpc__status",
    ],
)
