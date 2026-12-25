package(default_visibility = ["PUBLIC"])

subinclude(
    "//build_defs:remote",
    "///proto//build_defs:proto",
)

GOOGLEAPI_REVISION = "9a477cd3c26a704130e2a2fb44a40281d9312e4c"

if CONFIG.CORE.THIRD_PARTY_PROTO:
    _HOST_PROTOS = {
        "validate": ("buf/validate", "validate"),
        "google__api": ("google/api", "google__api"),
        "google__api__annotations": ("google/api", "google__api__annotations"),
        "google__api__expr__v1alpha1": ("google/api/expr/v1alpha1", "google__api__expr__v1alpha1"),
        "google__longrunning__operations": ("google/longrunning", "google__longrunning__operations"),
        "google__rpc__code": ("google/rpc", "google__rpc__code"),
        "google__rpc__errdetails": ("google/rpc", "google__rpc__errdetails"),
        "google__rpc__status": ("google/rpc", "google__rpc__status"),
        "google__type__postaladdress": ("google/type", "google__type__postaladdress"),
        "google__type__money": ("google/type", "google__type__money"),
        "google__type__decimal": ("google/type", "google__type__decimal"),
        "google__type__date": ("google/type", "google__type__date"),
        "google__type__interval": ("google/type", "google__type__interval"),
        "google__type__timeofday": ("google/type", "google__type__timeofday"),
        "grpc__reflection__v1": ("grpc/reflection/v1", "grpc__reflection__v1"),
    }
    for _name, _spec in _HOST_PROTOS.items():
        _pkg, _target = _spec
        _base = "@//" + CONFIG.CORE.THIRD_PARTY_PROTO + "/" + _pkg
        filegroup(
            name = _name,
            srcs = [f"{_base}:{_target}"],
            provides = {
                "go": f"{_base}:_{_target}#go",
                "go_src": f"{_base}:_{_target}#go_srcs",
                "js": f"{_base}:_{_target}#js",
                "modinfo": f"{_base}:_{_target}#go_modinfo",
                "proto": f"{_base}:_{_target}#proto",
                "py": f"{_base}:_{_target}#py",
            },
            visibility = ["PUBLIC"],
        )
else:
    github_proto_library(
        name = "validate",
        additional_context = {GO_IMPORT_PATH: "buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go/buf/validate"},
        dir = "proto/protovalidate/buf/validate",
        files = ["validate.proto"],
        repo = "bufbuild/protovalidate",
        revision = "v1.2.0",
        root_dir = "proto/protovalidate",
    )

    github_proto_library(
        name = "google__api",
        additional_context = {GO_IMPORT_PATH: "google.golang.org/genproto/googleapis/api"},
        dir = "google/api",
        files = ["launch_stage.proto"],
        repo = "googleapis/googleapis",
        revision = GOOGLEAPI_REVISION,
    )

    github_proto_library(
        name = "google__api__annotations",
        additional_context = {GO_IMPORT_PATH: "google.golang.org/genproto/googleapis/api/annotations"},
        dir = "google/api",
        files = [
            "annotations.proto",
            "client.proto",
            "field_behavior.proto",
            "http.proto",
            "resource.proto",
        ],
        repo = "googleapis/googleapis",
        revision = GOOGLEAPI_REVISION,
        deps = [":google__api"],
    )

    github_proto_library(
        name = "google__api__expr__v1alpha1",
        additional_context = {GO_IMPORT_PATH: "google.golang.org/genproto/googleapis/api/expr/v1alpha1"},
        dir = "google/api/expr/v1alpha1",
        files = [
            "checked.proto",
            "eval.proto",
            "explain.proto",
            "syntax.proto",
            "value.proto",
        ],
        repo = "googleapis/googleapis",
        revision = GOOGLEAPI_REVISION,
        deps = [":google__rpc__status"],
    )

    github_grpc_library(
        name = "google__longrunning__operations",
        additional_context = {GO_IMPORT_PATH: "cloud.google.com/go/longrunning/autogen/longrunningpb"},
        dir = "google/longrunning",
        files = ["operations.proto"],
        repo = "googleapis/googleapis",
        revision = GOOGLEAPI_REVISION,
        deps = [
            ":google__api__annotations",
            ":google__rpc__status",
        ],
    )

    github_proto_library(
        name = "google__rpc__code",
        additional_context = {GO_IMPORT_PATH: "google.golang.org/genproto/googleapis/rpc/code"},
        dir = "google/rpc",
        files = ["code.proto"],
        repo = "googleapis/googleapis",
        revision = GOOGLEAPI_REVISION,
    )

    github_proto_library(
        name = "google__rpc__errdetails",
        additional_context = {GO_IMPORT_PATH: "google.golang.org/genproto/googleapis/rpc/errdetails"},
        dir = "google/rpc",
        files = ["error_details.proto"],
        repo = "googleapis/googleapis",
        revision = GOOGLEAPI_REVISION,
    )

    github_proto_library(
        name = "google__rpc__status",
        additional_context = {GO_IMPORT_PATH: "google.golang.org/genproto/googleapis/rpc/status"},
        dir = "google/rpc",
        files = ["status.proto"],
        repo = "googleapis/googleapis",
        revision = GOOGLEAPI_REVISION,
    )

    github_proto_library(
        name = "google__type__postaladdress",
        additional_context = {GO_IMPORT_PATH: "google.golang.org/genproto/googleapis/type/postaladdress"},
        dir = "google/type",
        files = ["postal_address.proto"],
        repo = "googleapis/googleapis",
        revision = GOOGLEAPI_REVISION,
    )

    github_proto_library(
        name = "google__type__money",
        additional_context = {GO_IMPORT_PATH: "google.golang.org/genproto/googleapis/type/money"},
        dir = "google/type",
        files = ["money.proto"],
        repo = "googleapis/googleapis",
        revision = GOOGLEAPI_REVISION,
    )

    github_proto_library(
        name = "google__type__decimal",
        additional_context = {GO_IMPORT_PATH: "google.golang.org/genproto/googleapis/type/decimal"},
        dir = "google/type",
        files = ["decimal.proto"],
        repo = "googleapis/googleapis",
        revision = GOOGLEAPI_REVISION,
    )

    github_proto_library(
        name = "google__type__date",
        additional_context = {GO_IMPORT_PATH: "google.golang.org/genproto/googleapis/type/date"},
        dir = "google/type",
        files = ["date.proto"],
        repo = "googleapis/googleapis",
        revision = GOOGLEAPI_REVISION,
    )

    github_proto_library(
        name = "google__type__interval",
        additional_context = {GO_IMPORT_PATH: "google.golang.org/genproto/googleapis/type/interval"},
        dir = "google/type",
        files = ["interval.proto"],
        repo = "googleapis/googleapis",
        revision = GOOGLEAPI_REVISION,
    )

    github_proto_library(
        name = "google__type__timeofday",
        additional_context = {GO_IMPORT_PATH: "google.golang.org/genproto/googleapis/type/timeofday"},
        dir = "google/type",
        files = ["timeofday.proto"],
        repo = "googleapis/googleapis",
        revision = GOOGLEAPI_REVISION,
    )

    ####################### GRPC ############################
    github_grpc_library(
        name = "grpc__reflection__v1",
        additional_context = {GO_IMPORT_PATH: "google.golang.org/grpc/reflection/grpc_reflection_v1"},
        dir = "src/proto/grpc/reflection/v1",
        files = ["reflection.proto"],
        repo = "grpc/grpc",
        revision = "6dda6eae2eb13464f70bdd5ac2c17e9e65e4a8e7",
        root_dir = "src/proto",
        deps = [
        ],
    )
