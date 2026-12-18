go_library(
    name = "postgres",
    srcs = [
        "client.go",
        "date.go",
        "insert.go",
        "listen.go",
        "select.go",
        "types.go",
        "utils.go",
    ],
    visibility = ["PUBLIC"],
    deps = [
        "//third_party/go:github.com__aws__aws-sdk-go-v2__config",
        "//third_party/go:github.com__aws__aws-sdk-go-v2__feature__rds__auth",
        "//third_party/go:github.com__jackc__pgerrcode",
        "//third_party/go:github.com__jackc__pgx__v5",
        "//third_party/go:github.com__jackc__pgx__v5__pgconn",
        "//third_party/go:github.com__jackc__pgx__v5__pgtype",
        "//third_party/go:github.com__jackc__pgx__v5__pgxpool",
        "//third_party/go:github.com__jackc__pgxlisten",
        "//third_party/proto:google__type__date",
    ],
)

go_test(
    name = "postgres_test",
    srcs = [
        "client_test.go",
        "date_test.go",
        "insert_test.go",
        "select_test.go",
        "types_test.go",
        "utils_test.go",
    ],
    deps = [
        ":postgres",
        "//third_party/go:github.com__jackc__pgx__v5__pgtype",
        "//third_party/go:github.com__jackc__pgx__v5__pgxpool",
        "//third_party/go:github.com__lib__pq",
        "//third_party/go:github.com__stretchr__testify__require",
        "//third_party/proto:google__type__date",
    ],
)
