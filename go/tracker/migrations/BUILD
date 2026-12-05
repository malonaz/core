subinclude("//build_defs/codegen/postgres:build_defs")

postgres_migrations(
    name = "migrations",
    dirs = ["tracker"],
    includes = ["//go/nats/outbox/migrations"],
    visibility = ["PUBLIC"],
)
