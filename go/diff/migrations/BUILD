subinclude("//build_defs/codegen/postgres:build_defs")

postgres_migrations(
    name = "migrations",
    dirs = ["diff"],
    includes = ["//go/nats/outbox/migrations"],
    visibility = ["PUBLIC"],
)
