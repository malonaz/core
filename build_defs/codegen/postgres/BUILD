package(default_visibility = ["PUBLIC"])

export_file(
    name = "build_defs",
    src = "build_defs",
)

# The tests postgres_migrations runs over every database's migrations.
filegroup(
    name = "migrations_test",
    srcs = ["migrations_test.go"],
)

filegroup(
    name = "migrations_sat_test",
    srcs = ["migrations_sat_test.go"],
)
