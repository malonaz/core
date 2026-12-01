package plugin

import (
	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// Opts holds resolved configuration passed from protoc flags to each generator.
type Opts struct {
	// AdditionalGoImportPaths maps user-defined keys (e.g. "model") to their
	// resolved import paths, built from the --additional-go-import-paths flag.
	AdditionalGoImportPaths map[string]protogen.GoImportPath

	// Files is every file of the compilation unit, generated or not, for
	// lookups of messages declared outside the file being generated.
	Files []*protogen.File

	// Registry indexes Files, for lookups by full name.
	Registry *protoregistry.Files
}

// GenerateFunc is the signature that all native Go generators must implement.
type GenerateFunc func(
	file *protogen.File,
	generatedFile *protogen.GeneratedFile,
	packageName protogen.GoPackageName,
	opts *Opts,
) error
