package main

import (
	"flag"
	"fmt"
	"strings"

	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/pluginpb"

	_ "github.com/malonaz/core/genproto/codegen/aip/v1"
	_ "github.com/malonaz/core/genproto/codegen/gateway/v1"
	_ "github.com/malonaz/core/genproto/codegen/model/v1"
	_ "github.com/malonaz/core/genproto/codegen/nats/v1"
	"github.com/malonaz/core/tools/protoc-gen-core/plugin"
	"github.com/malonaz/core/tools/protoc-gen-core/plugin/aip"
	"github.com/malonaz/core/tools/protoc-gen-core/plugin/gateway"
	"github.com/malonaz/core/tools/protoc-gen-core/plugin/mock"
	"github.com/malonaz/core/tools/protoc-gen-core/plugin/model"
	natsevents "github.com/malonaz/core/tools/protoc-gen-core/plugin/nats/events"
	natsstreams "github.com/malonaz/core/tools/protoc-gen-core/plugin/nats/streams"
	"github.com/malonaz/core/tools/protoc-gen-core/plugin/postgres"
	"github.com/malonaz/core/tools/protoc-gen-core/plugin/rpc"
	"github.com/malonaz/core/tools/protoc-gen-core/resource"
	"github.com/malonaz/core/tools/protoc-gen-core/schema"
	_ "google.golang.org/genproto/googleapis/api/annotations"
	// Registers google.longrunning.operation_info, which the rpc plugin reads.
	_ "cloud.google.com/go/longrunning/autogen/longrunningpb"
)

var (
	opts struct {
		Plugins                 []string
		ImportPath              *string
		PackageName             *string
		GoImportPath            *string
		AdditionalGoImportPaths *[]string
	}
)

var pluginToGenerateFunc = map[string]plugin.GenerateFunc{
	"mock":            mock.Generate,
	"model":           model.Generate,
	"postgres":        postgres.Generate,
	"gateway_handler": gateway.Generate,
	"aip":             aip.Generate,
	"nats_event":      natsevents.Generate,
	"nats":            natsstreams.Generate,
	"rpc":             rpc.Generate,
}

func main() {
	var flags flag.FlagSet
	flags.Func("plugin", "a plugin to run; repeated to run several over the same protos", func(s string) error {
		opts.Plugins = append(opts.Plugins, s)
		return nil
	})
	opts.GoImportPath = flags.String("go-import-path", "", "The plz go plugin import path")
	opts.ImportPath = flags.String("import-path", "", "Override the import path of the generated code")
	opts.PackageName = flags.String("package-name", "", "Override the package name of the generated code")
	data := []string{}
	opts.AdditionalGoImportPaths = &data
	flags.Func("additional-go-import-paths", "Additional GoImportPaths in the form of k:v", func(s string) error {
		*opts.AdditionalGoImportPaths = append(*opts.AdditionalGoImportPaths, s)
		return nil
	})
	options := protogen.Options{
		ParamFunc: flags.Set,
	}

	options.Run(func(gen *protogen.Plugin) error {
		if len(opts.Plugins) == 0 {
			return fmt.Errorf("must specify plugin")
		}
		keyToGoImportPath := map[string]protogen.GoImportPath{}
		if len(*opts.AdditionalGoImportPaths) > 0 {
			for _, data := range *opts.AdditionalGoImportPaths {
				split := strings.Split(data, ":")
				if len(split) != 2 {
					return fmt.Errorf("invalid data argument: %s", data)
				}
				importPath := split[1]
				if *opts.GoImportPath != "" {
					importPath = *opts.GoImportPath + "/" + importPath
				}
				keyToGoImportPath[split[0]] = protogen.GoImportPath(importPath)
			}
		}
		if err := resource.RegisterAnnotations(gen.Files); err != nil {
			return fmt.Errorf("registering annotations: %v", err)
		}
		if err := resource.RegisterAncestors(gen.Files); err != nil {
			return fmt.Errorf("registering ancestors: %v", err)
		}
		// Query-join filter transpilation resolves resource types across the
		// whole compilation unit.
		filesRegistry := new(protoregistry.Files)
		for _, f := range gen.Files {
			if err := filesRegistry.RegisterFile(f.Desc); err != nil {
				return fmt.Errorf("registering file %s: %v", f.Desc.Path(), err)
			}
		}
		schema.SetFilesRegistry(filesRegistry)

		postgres.ResetState()

		pluginOpts := &plugin.Opts{
			AdditionalGoImportPaths: keyToGoImportPath,
			Files:                   gen.Files,
			Registry:                filesRegistry,
		}
		for _, name := range opts.Plugins {
			generateFunc, ok := pluginToGenerateFunc[name]
			if !ok {
				return fmt.Errorf("unknown plugin %q", name)
			}
			for _, f := range gen.Files {
				if !f.Generate {
					continue
				}
				generatedFilename := fmt.Sprintf("%s_%s.pb.go", f.GeneratedFilenamePrefix, name)
				goImportPath := f.GoImportPath
				if *opts.ImportPath != "" {
					goImportPath = protogen.GoImportPath(*opts.ImportPath)
				}
				packageName := f.GoPackageName
				if *opts.PackageName != "" {
					packageName = protogen.GoPackageName(*opts.PackageName)
				}
				generatedFile := gen.NewGeneratedFile(generatedFilename, goImportPath)
				if err := generateFunc(f, generatedFile, packageName, pluginOpts); err != nil {
					return fmt.Errorf("generating %s for %s: %w", name, f.Desc.Path(), err)
				}
			}
		}

		gen.SupportedFeatures = uint64(pluginpb.CodeGeneratorResponse_FEATURE_PROTO3_OPTIONAL)
		return nil
	})
}
