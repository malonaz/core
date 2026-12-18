package analyzers

import (
	"go/ast"
	"strconv"
	"strings"

	"golang.org/x/tools/go/analysis"
)

// CoreLibs flags direct imports of upstream packages replaced by core libraries.
var CoreLibs = &analysis.Analyzer{
	Name: "corelibs",
	Doc:  "forbid direct imports of upstream packages replaced by github.com/malonaz/core libraries",
	Run:  runCoreLibs,
}

type bannedImport struct {
	replacement  string
	exemptPrefix string
}

var importPathToBanned = map[string]bannedImport{
	"google.golang.org/protobuf/encoding/protojson": {
		replacement:  "github.com/malonaz/core/go/pbutil (JSONMarshal/JSONUnmarshal)",
		exemptPrefix: "github.com/malonaz/core/go/pbutil",
	},
	"google.golang.org/grpc/status": {
		replacement:  "github.com/malonaz/core/go/grpc/status (Errorf(...).Err(), FromError, HasCode)",
		exemptPrefix: "github.com/malonaz/core/go/grpc/status",
	},
}

func runCoreLibs(pass *analysis.Pass) (any, error) {
	pkgPath := pass.Pkg.Path()
	for _, file := range pass.Files {
		if ast.IsGenerated(file) {
			continue
		}
		for _, spec := range file.Imports {
			if spec.Name != nil && spec.Name.Name == "_" {
				continue
			}
			importPath, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				continue
			}
			banned, ok := importPathToBanned[importPath]
			if !ok {
				continue
			}
			if isExemptPackage(pkgPath, banned.exemptPrefix) {
				continue
			}
			pass.Reportf(spec.Pos(), "import %s: use %s (core style/go.md)", importPath, banned.replacement)
		}
	}
	return nil, nil
}

func isExemptPackage(pkgPath, prefix string) bool {
	return pkgPath == prefix || strings.HasPrefix(pkgPath, prefix+"/") || strings.HasPrefix(pkgPath, prefix+"_test")
}
