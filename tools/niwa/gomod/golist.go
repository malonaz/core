package gomod

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"

	"golang.org/x/sync/errgroup"

	"github.com/malonaz/core/tools/niwa/repo"
)

// platform is an OS and architecture the third-party rules build for.
type platform struct {
	os   string
	arch string
}

func (p platform) String() string {
	return p.os + "_" + p.arch
}

// platforms are the platforms a third-party rule selects between, in their config_settings' order.
var platforms = []platform{{"linux", "amd64"}, {"darwin", "amd64"}, {"linux", "arm64"}, {"darwin", "arm64"}}

// listedPackage is what go list reports of a package.
type listedPackage struct {
	ImportPath string
	ForTest    string
	Standard   bool
	Module     *listedModule
	Imports    []string
}

type listedModule struct {
	Path    string
	Version string
	Replace *listedModule
}

// listFields are the only fields go list computes: the rest is slow and unused.
const listFields = "-json=ImportPath,ForTest,Standard,Module,Imports"

// list lists the repository's packages and everything they and their tests import, once per
// platform, indexed like platforms.
func list(ctx context.Context, r *repo.Repo) ([][]listedPackage, error) {
	platformPackages := make([][]listedPackage, len(platforms))
	eg, ctxEg := errgroup.WithContext(ctx)
	for i, platform := range platforms {
		eg.Go(func() error {
			// Cross-listing disables cgo by default, which would drop cgo files and their imports.
			env := []string{"GOOS=" + platform.os, "GOARCH=" + platform.arch, "CGO_ENABLED=1"}
			output, err := r.GoEnv(ctxEg, env, "list", "-e", "-deps", "-test", listFields, r.Module+"/...")
			if err != nil {
				return err
			}
			platformPackages[i], err = decode(output)
			return err
		})
	}
	return platformPackages, eg.Wait()
}

// decode decodes go list's stream of JSON packages.
func decode(output []byte) ([]listedPackage, error) {
	var packages []listedPackage
	decoder := json.NewDecoder(bytes.NewReader(output))
	for {
		var listed listedPackage
		if err := decoder.Decode(&listed); errors.Is(err, io.EOF) {
			return packages, nil
		} else if err != nil {
			return nil, err
		}
		packages = append(packages, listed)
	}
}
