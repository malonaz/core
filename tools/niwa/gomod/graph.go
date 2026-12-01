package gomod

import (
	"slices"
	"strings"
)

// module is a third-party module and the packages of it the repository builds.
type module struct {
	path string
	// download is the module whose source is downloaded: path, or what replaces it.
	download string
	version  string
	packages []*thirdPartyPackage
}

// thirdPartyPackage is a third-party package across the platforms.
type thirdPartyPackage struct {
	importPath string
	// platformToImports holds, for each platform the package builds on, its third-party imports.
	platformToImports map[platform][]string
}

// resolve groups the third-party packages of each platform's listing, indexed like platforms, into
// their modules. Modules are sorted by path, their packages by import path.
func resolve(rootModule string, platformPackages [][]listedPackage) []*module {
	pathToModule := map[string]*module{}
	importPathToPackage := map[string]*thirdPartyPackage{}
	for i, packages := range platformPackages {
		thirdPartySet := map[string]bool{}
		for _, listed := range packages {
			if isThirdParty(rootModule, listed) {
				thirdPartySet[listed.ImportPath] = true
			}
		}
		for _, listed := range packages {
			if !isThirdParty(rootModule, listed) {
				continue
			}
			pkg, ok := importPathToPackage[listed.ImportPath]
			if !ok {
				pkg = &thirdPartyPackage{importPath: listed.ImportPath, platformToImports: map[platform][]string{}}
				importPathToPackage[listed.ImportPath] = pkg
				owner, ok := pathToModule[listed.Module.Path]
				if !ok {
					owner = newModule(listed.Module)
					pathToModule[owner.path] = owner
				}
				owner.packages = append(owner.packages, pkg)
			}
			var imports []string
			for _, importPath := range listed.Imports {
				if thirdPartySet[importPath] {
					imports = append(imports, importPath)
				}
			}
			pkg.platformToImports[platforms[i]] = imports
		}
	}

	modules := make([]*module, 0, len(pathToModule))
	for _, owner := range pathToModule {
		slices.SortFunc(owner.packages, func(a, b *thirdPartyPackage) int { return strings.Compare(a.importPath, b.importPath) })
		modules = append(modules, owner)
	}
	slices.SortFunc(modules, func(a, b *module) int { return strings.Compare(a.path, b.path) })
	return modules
}

func newModule(listed *listedModule) *module {
	if listed.Replace != nil {
		return &module{path: listed.Path, download: listed.Replace.Path, version: listed.Replace.Version}
	}
	return &module{path: listed.Path, download: listed.Path, version: listed.Version}
}

// isThirdParty reports whether a listed package is built by a third-party go_module: neither the
// standard library, nor the repository's own modules, nor a test's variant of a package.
func isThirdParty(rootModule string, listed listedPackage) bool {
	if listed.Standard || listed.ForTest != "" || listed.Module == nil {
		return false
	}
	return listed.Module.Path != rootModule && !strings.HasPrefix(listed.Module.Path, rootModule+"/")
}

// install is the package's directory within its module, as go_module's install wants it.
func (m *module) install(pkg *thirdPartyPackage) string {
	if pkg.importPath == m.path {
		return "."
	}
	return strings.TrimPrefix(pkg.importPath, m.path+"/")
}

// platforms lists the platforms the package builds on, in platforms' order.
func (p *thirdPartyPackage) platforms() []platform {
	var built []platform
	for _, platform := range platforms {
		if _, ok := p.platformToImports[platform]; ok {
			built = append(built, platform)
		}
	}
	return built
}
