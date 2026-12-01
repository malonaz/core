package gomod

import (
	"slices"
	"strings"

	"github.com/bazelbuild/buildtools/build"
)

// render writes the third-party BUILD file: a config_setting per platform, then each module's
// go_mod_download and a go_module per package. Imports resolves import paths to targets outside the
// file; patches holds each module path's patch targets.
func render(modules []*module, imports map[string]string, patches map[string][]string) []byte {
	file := &build.File{Type: build.TypeBuild}
	for _, platform := range platforms {
		file.Stmt = append(file.Stmt, configSetting(platform))
	}
	for _, module := range modules {
		file.Stmt = append(file.Stmt, goModDownload(module, patches[module.path]))
		for _, pkg := range module.packages {
			file.Stmt = append(file.Stmt, goModule(module, pkg, imports))
		}
	}
	return build.Format(file)
}

func configSetting(platform platform) build.Expr {
	values := &build.DictExpr{List: []*build.KeyValueExpr{
		{Key: str("os"), Value: str(platform.os)},
		{Key: str("cpu"), Value: str(platform.arch)},
	}}
	return call("config_setting", argument("name", str(configName(platform))), argument("values", values))
}

func goModDownload(module *module, patches []string) build.Expr {
	rule := call("go_mod_download",
		argument("name", str(targetName(module.path))),
		argument("_tag", str("download")),
		argument("module", str(module.download)),
		argument("version", str(module.version)),
		argument("visibility", strs("PUBLIC")),
	)
	if len(patches) > 0 {
		rule.List = append(rule.List, argument("patch", strs(patches...)))
	}
	return rule
}

// goModule is the package's go_module, guarded by is_platform when some platforms lack it.
func goModule(module *module, pkg *thirdPartyPackage, imports map[string]string) build.Expr {
	rule := call("go_module",
		argument("name", str(targetName(pkg.importPath))),
		argument("module", str(module.path)),
		argument("download", str(":_"+targetName(module.path)+"#download")),
		argument("install", strs(module.install(pkg))),
		argument("deps", deps(pkg, imports)),
		argument("visibility", strs("PUBLIC")),
	)
	built := pkg.platforms()
	if len(built) == len(platforms) {
		return rule
	}
	var osList, archList []string
	for _, platform := range built {
		osList = append(osList, platform.os)
		archList = append(archList, platform.arch)
	}
	condition := call("is_platform", argument("os", strs(unique(osList)...)), argument("arch", strs(unique(archList)...)))
	return &build.IfStmt{Cond: condition, True: []build.Expr{rule}}
}

// deps lists the imports every platform shares, plus a select of each platform's own.
func deps(pkg *thirdPartyPackage, imports map[string]string) build.Expr {
	label := func(importPath string) string {
		if target, ok := imports[importPath]; ok {
			return target
		}
		return ":" + targetName(importPath)
	}
	common := pkg.platformToImports[platforms[0]]
	for _, platform := range platforms[1:] {
		common = slices.DeleteFunc(slices.Clone(common), func(importPath string) bool {
			return !slices.Contains(pkg.platformToImports[platform], importPath)
		})
	}
	commonList := labels(common, label)

	select_ := &build.DictExpr{}
	hasPlatformDeps := false
	for _, platform := range sortedPlatforms() {
		own := slices.DeleteFunc(slices.Clone(pkg.platformToImports[platform]), func(importPath string) bool {
			return slices.Contains(common, importPath)
		})
		hasPlatformDeps = hasPlatformDeps || len(own) > 0
		select_.List = append(select_.List, &build.KeyValueExpr{Key: str(":" + configName(platform)), Value: labels(own, label)})
	}
	if !hasPlatformDeps {
		return commonList
	}
	select_.List = append(select_.List, &build.KeyValueExpr{Key: str("default"), Value: &build.ListExpr{}})
	selectCall := call("select", select_)
	if len(commonList.List) == 0 {
		return selectCall
	}
	return &build.BinaryExpr{X: commonList, Op: "+", Y: selectCall}
}

// sortedPlatforms orders the platforms by name, as a select's keys are.
func sortedPlatforms() []platform {
	return slices.SortedFunc(slices.Values(platforms), func(a, b platform) int { return strings.Compare(a.String(), b.String()) })
}

func configName(platform platform) string {
	return "__config_" + platform.String()
}

// targetName names a package's or a module's target after its path.
func targetName(path string) string {
	return strings.ReplaceAll(path, "/", "__")
}

func labels(importPaths []string, label func(string) string) *build.ListExpr {
	list := &build.ListExpr{}
	for _, importPath := range importPaths {
		list.List = append(list.List, str(label(importPath)))
	}
	return list
}

func unique(values []string) []string {
	slices.Sort(values)
	return slices.Compact(values)
}

func call(function string, arguments ...build.Expr) *build.CallExpr {
	return &build.CallExpr{X: &build.Ident{Name: function}, List: arguments}
}

func argument(name string, value build.Expr) build.Expr {
	return &build.AssignExpr{LHS: &build.Ident{Name: name}, Op: "=", RHS: value}
}

func str(value string) *build.StringExpr {
	return &build.StringExpr{Value: value}
}

func strs(values ...string) *build.ListExpr {
	list := &build.ListExpr{}
	for _, value := range values {
		list.List = append(list.List, str(value))
	}
	return list
}
