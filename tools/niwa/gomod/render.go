package gomod

import (
	"path"
	"slices"
	"strings"

	"github.com/bazelbuild/buildtools/build"

	"github.com/malonaz/core/tools/niwa/config"
)

// render writes the third-party BUILD file: a config_setting per platform, then each module's
// go_mod_download and a go_module per package. Modules in goConfig.SubrepoModules are skipped
// because they are built by their Please subrepo. When goConfig.HostRedirectConfig is set, targets
// in redirectedSet (or every target when redirectedSet is nil) are wrapped so a host repo can
// redirect them to its own third-party package, while non-redirected targets (and their module
// downloads) are emitted unconditionally so subrepo tools stay self-contained.
func render(modules []*module, goConfig config.Go, redirectedSet map[string]bool) []byte {
	var configStatements []build.Expr
	for _, platform := range platforms {
		configStatements = append(configStatements, configSetting(platform))
	}
	if goConfig.HostRedirectConfig == "" {
		statements := configStatements
		for _, module := range modules {
			if _, ok := goConfig.SubrepoModules[module.path]; ok {
				continue
			}
			statements = append(statements, goModDownload(module, goConfig.Patches[module.path]))
			for _, pkg := range module.packages {
				statements = append(statements, goModule(module, pkg, goConfig.Imports, goConfig.SubrepoModules))
			}
		}
		return build.Format(&build.File{Type: build.TypeBuild, Stmt: statements})
	}

	isRedirected := func(importPath string) bool {
		return redirectedSet == nil || redirectedSet[importPath]
	}

	var alwaysModuleStatements []build.Expr
	var fallbackStatements []build.Expr
	var downloadNames, targetNames []string
	for _, module := range modules {
		if _, ok := goConfig.SubrepoModules[module.path]; ok {
			continue
		}
		hasLocalPackage := false
		for _, pkg := range module.packages {
			if !isRedirected(pkg.importPath) {
				hasLocalPackage = true
				break
			}
		}
		downloadRule := goModDownload(module, goConfig.Patches[module.path])
		if hasLocalPackage {
			alwaysModuleStatements = append(alwaysModuleStatements, downloadRule)
		} else {
			downloadNames = append(downloadNames, targetName(module.path))
			fallbackStatements = append(fallbackStatements, downloadRule)
		}
		for _, pkg := range module.packages {
			rule := goModule(module, pkg, goConfig.Imports, goConfig.SubrepoModules)
			if isRedirected(pkg.importPath) {
				targetNames = append(targetNames, targetName(pkg.importPath))
				fallbackStatements = append(fallbackStatements, rule)
			} else {
				alwaysModuleStatements = append(alwaysModuleStatements, rule)
			}
		}
	}

	var statements []build.Expr
	switch {
	case len(alwaysModuleStatements) == 0:
		statements = []build.Expr{hostRedirect(goConfig.HostRedirectConfig, unique(downloadNames), unique(targetNames), append(configStatements, fallbackStatements...))}
	case len(downloadNames) == 0 && len(targetNames) == 0:
		statements = append(configStatements, alwaysModuleStatements...)
	default:
		statements = append(configStatements, alwaysModuleStatements...)
		statements = append(statements, hostRedirect(goConfig.HostRedirectConfig, unique(downloadNames), unique(targetNames), fallbackStatements))
	}
	return build.Format(&build.File{Type: build.TypeBuild, Stmt: statements})
}

func hostRedirect(configKey string, downloadNames, targetNames []string, fallback []build.Expr) build.Expr {
	var trueStatements []build.Expr
	if len(downloadNames) > 0 {
		modIdent := &build.Ident{Name: "_mod"}
		downloadNameExpr := &build.BinaryExpr{
			X: &build.BinaryExpr{
				X:  str("_"),
				Op: "+",
				Y:  modIdent,
			},
			Op: "+",
			Y:  str("#download"),
		}
		downloadSrcExpr := &build.BinaryExpr{
			X: &build.BinaryExpr{
				X: &build.BinaryExpr{
					X:  str("@//"),
					Op: "+",
					Y:  configExpr(configKey),
				},
				Op: "+",
				Y:  str(":"),
			},
			Op: "+",
			Y:  downloadNameExpr,
		}
		downloadRule := call("filegroup",
			argument("name", downloadNameExpr),
			argument("srcs", &build.ListExpr{List: []build.Expr{downloadSrcExpr}}),
			argument("visibility", strs("PUBLIC")),
		)
		downloadList := strs(downloadNames...)
		downloadList.ForceMultiLine = true
		trueStatements = append(trueStatements, &build.ForStmt{
			Vars: modIdent,
			X:    downloadList,
			Body: []build.Expr{downloadRule},
		})
	}

	if len(targetNames) > 0 {
		nameIdent := &build.Ident{Name: "_name"}
		depExpr := &build.BinaryExpr{
			X: &build.BinaryExpr{
				X: &build.BinaryExpr{
					X:  str("@//"),
					Op: "+",
					Y:  configExpr(configKey),
				},
				Op: "+",
				Y:  str(":"),
			},
			Op: "+",
			Y:  nameIdent,
		}
		redirectRule := call("filegroup",
			argument("name", nameIdent),
			argument("exported_deps", &build.ListExpr{List: []build.Expr{depExpr}}),
			argument("visibility", strs("PUBLIC")),
		)
		targetList := strs(targetNames...)
		targetList.ForceMultiLine = true
		trueStatements = append(trueStatements, &build.ForStmt{
			Vars: nameIdent,
			X:    targetList,
			Body: []build.Expr{redirectRule},
		})
	}

	return &build.IfStmt{
		Cond:  configExpr(configKey),
		True:  trueStatements,
		False: fallback,
	}
}

func configExpr(configKey string) build.Expr {
	var expr build.Expr = &build.Ident{Name: "CONFIG"}
	for _, part := range strings.Split(configKey, ".") {
		expr = &build.DotExpr{X: expr, Name: part}
	}
	return expr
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
func goModule(module *module, pkg *thirdPartyPackage, imports, subrepoModules map[string]string) build.Expr {
	rule := call("go_module",
		argument("name", str(targetName(pkg.importPath))),
		argument("module", str(module.path)),
		argument("download", str(":_"+targetName(module.path)+"#download")),
		argument("install", strs(module.install(pkg))),
		argument("deps", deps(pkg, imports, subrepoModules)),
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
func deps(pkg *thirdPartyPackage, imports, subrepoModules map[string]string) build.Expr {
	label := func(importPath string) string {
		if target, ok := imports[importPath]; ok {
			return target
		}
		if target, ok := subrepoTarget(importPath, subrepoModules); ok {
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

func subrepoTarget(importPath string, subrepoModules map[string]string) (string, bool) {
	longest := ""
	for modPath := range subrepoModules {
		if len(modPath) > len(longest) && (importPath == modPath || strings.HasPrefix(importPath, modPath+"/")) {
			longest = modPath
		}
	}
	if longest == "" {
		return "", false
	}
	subrepo := subrepoModules[longest]
	relDir := strings.TrimPrefix(strings.TrimPrefix(importPath, longest), "/")
	if relDir == "" {
		return "///" + subrepo + "//:" + path.Base(longest), true
	}
	return "///" + subrepo + "//" + relDir, true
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
