package buildfile

import (
	"fmt"
	"strings"

	"github.com/bazelbuild/buildtools/build"
)

// singleFileGenerators are the rule kinds generating one Go file, named as the rule.
var singleFileGenerators = map[string]bool{
	"go_copy":          true,
	"go_template":      true,
	"onyx_main_src":    true,
	"onyx_service_src": true,
}

// generator is a rule generating Go code.
type generator struct {
	files []string
	// optional is set when the rule generates only some of its files: a protoc plugin generates a
	// file only for the protos it applies to.
	optional bool
}

// generators maps each rule of p generating Go code to what it generates.
func generators(p *pkg, dirToPkg map[string]*pkg) (map[string]generator, error) {
	ruleToGenerator := map[string]generator{}
	if p.file == nil {
		return ruleToGenerator, nil
	}
	for _, rule := range rules(p.file) {
		switch kind := rule.Kind(); {
		case singleFileGenerators[kind]:
			ruleToGenerator[rule.Name()] = generator{files: []string{rule.Name()}}
		case kind == "onyx_manifest":
			// The macro generates its binary's main through a hidden rule named as the file.
			if binary := rule.AttrString("binary"); binary != "" {
				file := binary + "_main.go"
				ruleToGenerator[file] = generator{files: []string{file}}
			}
		case kind == "go_protoc_gen_core":
			files, err := protocGenCoreFiles(p, rule, dirToPkg)
			if err != nil {
				return nil, fmt.Errorf("%s: %s: %w", p.buildFile, rule.Name(), err)
			}
			ruleToGenerator[rule.Name()] = generator{files: files, optional: true}
		}
	}
	return ruleToGenerator, nil
}

// protocGenCoreFiles lists the files a go_protoc_gen_core rule generates: one per proto it compiles.
func protocGenCoreFiles(p *pkg, rule *build.Rule, dirToPkg map[string]*pkg) ([]string, error) {
	suffix := "_" + rule.AttrString("plugin") + ".pb.go"
	var files []string
	for _, src := range rule.AttrStrings("srcs") {
		protos, err := protos(p, src, dirToPkg)
		if err != nil {
			return nil, err
		}
		for _, proto := range protos {
			files = append(files, strings.TrimSuffix(proto, ".proto")+suffix)
		}
	}
	return files, nil
}

// protos lists the proto files a src names: itself, or the srcs of the rule it labels.
func protos(p *pkg, src string, dirToPkg map[string]*pkg) ([]string, error) {
	target, ok := parseLabel(src, p.dir)
	if !ok {
		return []string{src}, nil
	}
	if labelPkg, ok := dirToPkg[target.pkg]; ok && labelPkg.file != nil {
		if rule := findRule(labelPkg.file, target.name); rule != nil {
			var protos []string
			for _, file := range rule.AttrStrings("srcs") {
				if strings.HasSuffix(file, ".proto") {
					protos = append(protos, file)
				}
			}
			return protos, nil
		}
	}
	return nil, fmt.Errorf("no rule %s lists the protos it compiles", src)
}
