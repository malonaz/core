package gomod

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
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
