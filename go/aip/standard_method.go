package aip

import (
	"strings"
)

// StandardMethodType is the kind of a standard method, e.g. Create or Export.
type StandardMethodType string

const (
	StandardMethodTypeUnspecified StandardMethodType = ""
	StandardMethodTypeCreate      StandardMethodType = "Create"
	StandardMethodTypeBatchCreate StandardMethodType = "BatchCreate"
	StandardMethodTypeGet         StandardMethodType = "Get"
	StandardMethodTypeBatchGet    StandardMethodType = "BatchGet"
	StandardMethodTypeUpdate      StandardMethodType = "Update"
	StandardMethodTypeDelete      StandardMethodType = "Delete"
	StandardMethodTypeUndelete    StandardMethodType = "Undelete"
	StandardMethodTypeList        StandardMethodType = "List"
	StandardMethodTypeSearch      StandardMethodType = "Search"
	StandardMethodTypeImport      StandardMethodType = "Import"
	StandardMethodTypeExport      StandardMethodType = "Export"
)

// standardMethodTypeToPlural maps every standard method type to whether its name uses the plural.
var standardMethodTypeToPlural = map[StandardMethodType]bool{
	StandardMethodTypeCreate:      false,
	StandardMethodTypeBatchCreate: true,
	StandardMethodTypeGet:         false,
	StandardMethodTypeBatchGet:    true,
	StandardMethodTypeUpdate:      false,
	StandardMethodTypeDelete:      false,
	StandardMethodTypeUndelete:    false,
	StandardMethodTypeList:        true,
	StandardMethodTypeSearch:      true,
	StandardMethodTypeImport:      true,
	StandardMethodTypeExport:      true,
}

// ParseStandardMethodType returns the type of a standard method from its proto name and its
// resource's singular and plural, or StandardMethodTypeUnspecified if it matches none.
// AIP names a standard method its type then its resource's singular or plural, capitalized
// (GetBookShelf, GetS3Bucket): only the case of the resource's name differs.
func ParseStandardMethodType(methodName, singular, plural string) StandardMethodType {
	for standardMethodType, isPlural := range standardMethodTypeToPlural {
		resourceName := singular
		if isPlural {
			resourceName = plural
		}
		if strings.EqualFold(methodName, string(standardMethodType)+resourceName) {
			return standardMethodType
		}
	}
	return StandardMethodTypeUnspecified
}
