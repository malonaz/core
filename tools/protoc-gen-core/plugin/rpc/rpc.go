package rpc

import (
	"errors"
	"fmt"
	"strings"

	"github.com/huandu/xstrings"
	"google.golang.org/protobuf/compiler/protogen"

	codegennatspb "github.com/malonaz/core/genproto/codegen/nats/v1"
	natspb "github.com/malonaz/core/genproto/nats/v1"
	"github.com/malonaz/core/go/pbutil"
	"github.com/malonaz/core/tools/protoc-gen-core/goident"
	"github.com/malonaz/core/tools/protoc-gen-core/plugin"
	"github.com/malonaz/core/tools/protoc-gen-core/plugin/nats"
	"github.com/malonaz/core/tools/protoc-gen-core/resource"
	"github.com/malonaz/core/tools/protoc-gen-core/schema"
)

var (
	contextPkg      = protogen.GoImportPath("context")
	fmtPkg          = protogen.GoImportPath("fmt")
	errorsPkg       = protogen.GoImportPath("errors")
	timePkg         = protogen.GoImportPath("time")
	statusPkg       = protogen.GoImportPath("github.com/malonaz/core/go/grpc/status")
	codesPkg        = protogen.GoImportPath("google.golang.org/grpc/codes")
	metadataPkg     = protogen.GoImportPath("google.golang.org/grpc/metadata")
	protoPkg        = protogen.GoImportPath("google.golang.org/protobuf/proto")
	timestamppbPkg  = protogen.GoImportPath("google.golang.org/protobuf/types/known/timestamppb")
	emptypbPkg      = protogen.GoImportPath("google.golang.org/protobuf/types/known/emptypb")
	protovalidate   = protogen.GoImportPath("buf.build/go/protovalidate")
	resourcenamePkg = protogen.GoImportPath("go.einride.tech/aip/resourcename")
	aipPkg          = protogen.GoImportPath("github.com/malonaz/core/go/aip")
	aipGenPkg       = protogen.GoImportPath("github.com/malonaz/core/genproto/aip/v1")
	uuidPkg         = protogen.GoImportPath("github.com/malonaz/core/go/uuid")
	pbutilPkg       = protogen.GoImportPath("github.com/malonaz/core/go/pbutil")
	natsPkg         = protogen.GoImportPath("github.com/malonaz/core/go/nats")
	natsGenPkg      = protogen.GoImportPath("github.com/malonaz/core/genproto/nats/v1")
	natsCodegenPkg  = protogen.GoImportPath("github.com/malonaz/core/genproto/codegen/nats/v1")
	celPkg          = protogen.GoImportPath("github.com/google/cel-go/cel")
	celExtPkg       = protogen.GoImportPath("github.com/google/cel-go/ext")
)

// serviceInfo holds the collected info for a single service.
type serviceInfo struct {
	service       *protogen.Service
	resources     []*resource.ParsedResource
	natsStream    bool
	natsResources map[string]bool // resource types that require nats client
	// Methods returning google.longrunning.Operation, in declaration order.
	lroMethods []*longrunningMethod
	// outbox is true when the service journals any of its events, and so runs
	// the poller of its database's journal.
	outbox bool
}

// longrunning reports whether the service has long-running methods, which give
// its server a scheduler client and a runner.
func (si *serviceInfo) longrunning() bool { return len(si.lroMethods) > 0 }

// methodInfo holds the collected info for a single RPC method.
type methodInfo struct {
	method        *protogen.Method
	rpc           *resource.RPC
	natsEventOpts *codegennatspb.EventOptions
}

func Generate(file *protogen.File, g *protogen.GeneratedFile, packageName protogen.GoPackageName, opts *plugin.Opts) error {
	modelImportPath := opts.AdditionalGoImportPaths["model"]

	gen := &generator{g: g, modelImportPath: modelImportPath, file: file, files: opts.Files}
	// Force context import.
	_ = gen.ident(contextPkg, "Context")

	// Phase 1: Scan services and methods.
	var services []*serviceInfo
	type methodEntry struct {
		si *serviceInfo
		mi *methodInfo
	}
	var allMethods []methodEntry

	for _, svc := range file.Services {
		si := &serviceInfo{
			service:       svc,
			natsResources: map[string]bool{},
		}
		streamOptionsList, err := pbutil.GetExtension[[]*natspb.StreamOptions](svc.Desc.Options(), codegennatspb.E_Stream)
		if err != nil && !errors.Is(err, pbutil.ErrExtensionNotFound) {
			return fmt.Errorf("getting stream extension for %s: %w", svc.GoName, err)
		}
		si.natsStream = len(streamOptionsList) > 0

		resourceSet := map[string]bool{}
		for _, method := range svc.Methods {
			lro, err := parseLongrunningMethod(method)
			if err != nil {
				return err
			}
			if lro != nil {
				si.lroMethods = append(si.lroMethods, lro)
			}
			rpc, err := resource.ParseRPC(method)
			if err != nil {
				return fmt.Errorf("parsing rpc %s: %w", method.GoName, err)
			}
			if rpc == nil {
				continue
			}
			pr := rpc.ParsedResource

			natsEventOpts, err := getNatsEventOpts(rpc.Message)
			if err != nil {
				return err
			}
			if natsEventOpts != nil {
				if !si.natsStream {
					return fmt.Errorf("resource %s has nats event annotation but service %s defines no such stream", pr.Desc.Type, svc.GoName)
				}
				si.natsResources[pr.Desc.Type] = true
				si.outbox = si.outbox || natsEventOpts.GetOutbox()
			}

			if !resourceSet[pr.Desc.Singular] {
				resourceSet[pr.Desc.Singular] = true
				si.resources = append(si.resources, pr)
			}

			mi := &methodInfo{method: method, rpc: rpc, natsEventOpts: natsEventOpts}
			switch {
			case lro == nil:
			case rpc.Import:
				if lro.imp, err = parseImportMethod(lro, mi); err != nil {
					return err
				}
			case rpc.Export:
				if lro.exp, err = parseExportMethod(gen, lro, mi); err != nil {
					return err
				}
			default:
				return fmt.Errorf("%s: only Import{Plural} and Export{Plural} may be both a standard method and long-running", method.GoName)
			}
			allMethods = append(allMethods, methodEntry{si: si, mi: mi})
		}
		if err := requireUndelete(si); err != nil {
			return err
		}
		if len(si.resources) > 0 || si.longrunning() {
			services = append(services, si)
		}
	}

	if len(services) == 0 {
		g.Skip()
		return nil
	}

	g.P("// Code generated by protoc-gen-api. DO NOT EDIT.")
	g.P("// source: ", file.Desc.Path())
	g.P("package ", packageName)
	g.P()

	// Phase 2: Generate service-level code.
	for _, si := range services {
		gen.generateServiceLevel(si)
		if si.longrunning() {
			if err := gen.generateLongrunningServiceLevel(si); err != nil {
				return err
			}
		}
	}

	// Phase 3: Generate per-resource interfaces, server structs, and per-method implementations.
	generatedResources := map[string]bool{}
	for _, entry := range allMethods {
		si := entry.si
		mi := entry.mi
		pr := mi.rpc.ParsedResource

		if !generatedResources[pr.Desc.Singular] {
			generatedResources[pr.Desc.Singular] = true
			if err := gen.generateResourceLevel(si, mi); err != nil {
				return err
			}
		}

		if err := gen.generateMethod(si, mi); err != nil {
			return fmt.Errorf("generating %s: %w", mi.method.GoName, err)
		}
	}

	// Phase 4: Generate the long-running handlers, and the imports and exports they run.
	for _, si := range services {
		for _, lro := range si.lroMethods {
			if err := gen.generateLongrunning(si, lro); err != nil {
				return fmt.Errorf("generating %s: %w", lro.method.GoName, err)
			}
			if lro.exp != nil {
				mc, err := gen.newMethodCtx(si, lro.exp.mi)
				if err != nil {
					return err
				}
				if err := mc.generateExport(lro.exp); err != nil {
					return fmt.Errorf("generating %s: %w", lro.method.GoName, err)
				}
				continue
			}
			if lro.imp == nil {
				continue
			}
			response, err := gen.responseMessage(lro)
			if err != nil {
				return err
			}
			if err := lro.imp.parseResponse(response); err != nil {
				return err
			}
			mc, err := gen.newMethodCtx(si, lro.imp.mi)
			if err != nil {
				return err
			}
			if err := mc.generateImport(lro.imp); err != nil {
				return fmt.Errorf("generating %s: %w", lro.method.GoName, err)
			}
		}
	}

	return nil
}

type generator struct {
	g               *protogen.GeneratedFile
	modelImportPath protogen.GoImportPath
	file            *protogen.File
	// Every file of the compilation unit, for cross-file message lookups.
	files []*protogen.File
}

func (gen *generator) ident(path protogen.GoImportPath, name string) string {
	return gen.g.QualifiedGoIdent(protogen.GoIdent{GoName: name, GoImportPath: path})
}

func (gen *generator) modelIdent(name string) string {
	return gen.ident(gen.modelImportPath, name)
}

func (gen *generator) fileIdent(name string) string {
	return gen.g.QualifiedGoIdent(gen.file.GoImportPath.Ident(name))
}

func (gen *generator) qgi(ident protogen.GoIdent) string {
	return gen.g.QualifiedGoIdent(ident)
}

func (gen *generator) resourcePkgIdent(msg *protogen.Message, name string) string {
	return gen.g.QualifiedGoIdent(msg.GoIdent.GoImportPath.Ident(name))
}

// generateServiceLevel emits the combined store interface, server struct, constructor, and Start method.
func (gen *generator) generateServiceLevel(si *serviceInfo) {
	g := gen.g
	svcName := si.service.GoName
	svcNameUntitled := goident.Var(svcName)

	// Combined store interface.
	g.P(fmt.Sprintf("type %sStore interface {", svcNameUntitled))
	for _, pr := range si.resources {
		g.P(fmt.Sprintf("  %s_%sStore", svcNameUntitled, pr.SingularGoName()))
	}
	gen.generateOutboxStoreInterface(si)
	g.P("}")
	g.P()

	// Server struct.
	g.P(fmt.Sprintf("type %sServer struct {", svcName))
	if si.natsStream {
		g.P(fmt.Sprintf("  natsClient *%s", gen.ident(natsPkg, "Client")))
	}
	if si.longrunning() {
		g.P(fmt.Sprintf("  schedulerServiceClient %s", gen.ident(schedulerGenPkg, "SchedulerServiceClient")))
		g.P(fmt.Sprintf("  runner %s", runnerGoName(si)))
	}
	if si.outbox {
		g.P(fmt.Sprintf("  outboxPoller *%s", gen.ident(outboxPkg, "Poller")))
	}
	for _, pr := range si.resources {
		g.P(fmt.Sprintf("  *%s_%sServer", svcNameUntitled, pr.SingularGoName()))
	}
	g.P("}")
	g.P()

	// Constructor.
	params := fmt.Sprintf("store %sStore", svcNameUntitled)
	if si.natsStream {
		params += fmt.Sprintf(", natsClient *%s", gen.ident(natsPkg, "Client"))
	}
	if si.longrunning() {
		params += fmt.Sprintf(", schedulerServiceClient %s, runner %s", gen.ident(schedulerGenPkg, "SchedulerServiceClient"), runnerGoName(si))
	}
	g.P(fmt.Sprintf("func New%sServer(%s) *%sServer {", svcName, params, svcName))
	g.P(fmt.Sprintf("  return &%sServer{", svcName))
	if si.natsStream {
		g.P("    natsClient: natsClient,")
	}
	if si.longrunning() {
		g.P("    schedulerServiceClient: schedulerServiceClient,")
		g.P("    runner: runner,")
	}
	if si.outbox {
		gen.generateOutboxPoller(si)
	}
	for _, pr := range si.resources {
		natsArg := ""
		if si.natsResources[pr.Desc.Type] {
			natsArg = ", natsClient"
		}
		g.P(fmt.Sprintf("    %s_%sServer: new%s_%sServer(store%s),",
			svcNameUntitled, pr.SingularGoName(),
			svcName, pr.SingularGoName(), natsArg))
	}
	g.P("  }")
	g.P("}")
	g.P()

	// Start method.
	g.P(fmt.Sprintf("func (s *%sServer) Start(ctx %s) error {", svcName, gen.ident(contextPkg, "Context")))
	if si.natsStream {
		g.P(fmt.Sprintf("  streamOptionsList, err := %s[[]*%s](%s.ServiceName, %s)",
			gen.ident(pbutilPkg, "GetServiceOption"),
			gen.ident(natsGenPkg, "StreamOptions"),
			gen.qgi(gen.file.GoImportPath.Ident(svcName+"_ServiceDesc")),
			gen.ident(natsCodegenPkg, "E_Stream")))
		g.P("  if err != nil {")
		g.P(fmt.Sprintf("    return %s(\"getting stream options: %%w\", err)", gen.ident(fmtPkg, "Errorf")))
		g.P("  }")
		g.P("  for _, streamOptions := range streamOptionsList {")
		g.P(fmt.Sprintf("    if _, err := s.natsClient.CreateOrUpdateStream(ctx, %s(streamOptions)); err != nil {",
			gen.ident(natsPkg, "NewStream")))
		g.P(fmt.Sprintf("      return %s(\"creating stream %%q: %%w\", streamOptions.GetName(), err)",
			gen.ident(fmtPkg, "Errorf")))
		g.P("    }")
		g.P("  }")
	}
	if si.outbox {
		g.P("  s.outboxPoller.Start(ctx)")
	}
	g.P("  return nil")
	g.P("}")
	g.P()

	gen.generateClose(si)
}

// generateResourceLevel emits the per-resource store interface, server struct, and constructor.
func (gen *generator) generateResourceLevel(si *serviceInfo, mi *methodInfo) error {
	mc, err := gen.newMethodCtx(si, mi)
	if err != nil {
		return err
	}

	g := gen.g
	pr := mc.pr
	svcName := xstrings.ToPascalCase(si.service.GoName)
	svcNameUntitled := goident.Var(si.service.GoName)
	resourceGoName := pr.SingularGoName()
	storeIface := fmt.Sprintf("%s_%sStore", svcNameUntitled, resourceGoName)
	serverNameUntitled := fmt.Sprintf("%s_%sServer", svcNameUntitled, resourceGoName)
	serverName := fmt.Sprintf("%s_%sServer", svcName, resourceGoName)
	goTypeQgi := gen.modelIdent(mi.rpc.Message.GoIdent.GoName)

	createRequest, err := createRequestMessage(si, pr)
	if err != nil {
		return err
	}

	// Store interface.
	g.P(fmt.Sprintf("type %s interface {", storeIface))

	// BatchInsert: Create is a single-element batch. A singleton is inserted by
	// its parent's BatchInsert and has no insert of its own.
	if !mc.singleton {
		insertSig := fmt.Sprintf("  BatchInsert%s(ctx %s, requestIDs []string, %s []*%s",
			pr.PluralGoName(), gen.ident(contextPkg, "Context"), goident.Var(pr.PluralGoName()), goTypeQgi)
		for _, child := range mc.singletonChildren {
			insertSig += fmt.Sprintf(", %s []*%s", goident.Var(child.Resource.PluralGoName()), gen.modelIdent(child.Message.GoIdent.GoName))
		}
		insertSig += mc.journalParam()
		insertSig += fmt.Sprintf(") ([]*%s, error)", goTypeQgi)
		g.P(insertSig)
	}

	// Update: a lazy singleton has no row until its first update upserts it.
	updateSig := fmt.Sprintf("  Update%s(ctx %s, %s *%s, updateClause string, columns []string",
		resourceGoName, gen.ident(contextPkg, "Context"), goident.Var(resourceGoName), goTypeQgi)
	if mc.lazy {
		updateSig = fmt.Sprintf("  Upsert%s(ctx %s, %s *%s, columns []string",
			resourceGoName, gen.ident(contextPkg, "Context"), goident.Var(resourceGoName), goTypeQgi)
	}
	if mc.hasEtag {
		updateSig += ", etag string"
	}
	updateSig += mc.journalParam()
	updateSig += fmt.Sprintf(") (*%s, error)", goTypeQgi)
	g.P(updateSig)

	// Delete (only for non-singletons).
	if !mc.singleton {
		if mc.softDeletable {
			deleteSig := fmt.Sprintf("  SoftDelete%s(ctx %s, %s string",
				resourceGoName, gen.ident(contextPkg, "Context"), mc.idParams())
			if mc.hasEtag {
				deleteSig += ", etag, newEtag string"
			}
			deleteSig += mc.forceParam()
			deleteSig += fmt.Sprintf(", deleteTime %s", gen.ident(timePkg, "Time"))
			deleteSig += mc.journalParam()
			deleteSig += fmt.Sprintf(") (*%s, error)", goTypeQgi)
			g.P(deleteSig)
		} else {
			deleteSig := fmt.Sprintf("  Delete%s(ctx %s, %s string",
				resourceGoName, gen.ident(contextPkg, "Context"), mc.idParams())
			if mc.hasEtag {
				deleteSig += ", etag string"
			}
			deleteSig += mc.forceParam()
			deleteSig += mc.journalParam()
			deleteSig += fmt.Sprintf(") (*%s, error)", goTypeQgi)
			g.P(deleteSig)
		}
	}

	// Undelete (soft-deletable non-singletons only).
	if !mc.singleton && mc.softDeletable {
		undeleteSig := fmt.Sprintf("  Undelete%s(ctx %s, %s string",
			resourceGoName, gen.ident(contextPkg, "Context"), mc.idParams())
		if mc.hasEtag {
			undeleteSig += ", etag, newEtag string"
		}
		undeleteSig += mc.journalParam()
		undeleteSig += fmt.Sprintf(") (*%s, error)", goTypeQgi)
		g.P(undeleteSig)
	}

	// Get
	getColumnsParam := ""
	if mc.views.hasViews() {
		getColumnsParam = ", columns []string"
	}
	g.P(fmt.Sprintf("  Get%s(ctx %s, %s string%s) (*%s, error)",
		resourceGoName, gen.ident(contextPkg, "Context"), mc.idParams(), getColumnsParam, goTypeQgi))

	// Journal, for events about rows that are already committed.
	if mc.outbox {
		g.P(fmt.Sprintf("  Journal() *%s", gen.ident(outboxPkg, "Journal")))
	}

	// BatchGet.
	batchGetSig := fmt.Sprintf("  BatchGet%s(ctx %s", pr.PluralGoName(), gen.ident(contextPkg, "Context"))
	for _, varName := range mc.varNames() {
		batchGetSig += fmt.Sprintf(", %sIds []string", varName)
	}
	if mc.views.hasViews() {
		batchGetSig += ", columns []string"
	}
	batchGetSig += fmt.Sprintf(") ([]*%s, error)", goTypeQgi)
	g.P(batchGetSig)

	// List
	listSig := fmt.Sprintf("  List%s(ctx %s, ", pr.PluralGoName(), gen.ident(contextPkg, "Context"))
	if parentIDNames := mc.parentIDNames(); len(parentIDNames) > 0 {
		listSig += strings.Join(parentIDNames, ", ") + " string, "
	}
	if mc.softDeletable {
		listSig += "showDeleted bool, "
	}
	listSig += "whereClause, orderByClause, paginationClause string, "
	if mc.pagesBeforeJoins {
		listSig += "readsJoinedFields bool, "
	}
	listSig += fmt.Sprintf("dbColumns []string, whereParams ...any) ([]*%s, error)", goTypeQgi)
	g.P(listSig)

	// Search (only when the service declares a Search RPC for this resource).
	hasSearch := false
	for _, method := range si.service.Methods {
		rpc, err := resource.ParseRPC(method)
		if err != nil {
			return fmt.Errorf("parsing rpc %s: %w", method.GoName, err)
		}
		if rpc != nil && rpc.Search && rpc.ParsedResource.Desc.Singular == pr.Desc.Singular {
			hasSearch = true
			break
		}
	}
	if hasSearch {
		searchDoc, err := schema.SearchDocument(mi.rpc.Message)
		if err != nil {
			return err
		}
		searchReturns := fmt.Sprintf("([]*%s, error)", goTypeQgi)
		if searchDoc != nil && len(searchDoc.SnippetFields) > 0 {
			searchReturns = fmt.Sprintf("([]*%s, []map[string]string, error)", goTypeQgi)
		}
		searchSig := fmt.Sprintf("  Search%s(ctx %s, ", pr.PluralGoName(), gen.ident(contextPkg, "Context"))
		if parentIDNames := mc.parentIDNames(); len(parentIDNames) > 0 {
			searchSig += strings.Join(parentIDNames, ", ") + " string, "
		}
		if mc.softDeletable {
			searchSig += "showDeleted bool, "
		}
		if searchDoc != nil && len(searchDoc.SnippetFields) > 0 {
			// Snippets are computed per request only when asked for.
			searchSig += "includeSnippets bool, "
		}
		searchSig += fmt.Sprintf("tsQuery, whereClause, paginationClause string, dbColumns []string, whereParams ...any) %s", searchReturns)
		g.P(searchSig)
	}

	g.P("}")
	g.P()

	// Server struct.
	g.P(fmt.Sprintf("type %s struct {", serverNameUntitled))
	g.P(fmt.Sprintf("  store %s", storeIface))
	if mi.natsEventOpts != nil {
		g.P(fmt.Sprintf("  natsClient *%s", gen.ident(natsPkg, "Client")))
	}
	g.P("}")
	g.P()

	// Constructor.
	constructorNats := ""
	if mi.natsEventOpts != nil {
		constructorNats = fmt.Sprintf(", natsClient *%s", gen.ident(natsPkg, "Client"))
	}
	g.P(fmt.Sprintf("func new%s(store %s%s) *%s {",
		serverName, storeIface, constructorNats, serverNameUntitled))
	g.P(fmt.Sprintf("  return &%s{", serverNameUntitled))
	g.P("    store: store,")
	if mi.natsEventOpts != nil {
		g.P("    natsClient: natsClient,")
	}
	g.P("  }")
	g.P("}")
	g.P()

	mc.generateOutboxResourceLevel()
	mc.generateViewHelpers()

	if mc.lazy {
		mc.generateDefault()
	}
	if createRequest != nil {
		return mc.generatePrepareCreate(gen.qgi(createRequest.GoIdent))
	}
	return nil
}

// requireUndelete enforces AIP-164: a service that soft-deletes a resource must
// also let callers recover it, and only soft-deleted resources can be undeleted.
func requireUndelete(si *serviceInfo) error {
	type lifecycle struct {
		pr               *resource.ParsedResource
		delete, undelete bool
	}
	byType := map[string]*lifecycle{}
	for _, method := range si.service.Methods {
		rpc, err := resource.ParseRPC(method)
		if err != nil {
			return fmt.Errorf("parsing rpc %s: %w", method.GoName, err)
		}
		if rpc == nil || !(rpc.Delete || rpc.Undelete) {
			continue
		}
		if rpc.Undelete && rpc.Message.Desc.Fields().ByName("delete_time") == nil {
			return fmt.Errorf("%s is not soft-deletable (no delete_time field): %s must not be declared (AIP-164)", rpc.ParsedResource.Desc.Type, method.GoName)
		}
		if rpc.Undelete && method.Output.Desc.FullName() != rpc.Message.Desc.FullName() {
			return fmt.Errorf("%s must return %s (AIP-164)", method.GoName, rpc.Message.Desc.FullName())
		}
		// Hard-deletable resources have nothing to recover.
		if rpc.Delete && rpc.Message.Desc.Fields().ByName("delete_time") == nil {
			continue
		}
		l := byType[rpc.ParsedResource.Desc.Type]
		if l == nil {
			l = &lifecycle{pr: rpc.ParsedResource}
			byType[rpc.ParsedResource.Desc.Type] = l
		}
		l.delete = l.delete || rpc.Delete
		l.undelete = l.undelete || rpc.Undelete
	}
	for _, l := range byType {
		if l.delete && !l.undelete {
			return fmt.Errorf("%s is soft-deletable: %s must also declare Undelete%s (AIP-164)",
				l.pr.Desc.Type, si.service.GoName, l.pr.SingularGoName())
		}
	}
	return nil
}

// createRequestMessage returns the resource's Create request message, taken
// from Create{X} or, failing that, from BatchCreate{Plural}.requests. Nil when
// the service creates the resource through neither. Creates must carry a
// request_id: idempotent replay (AIP-155) and ALREADY_EXISTS on collision
// (AIP-133) are both keyed on it.
func createRequestMessage(si *serviceInfo, pr *resource.ParsedResource) (*protogen.Message, error) {
	var createRequest *protogen.Message
	var batchCreate *protogen.Method
	for _, method := range si.service.Methods {
		rpc, err := resource.ParseRPC(method)
		if err != nil {
			return nil, fmt.Errorf("parsing rpc %s: %w", method.GoName, err)
		}
		if rpc == nil || rpc.ParsedResource.Desc.Singular != pr.Desc.Singular {
			continue
		}
		if rpc.Create {
			createRequest = method.Input
			break
		}
		if rpc.BatchCreate {
			batchCreate = method
		}
	}
	if createRequest == nil && batchCreate != nil {
		for _, field := range batchCreate.Input.Fields {
			if field.Desc.Name() == "requests" && field.Message != nil {
				createRequest = field.Message
			}
		}
		if createRequest == nil {
			return nil, fmt.Errorf("%s must declare a `requests` message field", batchCreate.Input.GoIdent.GoName)
		}
	}
	if createRequest != nil && createRequest.Desc.Fields().ByName("request_id") == nil {
		return nil, fmt.Errorf("%s must declare a `request_id` field", createRequest.GoIdent.GoName)
	}
	return createRequest, nil
}

// generateMethod dispatches to the appropriate per-RPC generator.
func (gen *generator) generateMethod(si *serviceInfo, mi *methodInfo) error {
	mc, err := gen.newMethodCtx(si, mi)
	if err != nil {
		return err
	}
	switch {
	case mi.rpc.Create:
		return mc.generateCreate()
	case mi.rpc.BatchCreate:
		createRequest, err := createRequestMessage(si, mc.pr)
		if err != nil {
			return err
		}
		return mc.generateBatchCreate(createRequest)
	case mi.rpc.Update:
		return mc.generateUpdate()
	case mi.rpc.Delete:
		return mc.generateDelete()
	case mi.rpc.Undelete:
		return mc.generateUndelete()
	case mi.rpc.Get:
		mc.generateGet()
	case mi.rpc.BatchGet:
		return mc.generateBatchGet()
	case mi.rpc.List:
		mc.generateList()
	case mi.rpc.Search:
		return mc.generateSearch()
	case mi.rpc.Import, mi.rpc.Export:
		// Generated with the long-running handlers.
	default:
		return fmt.Errorf("no generator for standard method %s", mi.method.GoName)
	}
	return nil
}

// methodCtx holds all precomputed values for generating a single RPC method.
type methodCtx struct {
	gen *generator
	g   *protogen.GeneratedFile

	si *serviceInfo
	mi *methodInfo

	pr *resource.ParsedResource
	// pattern is only set for single-pattern resources.
	pattern        *resource.ParsedPattern
	patterns       []*resource.ParsedPattern
	unionVars      []resource.UnionVariable
	multiPattern   bool
	singleton      bool
	lazy           bool // see schema.LazySingleton
	resourceGoName string
	serverGoName   string
	modelGoName    string

	goTypeQgi         string
	parseFromPb       string
	parseName         string
	errNotExist       string
	errEtagChanged    string
	errAlreadyExists  string
	errAlreadyDeleted string
	errNotDeleted     string
	errHasChildren    string

	softDeletable bool
	hasEtag       bool
	// gated is true when live descendants block deletion unless forced.
	gated bool
	// pagesBeforeJoins is true when the store's List selects its page before
	// the LEFT joins, so it must be told whether the request reads them.
	pagesBeforeJoins bool
	// views holds the resource's resolved AIP-157 views across read RPCs.
	views *resourceViews

	singletonChildren []schema.SingletonChild
	natsStreamGoName  string
	// outbox is true when the store journals the resource's events in the
	// write's own transaction, rather than the RPC publishing them.
	outbox bool
}

func (gen *generator) newMethodCtx(si *serviceInfo, mi *methodInfo) (*methodCtx, error) {
	pr := mi.rpc.ParsedResource
	resourceGoName := pr.SingularGoName()
	goType := mi.rpc.Message.GoIdent.GoName
	svcNameUntitled := goident.Var(si.service.GoName)

	multiPattern := len(pr.Patterns) > 1
	var pattern *resource.ParsedPattern
	if !multiPattern {
		pattern = pr.Patterns[0]
	}

	unionVars, err := pr.UnionVariables()
	if err != nil {
		return nil, err
	}

	var natsStreamGoName string
	if mi.natsEventOpts != nil {
		natsStreamGoName = nats.StreamGoName(mi.natsEventOpts.GetStream())
	}

	singletonChildren, err := schema.SingletonChildren(mi.rpc.Message, pr)
	if err != nil {
		return nil, err
	}
	lazy, err := schema.LazySingleton(mi.rpc.Message, pr)
	if err != nil {
		return nil, err
	}
	descendants, err := schema.Descendants(mi.rpc.Message, pr)
	if err != nil {
		return nil, err
	}
	joins, err := schema.ParseJoins(mi.rpc.Message)
	if err != nil {
		return nil, err
	}
	views, err := parseResourceViews(si, pr, mi.rpc.Message)
	if err != nil {
		return nil, err
	}

	outbox := mi.natsEventOpts.GetOutbox()
	if outbox && lazy {
		return nil, fmt.Errorf("lazy singleton %s cannot use the outbox: its upsert does not journal", pr.Desc.Type)
	}

	if multiPattern {
		if len(descendants) > 0 {
			return nil, fmt.Errorf("multi-pattern resource %s cannot have descendants", pr.Desc.Type)
		}
		// An empty parent selects the parentless pattern, so there can be at most one.
		rootPatterns := 0
		for _, p := range pr.Patterns {
			if p.Parent == nil {
				rootPatterns++
			}
		}
		if rootPatterns > 1 {
			return nil, fmt.Errorf("multi-pattern resource %s has %d parentless patterns; at most one is supported", pr.Desc.Type, rootPatterns)
		}
	}

	return &methodCtx{
		gen: gen,
		g:   gen.g,
		si:  si,
		mi:  mi,

		pr:             pr,
		pattern:        pattern,
		patterns:       pr.Patterns,
		unionVars:      unionVars,
		multiPattern:   multiPattern,
		singleton:      pr.Singleton(),
		lazy:           lazy,
		resourceGoName: resourceGoName,
		serverGoName:   fmt.Sprintf("%s_%sServer", svcNameUntitled, resourceGoName),
		modelGoName:    resourceGoName + "Model",

		goTypeQgi:         gen.modelIdent(goType),
		parseFromPb:       gen.modelIdent(goType + "FromPb"),
		parseName:         gen.modelIdent("Parse" + goType + "Name"),
		errNotExist:       gen.modelIdent("Err" + goType + "NotExist"),
		errEtagChanged:    gen.modelIdent("Err" + goType + "ETagChanged"),
		errAlreadyExists:  gen.modelIdent("Err" + goType + "AlreadyExists"),
		errAlreadyDeleted: gen.modelIdent("Err" + goType + "AlreadyDeleted"),
		errNotDeleted:     gen.modelIdent("Err" + goType + "NotDeleted"),
		errHasChildren:    gen.modelIdent("Err" + goType + "HasChildren"),

		softDeletable: mi.rpc.Message.Desc.Fields().ByName("delete_time") != nil,
		hasEtag:       mi.rpc.Message.Desc.Fields().ByName("etag") != nil,
		gated:         schema.AnyGating(descendants),

		pagesBeforeJoins: schema.PagesBeforeJoins(joins),
		views:            views,

		singletonChildren: singletonChildren,
		outbox:            outbox,
		natsStreamGoName:  natsStreamGoName,
	}, nil
}

// forceParam is the store's opt-in for cascading over gating descendants.
func (mc *methodCtx) forceParam() string {
	if mc.gated {
		return ", force bool"
	}
	return ""
}

// --- identity helpers ---

// varNames returns the camelCase base name of each union identifier variable,
// e.g. ["organization", "author", "shelf", "note"].
func (mc *methodCtx) varNames() []string {
	names := make([]string, len(mc.unionVars))
	for i, unionVariable := range mc.unionVars {
		names[i] = xstrings.ToCamelCase(unionVariable.Name)
	}
	return names
}

// idNames returns the Go parameter name of each union identifier, e.g.
// ["organizationId", "authorId", "shelfId", "noteId"].
func (mc *methodCtx) idNames() []string {
	names := mc.varNames()
	for i := range names {
		names[i] += "Id"
	}
	return names
}

func (mc *methodCtx) idParams() string {
	return strings.Join(mc.idNames(), ", ")
}

// parentIDNames returns the identifier parameters of the resource's parents: a
// singleton's identity is exactly its parent's; a collection resource's parent
// identifiers are everything but its own.
func (mc *methodCtx) parentIDNames() []string {
	names := mc.idNames()
	if mc.singleton {
		return names
	}
	if len(names) == 0 {
		return nil
	}
	return names[:len(names)-1]
}

func (mc *methodCtx) sharedVariableSet() map[string]bool {
	set := make(map[string]bool, len(mc.unionVars))
	for _, unionVariable := range mc.unionVars {
		if unionVariable.Shared {
			set[unionVariable.Name] = true
		}
	}
	return set
}

// patternIDArgs returns the identifier arguments of the pattern in pattern order.
func (mc *methodCtx) patternIDArgs(pattern *resource.ParsedPattern) string {
	names := make([]string, len(pattern.Variables))
	for i, variable := range pattern.Variables {
		names[i] = xstrings.ToCamelCase(variable) + "Id"
	}
	return strings.Join(names, ", ")
}

// rootPattern returns the resource's parentless pattern, if it declares one.
// An empty `parent` selects it.
func (mc *methodCtx) rootPattern() *resource.ParsedPattern {
	for _, pattern := range mc.patterns {
		if pattern.Parent == nil {
			return pattern
		}
	}
	return nil
}

// parentedPatterns returns the resource's patterns that have a parent, most
// specific first.
func (mc *methodCtx) parentedPatterns() []*resource.ParsedPattern {
	var patterns []*resource.ParsedPattern
	for _, pattern := range mc.patterns {
		if pattern.Parent != nil {
			patterns = append(patterns, pattern)
		}
	}
	return resource.SortPatternsBySpecificity(patterns)
}

// uniqueParentPatterns returns the distinct parent patterns of the resource's
// patterns, in declaration order.
func (mc *methodCtx) uniqueParentPatterns() []*resource.ParsedPattern {
	seen := map[string]bool{}
	var parents []*resource.ParsedPattern
	for _, pattern := range mc.patterns {
		parent := pattern.Parent
		if parent == nil || seen[parent.Value] {
			continue
		}
		seen[parent.Value] = true
		parents = append(parents, parent)
	}
	return resource.SortPatternsBySpecificity(parents)
}

// --- helpers ---

func (mc *methodCtx) statusErrorf() string     { return mc.gen.ident(statusPkg, "Errorf") }
func (mc *methodCtx) statusFromError() string  { return mc.gen.ident(statusPkg, "FromError") }
func (mc *methodCtx) statusHasCode() string    { return mc.gen.ident(statusPkg, "HasCode") }
func (mc *methodCtx) codes(name string) string { return mc.gen.ident(codesPkg, name) }
func (mc *methodCtx) fmtErrorf() string        { return mc.gen.ident(fmtPkg, "Errorf") }
func (mc *methodCtx) fmtSprintf() string       { return mc.gen.ident(fmtPkg, "Sprintf") }
func (mc *methodCtx) errorsIs() string         { return mc.gen.ident(errorsPkg, "Is") }
func (mc *methodCtx) inputType() string        { return mc.gen.qgi(mc.mi.method.Input.GoIdent) }
func (mc *methodCtx) outputType() string       { return mc.gen.qgi(mc.mi.method.Output.GoIdent) }
func (mc *methodCtx) protoType() string        { return mc.gen.qgi(mc.mi.rpc.Message.GoIdent) }

func getNatsEventOpts(message *protogen.Message) (*codegennatspb.EventOptions, error) {
	opts, err := pbutil.GetExtension[*codegennatspb.EventOptions](message.Desc.Options(), codegennatspb.E_Event)
	if err != nil {
		if errors.Is(err, pbutil.ErrExtensionNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("getting nats event opts for %s: %w", message.GoIdent.GoName, err)
	}
	return opts, nil
}
