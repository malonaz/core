---
title: Go style guide (core)
description: 'Go style guide, reviewing failure paths, and preferred core libraries: gRPC errors, pbutil marshaling, field masks, AIP pagination, errgroup, resource names, grpc ServerOpts/ClientOpts and Listen.'
labels:
    lang: go
    repo: core
    topic: style-guide
---

# Style Guide

### Naming Conventions
- **No Abbreviations**: Use full, descriptive names matching the type.
    - `listChatsRequest` (NOT `req`)
    - `listChatsResponse` (NOT `resp`)
    - `message` (NOT `msg`)
    - `configuration` (NOT `cfg`)
    - **Exceptions**: `ctx` (Context), `err` (Error), `ok` (Boolean check).
- **Maps**: Must be named `<keyName>To<valueName>` (e.g., `userIDToConfig`, `chatNameToAnalysis`).
- **Sets**: Must be named `<keyName>Set` (e.g., `contactNameSet`, `organizationIDSet`).

### Code Structure
- **Early Returns**: Prefer guard clauses and early returns over deep nesting.
- **Architecture**: Follow the existing proto-based, service-oriented patterns.
- **Explicit Request Definitions**: Never inline request objects in function calls. Always define them as a variable first.

```go
// Bad
resp, err := s.userServiceClient.ListUsers(ctx, &pb.ListUsersRequest{
    PageSize: 10,
})
// Good
listUsersRequest := &pb.ListUsersRequest{
    PageSize: 10,
}
listUsersResponse, err := s.userServiceClient.ListUsers(ctx, listUsersRequest)
```

### Error patterns
```go
// Always prefer nesting:
if err := someFunc(); err != nil {}
// Bad
err := someFunc()
if err != nil {
}
// Unless the call returns a value:
listChatsResponse, err := s.chatServiceClient.ListChats(ctx, listChatsRequest)
if err != nil {}
```

### Failure paths
Review how a change fails, not only how it works. For every fallible call added to an existing path:
- **Find every caller** of the function it lands in, and compare each one's outcome before and after: anything that used to succeed and now fails needs a reason. A cleanup (purge, delete, remove) should still clean up when a side read fails.
- **Decide whether the failure is worth failing for.** A reporting-only value (usage, metrics, a count) is logged and left zero; it never blocks the operation it rides on. Don't copy the surrounding `return status.Errorf(codes.Internal, ...)` by reflex.
- **Read the contract of each helper you rely on**, nil and zero results especially (one nil can mean several things), rather than assuming it.
- **Make fakes able to fail** (an error field on the fake) and test each new failure path. A fake that always succeeds tests only the happy path.

---

# Preferred Libraries & Patterns

Strictly prefer these `github.com/malonaz/core` libraries over the standard library equivalents.

### 1. gRPC Errors (`go/grpc/status`)
**Import**: `"github.com/malonaz/core/go/grpc/status"`
**Key files**: `go/grpc/status/errors.go` (builder), `go/grpc/status/utils.go` (`HasCode`, `ErrorDetails`).
Always use this library for returning errors in RPC handlers and checking error codes. `Errorf` auto-attaches a DebugInfo stack trace.

```go
// Returning errors — must call .Err() at the end.
return nil, status.Errorf(codes.Internal, "db error: %v", err).Err()

// Wrapping an existing error while preserving its code (maps context errors too).
return nil, status.FromError(err, "listing chats").Err()

// Builder details before .Err():
return nil, status.Errorf(codes.InvalidArgument, "bad phone: %v", err).
    WithLocalizedMessage("Invalid phone number").
    Err()

// Checking error codes (one or many).
if status.HasCode(err, codes.NotFound, codes.PermissionDenied) {}

// Iterating typed error details.
for errorInfo := range status.ErrorDetails[*errdetails.ErrorInfo](err) {}
```

**Refusals clients branch on** (AIP-193): declare the API's `ErrorReason` enum (every value but UNSPECIFIED with a
`(malonaz.aip.v1.external)` name) and one `errorinfo.Domain` per enum at package level
(`"github.com/malonaz/core/go/grpc/status/errorinfo"`), never a hand-rolled mapping + `WithErrorInfo`:

```go
var Errors = errorinfo.NewDomain[pb.ErrorReason]("library.example.com")

return nil, Errors.Errorf(codes.FailedPrecondition, pb.ErrorReason_ERROR_REASON_SHELF_FULL, metadata, "shelf %s is full", name).Err()
if Errors.Is(err, pb.ErrorReason_ERROR_REASON_SHELF_FULL) {}
reason := Errors.Reason(err) // UNSPECIFIED when err carries none
// A status built by hand (stored on a resource, no DebugInfo): Errors.ErrorInfo(reason, metadata).
```
A reason without an external name panics: only code passes one.

### 2. Protobuf Marshaling (`go/pbutil`)
**Import**: `"github.com/malonaz/core/go/pbutil"`
**Key files**: `go/pbutil/marshaller.go`, `go/pbutil/pretty.go`.
Never use `protojson` directly.

- **`pbutil.Marshal(m)` / `pbutil.MarshalDeterministic(m)` / `pbutil.Unmarshal(b, m)`**: binary wire format.
- **`pbutil.JSONMarshal(m)`**: JSON, snake_case field names. Its whitespace changes per binary: for model input use `ai.JSONMarshal` (see `lores/ai/replay-determinism`).
- **`pbutil.JSONCamelCaseMarshal(m)`**: JSON, lowerCamelCase field names.
- **`pbutil.JSONMarshalPretty(m)`**: indented JSON.
- **`pbutil.JSONUnmarshal(b, m)`**: lenient — discards unknown fields.
- **`pbutil.JSONUnmarshalStrict(b, m)`**: errors on unknown fields.
- **`pbutil.MarshalToStruct(m)` / `pbutil.UnmarshalFromStruct(m, s)`**: `*structpb.Struct` conversion (common with AI/LLM outputs).
- **`pbutil.MustPrintPretty(m)`**: colored pretty print for debugging/CLI output.

### 3. Field Masks (`go/pbutil/pbfieldmask`)
**Import**: `"github.com/malonaz/core/go/pbutil/pbfieldmask"`
**Key file**: `go/pbutil/pbfieldmask/pbfieldmask.go`.
Used for partial updates and filtering. Always validate the mask against the target message type.

```go
// Static mask.
fieldMask := pbfieldmask.FromPaths("metadata.analysis", "status").
    MustValidate(&pb.Chat{}).
    Proto()

// Derive a mask from a populated message (Update requests).
fieldMask := pbfieldmask.FromMessage(updateChatRequest.Chat, pbfieldmask.WithOnlySet()).Proto()

// Applying: mask.Update(dest, src), mask.Apply(m), mask.ApplyInverse(m).
```

### 4. AIP Pagination (`go/aip`)
**Import**: `"github.com/malonaz/core/go/aip"`
**Key files**: `go/aip/paginate.go`; also see `go/aip/list_request_parser.go` and `go/aip/resource.go` for server-side List/resource helpers.
Do not write manual `for` loops over gRPC `List` endpoints.

```go
listChatsRequest := &chatpb.ListChatsRequest{
    Parent:  parent,
    OrderBy: "create_time asc", // stable ordering prevents shifting while paginating.
}

// Collect all items at once.
chats, err := aip.Paginate[*chatpb.Chat](ctx, listChatsRequest, s.chatServiceClient.ListChats)

// Or iterate one-by-one.
for chat, err := range aip.Iterator[*chatpb.Chat](ctx, listChatsRequest, s.chatServiceClient.ListChats) {
    if err != nil {
        return nil, err
    }
}

// Or page-by-page.
for chats, err := range aip.PageIterator[*chatpb.Chat](ctx, listChatsRequest, s.chatServiceClient.ListChats) {}
```

### 5. Concurrency (`errgroup`)
**Import**: `"golang.org/x/sync/errgroup"`
Always use `errgroup` for concurrent operations. Strictly name variables `eg` and `ctxEg`.
Propagate `eg.Wait()` errors directly unless the RPC needs a specific translation. The server recognizes wrapped context errors before logging; forcing `Internal` loses that classification. Never infer cancellation from `ctxEg.Err()` after `Wait`: `Wait` always cancels it.

```go
eg, ctxEg := errgroup.WithContext(ctx)
eg.Go(func() error {
    user, err := s.userClient.GetUser(ctxEg, getUserRequest)
    return err
})
if err := eg.Wait(); err != nil {
    return nil, err
}
```

### 6. Resource Names
Never construct resource name strings manually via concatenation. Always use the generated `{Type}Rn`
types (`{file}_aip.pb.go`): pointer receivers, all implementing `aip.Rn`.

```go
// Bad
configName := "organizations/" + orgID + "/users/" + userID + "/config"

// Good
configName := contactRn.UserRn().ConfigRn().String()

// Parsing
contactRn, err := userpb.ParseContactRn(request.GetContact())
if err != nil {
    return nil, status.Errorf(codes.InvalidArgument, "parsing contact resource name: %v", err).Err()
}

// Polymorphic names: Match before Parse, never parse-and-ignore-the-error.
if userpb.MatchUserRn(name) { ... }

// A child under whichever parent pattern applies (multi-pattern resources).
jobRn, err := schedulerpb.NewJobRn(parent, jobID) // JobRn interface: RootJobRn | OrganizationJobRn | UserJobRn

// Generic access: rn.ID(), rn.Parent(), rn.Type(), rn.Pattern(); consts {Type}RnType, {Struct}RnPattern.
```

### 7. gRPC servers and clients (`go/grpc`)
Servers take `*grpc.ServerOpts` (port/socket, TLS, health, graceful stop, reflection), clients `*grpc.ClientOpts` (host, port/socket, TLS). They are distinct types on purpose: a client has no health interval, a server has no host. To dial a server from the same process use `serverOpts.ClientOpts()` — never a second, hand-kept copy of its address. `grpc.ParseClientOpts` turns a `unix:`/`http://`/`https://`/`host:port` string into client opts.

`(*Server).Listen(ctx)` binds the address synchronously; `Serve` calls it if it has not been called. Bind before anything that will dial the server starts, so their calls queue instead of failing — onyx-generated mains do this for every grpc server.

### 8. gRPC service and method names
Never type a service or method name as a string: a rename then fails at runtime instead of compiling. `plz lint` (`grpcname`) flags one wherever the package imports the generated service.

```go
// Bad
method := "/library.library_service.v1.LibraryService/GetBook"

// Good
method := libraryservicepb.LibraryService_GetBook_FullMethodName
service := libraryservicepb.LibraryService_ServiceDesc.ServiceName
```

---

# Key files for further reading
- `go/grpc/server.go`, `go/grpc/client.go` — gRPC server/client construction and options.
- `go/grpc/status/errors.go` — full error-builder API.
- `go/aip/paginate.go`, `go/aip/list_request_parser.go` — pagination and List request parsing.
- `go/pbutil/marshaller.go`, `go/pbutil/pbfieldmask/pbfieldmask.go` — marshaling and field masks.
- `go/postgres/` — database access patterns.
