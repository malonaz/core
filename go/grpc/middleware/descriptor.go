package middleware

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	grpc_middleware "github.com/grpc-ecosystem/go-grpc-middleware/v2"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

type methodDescriptorKeyType string

const methodDescriptorKey = methodDescriptorKeyType("method-descriptor")

func MethodDescriptorFromContext(ctx context.Context) (protoreflect.MethodDescriptor, bool) {
	methodDescriptor, ok := ctx.Value(methodDescriptorKey).(protoreflect.MethodDescriptor)
	return methodDescriptor, ok
}

func resolveMethodDescriptor(fullMethod string) (protoreflect.MethodDescriptor, error) {
	trimmed := strings.TrimPrefix(fullMethod, "/")
	lastSlash := strings.LastIndex(trimmed, "/")
	if lastSlash < 0 {
		return nil, fmt.Errorf("invalid full method format %q: missing slash separator", fullMethod)
	}
	serviceName := trimmed[:lastSlash]
	methodName := trimmed[lastSlash+1:]

	descriptor, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(serviceName))
	if err != nil {
		return nil, fmt.Errorf("finding service descriptor for %q: %w", serviceName, err)
	}
	serviceDescriptor, ok := descriptor.(protoreflect.ServiceDescriptor)
	if !ok {
		return nil, fmt.Errorf("descriptor %q is %T, not a service descriptor", serviceName, descriptor)
	}
	methodDescriptor := serviceDescriptor.Methods().ByName(protoreflect.Name(methodName))
	if methodDescriptor == nil {
		return nil, fmt.Errorf("method %q not found in service %q", methodName, serviceName)
	}
	return methodDescriptor, nil
}

func UnaryServerMethodDescriptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		methodDescriptor, err := resolveMethodDescriptor(info.FullMethod)
		if err != nil {
			return nil, fmt.Errorf("resolving method descriptor: %w", err)
		}
		ctx = context.WithValue(ctx, methodDescriptorKey, methodDescriptor)
		return handler(ctx, req)
	}
}

func StreamServerMethodDescriptor() grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		methodDescriptor, err := resolveMethodDescriptor(info.FullMethod)
		if err != nil {
			return fmt.Errorf("resolving method descriptor: %w", err)
		}
		ctx := context.WithValue(stream.Context(), methodDescriptorKey, methodDescriptor)
		return handler(srv, &grpc_middleware.WrappedServerStream{ServerStream: stream, WrappedContext: ctx})
	}
}

// RegisteredMethods returns every method of every service registered in the process, by full
// method name ("/package.Service/Method").
func RegisteredMethods() map[string]protoreflect.MethodDescriptor {
	methodToDescriptor := map[string]protoreflect.MethodDescriptor{}
	protoregistry.GlobalFiles.RangeFiles(func(file protoreflect.FileDescriptor) bool {
		services := file.Services()
		for i := range services.Len() {
			service := services.Get(i)
			methods := service.Methods()
			for j := range methods.Len() {
				method := methods.Get(j)
				methodToDescriptor["/"+string(service.FullName())+"/"+string(method.Name())] = method
			}
		}
		return true
	})
	return methodToDescriptor
}

// ExpandMethods turns the method patterns of a configuration into the methods they name. "*"
// matches any run of characters, dots and slashes included; every pattern must match a method.
func ExpandMethods(patterns []string, methodToDescriptor map[string]protoreflect.MethodDescriptor) ([]string, error) {
	var methods []string
	for _, pattern := range patterns {
		if !strings.Contains(pattern, "*") {
			if _, ok := methodToDescriptor[pattern]; !ok {
				return nil, fmt.Errorf("method %q is not registered", pattern)
			}
			methods = append(methods, pattern)
			continue
		}
		expression, err := regexp.Compile(strings.ReplaceAll("^"+regexp.QuoteMeta(pattern)+"$", `\*`, `.*`))
		if err != nil {
			return nil, fmt.Errorf("compiling method pattern %q: %w", pattern, err)
		}
		matched := false
		for method := range methodToDescriptor {
			if expression.MatchString(method) {
				methods = append(methods, method)
				matched = true
			}
		}
		if !matched {
			return nil, fmt.Errorf("method pattern %q matches no registered method", pattern)
		}
	}
	return methods, nil
}
