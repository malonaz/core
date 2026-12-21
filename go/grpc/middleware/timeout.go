package middleware

import (
	"context"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc"
)

const (
	// defaultTimeout defines the default client timeout for RPCs.
	defaultTimeout = 10 * time.Second
)

func UnaryClientTimeout() grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption,
	) error {
		// We set a default timeout only if there isn't one already.
		if _, ok := ctx.Deadline(); !ok {
			var cancel func()
			ctx, cancel = context.WithTimeout(ctx, defaultTimeout)
			defer cancel()
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// ParseTimeoutOverrides parses "/pkg.Service/Method=duration" entries into a method-to-timeout map.
// A zero duration disables the default timeout for that method.
func ParseTimeoutOverrides(entries []string) (map[string]time.Duration, error) {
	methodToTimeout := make(map[string]time.Duration, len(entries))
	for _, entry := range entries {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		method, rawDuration, ok := strings.Cut(entry, "=")
		if !ok || !strings.HasPrefix(method, "/") {
			return nil, fmt.Errorf("invalid timeout override %q: expected /service/Method=duration", entry)
		}
		serviceName, methodName, hasSlash := strings.Cut(strings.TrimPrefix(method, "/"), "/")
		if !hasSlash || serviceName == "" || methodName == "" || strings.Contains(methodName, "/") ||
			strings.ContainsAny(serviceName, " \t\r\n") || strings.ContainsAny(methodName, " \t\r\n") {
			return nil, fmt.Errorf("invalid timeout override %q: expected /service/Method=duration", entry)
		}
		duration, err := time.ParseDuration(rawDuration)
		if err != nil {
			return nil, fmt.Errorf("invalid timeout override %q: %w", entry, err)
		}
		if duration < 0 {
			return nil, fmt.Errorf("invalid timeout override %q: duration must be non-negative", entry)
		}
		if _, exists := methodToTimeout[method]; exists {
			return nil, fmt.Errorf("duplicate timeout override for %q", method)
		}
		methodToTimeout[method] = duration
	}
	return methodToTimeout, nil
}

// UnaryServerTimeout caps each unary RPC's deadline to the configured timeout (preserving any
// tighter deadline already carried by the caller's context). A zero timeout disables capping.
func UnaryServerTimeout(defaultTimeout time.Duration, methodToTimeout map[string]time.Duration) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		timeout, ok := methodToTimeout[info.FullMethod]
		if !ok {
			timeout = defaultTimeout
		}
		if timeout > 0 {
			var cancel func()
			ctx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
		}
		return handler(ctx, req)
	}
}
