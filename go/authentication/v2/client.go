package authentication

import (
	"cmp"
	"context"
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"

	authenticationpb "github.com/malonaz/core/genproto/authentication/v2"
	"github.com/malonaz/core/go/grpc/status"
)

const (
	metadataKeyForwardedFor       = "x-forwarded-for"
	metadataKeyGatewayUserAgent   = "grpcgateway-user-agent"
	metadataKeyForwardedUserAgent = "x-forwarded-user-agent"
	metadataKeyUserAgent          = "user-agent"
	metadataKeyClientPlatform     = "x-client-platform"
	metadataKeyClientVersion      = "x-client-version"
	metadataKeyClientTimeZone     = "x-client-timezone"
)

// newClient describes the client a call came from, read from its headers.
func newClient(ctx context.Context, md metadata.MD, trustedProxies []netip.Prefix) (*authenticationpb.Client, error) {
	client := &authenticationpb.Client{IpAddress: clientIPAddress(ctx, md, trustedProxies)}
	if values := md.Get(metadataKeyGatewayUserAgent); len(values) > 0 {
		client.UserAgent = values[0]
	} else if values := md.Get(metadataKeyForwardedUserAgent); len(values) > 0 {
		client.UserAgent = values[0]
	} else if values := md.Get(metadataKeyUserAgent); len(values) > 0 {
		client.UserAgent = values[0]
	}
	if values := md.Get(metadataKeyClientPlatform); len(values) > 0 {
		client.Platform = values[0]
	}
	if values := md.Get(metadataKeyClientTimeZone); len(values) > 0 {
		client.TimeZone = values[0]
	}
	if values := md.Get(metadataKeyClientVersion); len(values) > 0 {
		version, err := parseClientVersion(values[0])
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "parsing client version: %v", err).Err()
		}
		client.Version = version
	}
	return client, nil
}

// parseTrustedProxies parses the comma-separated networks of the proxies in front of the servers.
func parseTrustedProxies(networks string) ([]netip.Prefix, error) {
	var trustedProxies []netip.Prefix
	for network := range strings.SplitSeq(networks, ",") {
		if network = strings.TrimSpace(network); network == "" {
			continue
		}
		trustedProxy, err := netip.ParsePrefix(network)
		if err != nil {
			return nil, fmt.Errorf("parsing trusted proxy %q: %w", network, err)
		}
		trustedProxies = append(trustedProxies, trustedProxy)
	}
	return trustedProxies, nil
}

// clientIPAddress is the address of the client as the platform's own proxies saw it. Each proxy
// appends the address it received the call from to X-Forwarded-For, and the peer is the last hop:
// read from the right, the first address that is not a trusted proxy's is the client's, and
// everything to its left is only the client's word. Behind trusted proxies alone, it is the furthest.
func clientIPAddress(ctx context.Context, md metadata.MD, trustedProxies []netip.Prefix) string {
	var hops []netip.Addr
	for entry := range strings.SplitSeq(strings.Join(md.Get(metadataKeyForwardedFor), ","), ",") {
		hops = append(hops, parseIPAddress(entry))
	}
	// A peer without an address is a local socket: the process itself, not a hop.
	if p, ok := peer.FromContext(ctx); ok {
		if ipAddress := parseIPAddress(p.Addr.String()); ipAddress.IsValid() {
			hops = append(hops, ipAddress)
		}
	}
	var client netip.Addr
	for _, hop := range slices.Backward(hops) {
		// An entry that is no address ends what the proxies vouch for.
		if !hop.IsValid() {
			break
		}
		client = hop
		if !slices.ContainsFunc(trustedProxies, func(trustedProxy netip.Prefix) bool { return trustedProxy.Contains(hop) }) {
			break
		}
	}
	if !client.IsValid() {
		return ""
	}
	return client.String()
}

// parseIPAddress parses an IP address, with or without a port: the zero address when it is neither.
func parseIPAddress(value string) netip.Addr {
	value = strings.TrimSpace(value)
	if addrPort, err := netip.ParseAddrPort(value); err == nil {
		return addrPort.Addr().Unmap().WithZone("")
	}
	ipAddress, _ := netip.ParseAddr(value)
	return ipAddress.Unmap().WithZone("")
}

func parseClientVersion(raw string) (*authenticationpb.ClientVersion, error) {
	parts := strings.SplitN(raw, ".", 3)
	if len(parts) != 3 {
		return nil, fmt.Errorf("expected format major.minor.patch, got %q", raw)
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return nil, fmt.Errorf("invalid major version %q: %v", parts[0], err)
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil {
		return nil, fmt.Errorf("invalid minor version %q: %v", parts[1], err)
	}
	patch, err := strconv.Atoi(parts[2])
	if err != nil {
		return nil, fmt.Errorf("invalid patch version %q: %v", parts[2], err)
	}
	return &authenticationpb.ClientVersion{Major: int32(major), Minor: int32(minor), Patch: int32(patch)}, nil
}

// CompareClientVersion compares the session's client version with major.minor.patch: -1, 0 or 1 when it is lower,
// equal or higher, and -1 when the session has none.
func CompareClientVersion(session *authenticationpb.Session, major, minor, patch int32) int {
	version := session.GetClient().GetVersion()
	if version == nil {
		return -1
	}
	if version.Major != major {
		return cmp.Compare(version.Major, major)
	}
	if version.Minor != minor {
		return cmp.Compare(version.Minor, minor)
	}
	return cmp.Compare(version.Patch, patch)
}
