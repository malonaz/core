// Package ssrf blocks outbound connections to non-public IP addresses to prevent server-side
// request forgery across direct HTTP clients and local forward proxies.
package ssrf

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"syscall"
	"time"
)

// ErrBlockedAddress is returned when an outbound request targets a non-public address.
var ErrBlockedAddress = errors.New("address is not public")

// nonPublicPrefixes are the non-public ranges netip.Addr's predicates leave out: "this network"
// (RFC 1122), shared address space / CGNAT (RFC 6598), IETF protocol assignments (RFC 6890),
// benchmarking (RFC 2544), reserved (RFC 1112), NAT64 well-known prefix (RFC 6052), and
// documentation (RFC 3849).
var nonPublicPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("2001:db8::/32"),
}

// IsPublicAddress reports whether an address is globally routable on the public internet,
// refusing loopback, private, link-local (including cloud metadata), multicast, unspecified,
// CGNAT, documentation, NAT64, and reserved addresses.
func IsPublicAddress(address netip.Addr) bool {
	if !address.IsValid() || address.Zone() != "" {
		return false
	}
	address = address.Unmap()
	if !address.IsGlobalUnicast() || address.IsPrivate() {
		return false
	}
	for _, prefix := range nonPublicPrefixes {
		if prefix.Contains(address) {
			return false
		}
	}
	return true
}

// DialControl returns a net.Dialer Control function that rejects connections to any address
// for which allowAddress returns false. If allowAddress is nil, IsPublicAddress is used.
func DialControl(allowAddress func(netip.Addr) bool) func(network, address string, rawConnection syscall.RawConn) error {
	if allowAddress == nil {
		allowAddress = IsPublicAddress
	}
	return func(network, address string, _ syscall.RawConn) error {
		addressPort, err := netip.ParseAddrPort(address)
		if err != nil {
			return fmt.Errorf("parsing address %s: %w", address, err)
		}
		if !allowAddress(addressPort.Addr()) {
			return fmt.Errorf("%w: %s", ErrBlockedAddress, addressPort.Addr())
		}
		return nil
	}
}

// NewPublicTransport returns a clone of base (or http.DefaultTransport) that disables proxies
// and dials only public IP addresses.
func NewPublicTransport(base *http.Transport) *http.Transport {
	if base == nil {
		base = http.DefaultTransport.(*http.Transport)
	}
	transport := base.Clone()
	transport.Proxy = nil // A proxy would dial on our behalf, bypassing the address check.
	//lint:ignore SA1019 clears deprecated Transport.Dial field to prevent SSRF bypass
	transport.Dial = nil
	//lint:ignore SA1019 clears deprecated Transport.DialTLS field to prevent SSRF bypass
	transport.DialTLS = nil
	transport.DialTLSContext = nil
	dialer := &net.Dialer{
		Timeout:   30 * time.Second,
		KeepAlive: 30 * time.Second,
		Control:   DialControl(IsPublicAddress),
	}
	transport.DialContext = dialer.DialContext
	return transport
}

// ValidateHost checks that host (with optional port) is a public literal IP or resolves solely
// to public IP addresses via resolver (defaulting to net.DefaultResolver).
func ValidateHost(ctx context.Context, resolver *net.Resolver, host string) error {
	hostname := stripHostPort(host)
	if hostname == "" {
		return fmt.Errorf("%w: empty host", ErrBlockedAddress)
	}
	if address, err := netip.ParseAddr(hostname); err == nil {
		if !IsPublicAddress(address) {
			return fmt.Errorf("%w: %s", ErrBlockedAddress, address)
		}
		return nil
	}
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	addresses, err := resolver.LookupNetIP(ctx, "ip", hostname)
	if err != nil {
		return fmt.Errorf("resolving host %q: %w", hostname, err)
	}
	if len(addresses) == 0 {
		return fmt.Errorf("%w: host %q resolved to no addresses", ErrBlockedAddress, hostname)
	}
	for _, address := range addresses {
		if !IsPublicAddress(address) {
			return fmt.Errorf("%w: host %q resolved to %s", ErrBlockedAddress, hostname, address)
		}
	}
	return nil
}

func stripHostPort(host string) string {
	trimmed := strings.TrimSpace(host)
	if hostname, _, err := net.SplitHostPort(trimmed); err == nil {
		return strings.Trim(hostname, "[]")
	}
	return strings.Trim(trimmed, "[]")
}
