// Package security holds the identity, egress and secret-handling primitives
// for the obo-proxy sample. The IP policy below is intentionally a copy of the
// control plane's netguard rules (control-plane/internal/netguard): reference
// samples must not depend on the core module, so the rules are duplicated
// instead of imported.
package security

import "net"

var nat64Prefix = [4]byte{0x00, 0x64, 0xff, 0x9b}

// EmbeddedIPv4 unwraps IPv4-mapped and well-known IPv4-embedded IPv6 forms
// (NAT64 64:ff9b::/96 and 6to4 2002::/16) so their IPv4 address is checked
// against the same forbidden ranges.
func EmbeddedIPv4(ip net.IP) net.IP {
	if ip == nil {
		return nil
	}
	if ipv4 := ip.To4(); ipv4 != nil {
		return ipv4
	}
	ipv6 := ip.To16()
	if ipv6 == nil {
		return nil
	}
	if ipv6[0] == nat64Prefix[0] && ipv6[1] == nat64Prefix[1] &&
		ipv6[2] == nat64Prefix[2] && ipv6[3] == nat64Prefix[3] {
		zero := true
		for _, b := range ipv6[4:12] {
			if b != 0 {
				zero = false
				break
			}
		}
		if zero {
			return net.IPv4(ipv6[12], ipv6[13], ipv6[14], ipv6[15]).To4()
		}
	}
	if ipv6[0] == 0x20 && ipv6[1] == 0x02 {
		return net.IPv4(ipv6[2], ipv6[3], ipv6[4], ipv6[5]).To4()
	}
	return nil
}

// IsForbiddenIPv4 reports whether an IPv4 address is unsuitable for arbitrary
// outbound access (private, loopback, link-local, CGNAT, benchmarking,
// multicast, reserved, unspecified).
func IsForbiddenIPv4(ipv4 net.IP) bool {
	ipv4 = ipv4.To4()
	if ipv4 == nil {
		return true
	}
	switch {
	case ipv4[0] == 0:
		return true
	case ipv4[0] == 127:
		return true
	case ipv4[0] == 10:
		return true
	case ipv4[0] == 172 && ipv4[1]&0xf0 == 16:
		return true
	case ipv4[0] == 192 && ipv4[1] == 168:
		return true
	case ipv4[0] == 100 && ipv4[1]&0xc0 == 64: // 100.64.0.0/10 CGNAT
		return true
	case ipv4[0] == 169 && ipv4[1] == 254: // link-local / metadata
		return true
	case ipv4[0] == 198 && ipv4[1]&0xfe == 18: // 198.18.0.0/15 benchmarking
		return true
	case ipv4[0]&0xf0 == 224: // 224.0.0.0/4 multicast
		return true
	case ipv4[0]&0xf0 == 240: // 240.0.0.0/4 reserved + broadcast
		return true
	default:
		return false
	}
}

// IsForbiddenIP reports any address unsuitable for arbitrary outbound access
// (private, loopback, link-local, CGNAT, benchmarking, multicast, reserved,
// unspecified, and IPv4-embedded IPv6 forms).
func IsForbiddenIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if ipv4 := EmbeddedIPv4(ip); ipv4 != nil {
		return IsForbiddenIPv4(ipv4)
	}
	ipv6 := ip.To16()
	if ipv6 == nil {
		return true
	}
	return ipv6.IsLoopback() || ipv6.IsPrivate() || ipv6.IsLinkLocalUnicast() ||
		ipv6.IsLinkLocalMulticast() || ipv6.IsUnspecified() || ipv6.IsMulticast()
}

// IsAlwaysBlockedIP reports addresses that are never valid outbound targets,
// even when the host is explicitly allowlisted: unspecified, link-local
// (including cloud metadata), multicast and reserved/broadcast ranges.
func IsAlwaysBlockedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if ipv4 := EmbeddedIPv4(ip); ipv4 != nil {
		ipv4 = ipv4.To4()
		return ipv4[0] == 0 || (ipv4[0] == 169 && ipv4[1] == 254) ||
			ipv4[0]&0xf0 == 224 || ipv4[0]&0xf0 == 240
	}
	ipv6 := ip.To16()
	if ipv6 == nil {
		return true
	}
	return ipv6.IsLinkLocalUnicast() || ipv6.IsLinkLocalMulticast() ||
		ipv6.IsUnspecified() || ipv6.IsMulticast()
}

// BlockedIP applies the shared dial-time policy: always-blocked addresses are
// rejected; other forbidden ranges are rejected unless the host is explicitly
// allowlisted (allowPrivate).
func BlockedIP(ip net.IP, allowPrivate bool) bool {
	if ip == nil {
		return true
	}
	if IsAlwaysBlockedIP(ip) {
		return true
	}
	return IsForbiddenIP(ip) && !allowPrivate
}
