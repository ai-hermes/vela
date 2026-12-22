package netguard

import (
	"net"
	"testing"
)

func TestForbiddenAndAlwaysBlockedIPs(t *testing.T) {
	forbidden := []string{
		"0.0.0.0", "0.1.2.3", "10.0.0.1", "100.64.0.1", "100.127.255.255",
		"127.0.0.1", "169.254.169.254", "172.16.0.1", "192.168.1.1",
		"198.18.0.1", "198.19.255.255", "224.0.0.1", "239.255.255.255",
		"240.0.0.1", "255.255.255.255", "::", "::1", "fc00::1", "fe80::1",
		"ff02::1", "::ffff:127.0.0.1", "::ffff:169.254.169.254",
		"64:ff9b::7f00:1", "64:ff9b::a9fe:a9fe", "64:ff9b::a00:1",
		"64:ff9b::a9fe:a9fe", "2002:7f00:1::", "2002:a9fe:a9fe::", "2002:a00:1::",
	}
	for _, raw := range forbidden {
		if !IsForbiddenIP(net.ParseIP(raw)) {
			t.Errorf("IsForbiddenIP(%s) = false, want true", raw)
		}
	}
	allowed := []string{"93.184.216.34", "8.8.8.8", "2606:2800:220:1:248:1893:25c8:1946", "64:ff9b::808:808", "2002:808:808::"}
	for _, raw := range allowed {
		if IsForbiddenIP(net.ParseIP(raw)) {
			t.Errorf("IsForbiddenIP(%s) = true, want false", raw)
		}
	}
}

func TestBlockedIPAlwaysBlocksMetadataEvenForAllowlistedHosts(t *testing.T) {
	always := []string{
		"0.0.0.0", "0.255.255.255", "169.254.169.254", "224.0.0.1", "239.255.255.255",
		"240.0.0.1", "255.255.255.255", "::", "fe80::1", "ff02::1",
		"::ffff:169.254.169.254", "64:ff9b::a9fe:a9fe", "2002:a9fe:a9fe::",
	}
	for _, raw := range always {
		if !BlockedIP(net.ParseIP(raw), true) {
			t.Errorf("BlockedIP(%s, allowPrivate=true) = false, want true", raw)
		}
		if !BlockedIP(net.ParseIP(raw), false) {
			t.Errorf("BlockedIP(%s, allowPrivate=false) = false, want true", raw)
		}
	}
	// Private/loopback ranges are allowed only for explicitly allowlisted hosts.
	allowlistedPrivate := []string{"127.0.0.1", "10.1.2.3", "192.168.1.1", "100.64.0.1", "198.18.0.1", "::1", "fc00::1"}
	for _, raw := range allowlistedPrivate {
		if !BlockedIP(net.ParseIP(raw), false) {
			t.Errorf("BlockedIP(%s, allowPrivate=false) = false, want true", raw)
		}
		if BlockedIP(net.ParseIP(raw), true) {
			t.Errorf("BlockedIP(%s, allowPrivate=true) = true, want false", raw)
		}
	}
}
