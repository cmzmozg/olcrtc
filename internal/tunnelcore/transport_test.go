package tunnelcore

import (
	"net"
	"net/netip"
	"testing"

	"github.com/openlibrecommunity/olcrtc/internal/transport"
)

// ai-generated: extend role projection coverage to the server UDP receive budget.
func TestBuildTransportConfigPreservesRoleFields(t *testing.T) {
	resolver := &net.Resolver{PreferGo: true}
	onData := func([]byte) {}
	onPeerData := func(string, []byte) {}
	cfg := BuildTransportConfig(LinkConfig{
		Provider: "provider", RoomURL: "room", Engine: "engine", URL: "url",
		Token: "token", ProviderToken: "auth-token", ChannelID: "channel",
		DNSServer: "dns", Traffic: transport.TrafficConfig{MaxPayloadSize: 4096},
	}, LinkRoleConfig{
		DeviceID: "device", OnData: onData, OnPeerData: onPeerData,
		Resolver: resolver, ProxyAddr: "proxy", ProxyPort: 1080,
		RequireTargetedPeer: true, DefaultICE: "tcp",
		UDPReadBuffer: 1 << 20,
	})
	if cfg.DeviceID != "device" || cfg.Resolver != resolver || !cfg.RequireTargetedPeer || cfg.DefaultICE != "tcp" {
		t.Fatalf("role config = %+v", cfg)
	}
	if cfg.OnData == nil || cfg.OnPeerData == nil || cfg.ProxyAddr != "proxy" || cfg.ProxyPort != 1080 {
		t.Fatalf("role callbacks/proxy = %+v", cfg)
	}
	if cfg.Provider != "provider" || cfg.RoomURL != "room" || cfg.Traffic.MaxPayloadSize != 4096 {
		t.Fatalf("shared config = %+v", cfg)
	}
	if cfg.UDPReadBuffer != 1<<20 || cfg.EngineConfig().UDPReadBuffer != 1<<20 {
		t.Fatal("server UDP budget did not reach the engine builder")
	}
	if got := BuildTransportConfig(LinkConfig{}, LinkRoleConfig{}); got.UDPReadBuffer != 0 {
		t.Fatal("client defaults changed the UDP budget")
	}
}

// ai-generated: net.ice_local_ip crosses the shared link config.
func TestBuildTransportConfigCarriesTheICELocalIP(t *testing.T) {
	local := netip.MustParseAddr("192.0.2.10")
	if got := BuildTransportConfig(LinkConfig{ICELocalIP: local}, LinkRoleConfig{}).ICELocalIP; got != local {
		t.Fatalf("ICELocalIP = %v, want %v", got, local)
	}
}
