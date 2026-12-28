package wireguard

import (
	"net/netip"
	"sync"
	"testing"

	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/stretchr/testify/require"
)

func TestEndpointPeerUserLookup(t *testing.T) {
	ep := &Endpoint{}
	ep.setPeerUsers([]option.WireGuardPeer{
		{
			Name: "alice",
			AllowedIPs: badoption.Listable[netip.Prefix]{
				netip.MustParsePrefix("10.8.0.2/32"),
				netip.MustParsePrefix("fd00::2/128"),
			},
		},
		{
			Name: "lan-group",
			AllowedIPs: badoption.Listable[netip.Prefix]{
				netip.MustParsePrefix("10.8.1.0/24"),
			},
		},
		{
			Name: "lan-bob",
			AllowedIPs: badoption.Listable[netip.Prefix]{
				netip.MustParsePrefix("10.8.1.0/28"),
			},
		},
		{
			Name: "",
			AllowedIPs: badoption.Listable[netip.Prefix]{
				netip.MustParsePrefix("10.8.0.9/32"),
			},
		},
	})

	require.Equal(t, "alice", ep.lookupPeerUser(netip.MustParseAddr("10.8.0.2")))
	require.Equal(t, "alice", ep.lookupPeerUser(netip.MustParseAddr("::ffff:10.8.0.2")))
	require.Equal(t, "alice", ep.lookupPeerUser(netip.MustParseAddr("fd00::2")))
	require.Equal(t, "lan-bob", ep.lookupPeerUser(netip.MustParseAddr("10.8.1.5")))
	require.Equal(t, "lan-group", ep.lookupPeerUser(netip.MustParseAddr("10.8.1.200")))
	require.Equal(t, "", ep.lookupPeerUser(netip.MustParseAddr("10.8.0.9")))
	require.Equal(t, "", ep.lookupPeerUser(netip.MustParseAddr("10.8.99.1")))
	require.Equal(t, "", ep.lookupPeerUser(netip.Addr{}))
}

func TestEndpointPeerUserConcurrentAccess(t *testing.T) {
	ep := &Endpoint{}
	peersA := []option.WireGuardPeer{
		{Name: "alice", AllowedIPs: badoption.Listable[netip.Prefix]{netip.MustParsePrefix("10.8.0.2/32")}},
	}
	peersB := []option.WireGuardPeer{
		{Name: "bob", AllowedIPs: badoption.Listable[netip.Prefix]{netip.MustParsePrefix("10.8.0.2/32")}},
	}
	ep.setPeerUsers(peersA)

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 200 {
				if i%2 == 0 {
					ep.setPeerUsers(peersA)
				} else {
					ep.setPeerUsers(peersB)
				}
			}
		}()
	}
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			addr := netip.MustParseAddr("10.8.0.2")
			for range 500 {
				user := ep.lookupPeerUser(addr)
				require.Contains(t, []string{"alice", "bob"}, user)
			}
		}()
	}
	wg.Wait()
}

func TestEndpointPeerUserRemovalAndReassignment(t *testing.T) {
	ep := &Endpoint{}
	ep.setPeerUsers([]option.WireGuardPeer{
		{Name: "alice", AllowedIPs: badoption.Listable[netip.Prefix]{netip.MustParsePrefix("10.8.0.2/32")}},
		{Name: "bob", AllowedIPs: badoption.Listable[netip.Prefix]{netip.MustParsePrefix("10.8.0.3/32")}},
	})
	require.Equal(t, "alice", ep.lookupPeerUser(netip.MustParseAddr("10.8.0.2")))
	require.Equal(t, "bob", ep.lookupPeerUser(netip.MustParseAddr("10.8.0.3")))

	// Remove bob and reassign 10.8.0.2 to carol.
	ep.setPeerUsers([]option.WireGuardPeer{
		{Name: "carol", AllowedIPs: badoption.Listable[netip.Prefix]{netip.MustParsePrefix("10.8.0.2/32")}},
	})
	require.Equal(t, "carol", ep.lookupPeerUser(netip.MustParseAddr("10.8.0.2")))
	require.Equal(t, "", ep.lookupPeerUser(netip.MustParseAddr("10.8.0.3")))
}
