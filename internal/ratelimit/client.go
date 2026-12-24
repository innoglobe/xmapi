package ratelimit

import (
	"net/http"
	"net/netip"
	"slices"
	"strings"
)

// Proxies are the networks of the proxies in front of the service. Only they are
// believed when they say who the client is.
type Proxies []netip.Prefix

func (p Proxies) contain(addr netip.Addr) bool {
	return slices.ContainsFunc(p, func(network netip.Prefix) bool { return network.Contains(addr) })
}

// ClientKey identifies the client of a request: by its address, or in IPv6 by its
// /64 network, because there every client has a whole network of addresses.
func (p Proxies) ClientKey(r *http.Request) netip.Prefix {
	addr := p.clientAddr(r)
	bits := 64
	if addr.Is4() {
		bits = 32
	}
	// This fails only without an address. All such requests share a bucket.
	key, _ := addr.Prefix(bits)
	return key
}

func (p Proxies) clientAddr(r *http.Request) netip.Addr {
	peer, _ := netip.ParseAddrPort(r.RemoteAddr)
	remote := peer.Addr().Unmap() // without Unmap, ::ffff:10.0.0.1 is not in 10.0.0.0/8
	if !p.contain(remote) {
		return remote
	}
	// Every proxy adds the address it was called from at the end. So only the
	// entries on the right are from our proxies; those on the left can be
	// anything that the client has sent.
	entries := strings.Split(strings.Join(r.Header.Values("X-Forwarded-For"), ","), ",")
	for _, entry := range slices.Backward(entries) {
		addr, err := netip.ParseAddr(strings.TrimSpace(entry))
		if err != nil {
			break
		}
		if addr = addr.Unmap(); !p.contain(addr) {
			return addr
		}
	}
	return remote
}
