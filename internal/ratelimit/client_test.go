package ratelimit

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
)

func TestClientKey(t *testing.T) {
	t.Parallel()
	proxies := Proxies{netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("2001:db8:ffff::/48")}
	const direct, proxy = "203.0.113.9:1234", "10.0.0.1:1234"
	tests := []struct {
		name, remote string
		forwarded    []string // one entry per header
		want         string
	}{
		{"direct", direct, nil, "203.0.113.9/32"},
		{"direct with a forged header", direct, []string{"1.1.1.1"}, "203.0.113.9/32"},
		{"direct IPv6", "[2001:db8:1:2:3:4:5:6]:1234", nil, "2001:db8:1:2::/64"},
		{"direct IPv4 written as IPv6", "[::ffff:203.0.113.9]:1234", nil, "203.0.113.9/32"},
		{"direct link-local", "[fe80::1%eth0]:1234", nil, "fe80::/64"},
		{"no address", "@", nil, "invalid Prefix"},

		{"one proxy", proxy, []string{"1.1.1.1"}, "1.1.1.1/32"},
		{"IPv6 behind a proxy", proxy, []string{"2001:db8:1:2:3:4:5:6"}, "2001:db8:1:2::/64"},
		{"behind an IPv6 proxy", "[2001:db8:ffff::1]:1234", []string{"1.1.1.1"}, "1.1.1.1/32"},
		{"proxy written as IPv6", "[::ffff:10.0.0.1]:1234", []string{"1.1.1.1"}, "1.1.1.1/32"},
		{"client written as IPv6", proxy, []string{"::ffff:1.1.1.1"}, "1.1.1.1/32"},
		{"several proxies", proxy, []string{"1.1.1.1, 10.0.0.3,10.0.0.2"}, "1.1.1.1/32"},
		{"several headers", proxy, []string{"8.8.8.8, 1.1.1.1", "10.0.0.3", "10.0.0.2"}, "1.1.1.1/32"},
		{"inner proxy written as IPv6", proxy, []string{"1.1.1.1, ::ffff:10.0.0.2"}, "1.1.1.1/32"},
		{"forged entry on the left", proxy, []string{"8.8.8.8, 1.1.1.1"}, "1.1.1.1/32"},
		{"forged proxy on the left", proxy, []string{"10.0.0.9, 1.1.1.1"}, "1.1.1.1/32"},
		{"forged header in front", proxy, []string{"8.8.8.8", "1.1.1.1"}, "1.1.1.1/32"},
		{"garbage on the left", proxy, []string{"<script>, 1.1.1.1"}, "1.1.1.1/32"},

		{"no header", proxy, nil, "10.0.0.1/32"},
		{"empty header", proxy, []string{""}, "10.0.0.1/32"},
		{"only proxies", proxy, []string{"10.0.0.3, 10.0.0.2"}, "10.0.0.1/32"},
		{"garbage", proxy, []string{"unknown"}, "10.0.0.1/32"},
		{"garbage on the way", proxy, []string{"1.1.1.1, unknown, 10.0.0.2"}, "10.0.0.1/32"},
		{"nothing on the right", proxy, []string{"1.1.1.1,"}, "10.0.0.1/32"},
		{"with a port", proxy, []string{"1.1.1.1:80"}, "1.1.1.1/32"},
		{"IPv6 with a port", proxy, []string{"[2001:db8:1:2:3:4:5:6]:80, 10.0.0.2:81"}, "2001:db8:1:2::/64"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			r.RemoteAddr = tt.remote
			for _, value := range tt.forwarded {
				r.Header.Add("X-Forwarded-For", value)
			}
			if got := proxies.ClientKey(r).String(); got != tt.want {
				t.Errorf("client = %s, want %s", got, tt.want)
			}
		})
	}
}

func TestNoProxyIsTrustedByDefault(t *testing.T) {
	t.Parallel()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	r.RemoteAddr = "127.0.0.1:1234"
	r.Header.Set("X-Forwarded-For", "1.1.1.1")
	if got := (Proxies{}).ClientKey(r).String(); got != "127.0.0.1/32" {
		t.Errorf("client = %s, want the address of the connection", got)
	}
}
