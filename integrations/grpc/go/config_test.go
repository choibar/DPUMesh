package dmeshgo

import (
	"testing"
)

func TestListenerAddressMatchesServiceTarget(t *testing.T) {
	for _, c := range []struct {
		target, ip string
		port       int
		ok         bool
	}{
		{"10.96.0.15:9095", "10.96.0.15", 9095, true},
		{"localhost:9095", "127.0.0.1", 9095, true},
		{"10.96.0.15:9095", "10.96.0.16", 9095, false},
		{"10.96.0.15:9095", "10.96.0.15", 9096, false},
		{"echo", "10.96.0.15", 9095, false},
		{"", "10.96.0.15", 9095, false},
	} {
		t.Setenv("DPUMESH_SERVICE", c.target)
		t.Setenv("DPUMESH_PORT", "")
		if err := checkServes(c.ip, c.port); (err == nil) != c.ok {
			t.Errorf("checkServes(%s, %d) with DPUMESH_SERVICE=%q: %v", c.ip, c.port, c.target, err)
		}
	}
}

func TestServiceListenerNeedsNoAddress(t *testing.T) {
	for _, c := range []struct {
		target, addr string
		ok           bool
	}{
		{"echo:9095", ":9095", true},
		{"echo.prod.svc.cluster.local:9095", ":9095", true},
		{"10.96.0.15:9095", "10.96.0.15:9095", true},
		{"echo", "", false},
		{":9095", "", false},
		{"echo:0", "", false},
		{"echo:http", "", false},
		{"", "", false},
	} {
		t.Setenv("DPUMESH_SERVICE", c.target)
		t.Setenv("DPUMESH_PORT", "")
		addr, err := serviceAddress()
		if (err == nil) != c.ok || err == nil && addr.String() != c.addr {
			t.Errorf("serviceAddress() with DPUMESH_SERVICE=%q: %v, %v", c.target, addr, err)
		}
	}
}

// In a Pod a server sets only DPUMESH_PORT: the native library serves it on
// the Pod IP, which the adapter does not need to know.
func TestServicePortServesPodIP(t *testing.T) {
	for _, c := range []struct {
		service, port, addr string
		ok                  bool
	}{
		{"", "8080", ":8080", true},
		{"", "0", "", false},
		{"", "65536", "", false},
		{"", "http", "", false},
		{"10.96.0.15:9095", "8080", "10.96.0.15:9095", true}, // a target wins
	} {
		t.Setenv("DPUMESH_SERVICE", c.service)
		t.Setenv("DPUMESH_PORT", c.port)
		addr, err := serviceAddress()
		if (err == nil) != c.ok || err == nil && addr.String() != c.addr {
			t.Errorf("serviceAddress() with DPUMESH_SERVICE=%q DPUMESH_PORT=%q: %v, %v", c.service, c.port, addr, err)
		}
	}
	t.Setenv("DPUMESH_SERVICE", "")
	t.Setenv("DPUMESH_PORT", "8080")
	if err := checkServes("10.244.1.7", 8080); err != nil {
		t.Errorf("checkServes on DPUMESH_PORT: %v", err)
	}
	if err := checkServes("10.244.1.7", 8081); err == nil {
		t.Error("checkServes accepted a port other than DPUMESH_PORT")
	}
}
