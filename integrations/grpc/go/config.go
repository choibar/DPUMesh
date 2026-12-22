package dmeshgo

import (
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
)

// PCIAddr must agree with the native process configuration.
var PCIAddr = os.Getenv("DPUMESH_PCI_ADDR")

// checkConfig reports an argument that disagrees with the process environment,
// which alone configures the channel. An empty argument names nothing.
func checkConfig(server, podIP, workload string) error {
	for _, setting := range []struct{ variable, argument, unset string }{
		{"DPUMESH_SERVER", server, "DPUMesh0"},
		{"DPUMESH_POD_IP", podIP, ""},
		{"DPUMESH_WORKLOAD", workload, ""},
		{"DPUMESH_PCI_ADDR", PCIAddr, ""},
	} {
		configured := os.Getenv(setting.variable)
		if configured == "" {
			configured = setting.unset
		}
		if setting.argument != "" && setting.argument != configured {
			return fmt.Errorf("dmesh: argument disagrees with process %s; configure it before opening the channel", setting.variable)
		}
	}
	return nil
}

// serviceAddress is the listener address of the target the process serves: the
// DPUMESH_SERVICE port, and the IP only when the target is an IPv4 literal, or
// without a target DPUMESH_PORT, which the native library serves on the Pod IP.
func serviceAddress() (*net.TCPAddr, error) {
	target := os.Getenv("DPUMESH_SERVICE")
	if target == "" {
		port, err := parsePort(os.Getenv("DPUMESH_PORT"))
		if err != nil {
			return nil, errors.New("dmesh: a listener needs DPUMESH_PORT or a DPUMESH_SERVICE \"<host>:<port>\" target")
		}
		return &net.TCPAddr{Port: port}, nil
	}
	host, portText, err := net.SplitHostPort(target)
	port, portErr := parsePort(portText)
	if err != nil || host == "" || portErr != nil {
		return nil, fmt.Errorf("dmesh: DPUMESH_SERVICE %q is not a \"<host>:<port>\" target", target)
	}
	return &net.TCPAddr{IP: net.ParseIP(host).To4(), Port: port}, nil
}

// checkServes checks that the process's DPUMESH_SERVICE target resolves to
// ip:port, the address the native library serves once the channel is open.
// Without a target only DPUMESH_PORT is checked: the library finds the Pod IP.
func checkServes(ip string, port int) error {
	target := os.Getenv("DPUMESH_SERVICE")
	if target == "" {
		if address, err := serviceAddress(); err != nil || address.Port != port {
			return fmt.Errorf("dmesh: DPUMESH_PORT %q is not port %d", os.Getenv("DPUMESH_PORT"), port)
		}
		return nil
	}
	host, portText, err := net.SplitHostPort(target)
	if err != nil || portText != strconv.Itoa(port) {
		return fmt.Errorf("dmesh: DPUMESH_SERVICE %q is not a target on port %d", target, port)
	}
	resolved, err := net.LookupHost(host)
	if err != nil {
		return fmt.Errorf("dmesh: DPUMESH_SERVICE %q: %w", target, err)
	}
	want := net.ParseIP(ip)
	for _, candidate := range resolved {
		if net.ParseIP(candidate).Equal(want) {
			return nil
		}
	}
	return fmt.Errorf("dmesh: DPUMESH_SERVICE %q does not resolve to %s", target, net.JoinHostPort(ip, portText))
}

func parsePort(text string) (int, error) {
	port, err := strconv.Atoi(text)
	if err == nil && (port < 1 || port > 65535) {
		err = fmt.Errorf("port %d is out of range", port)
	}
	return port, err
}
