// Package bench is what the gRPC programs under cmd share: a protoc-free echo
// service over a passthrough codec, connection-close tracking, and the
// configuration and statistics helpers. It does not depend on dmeshgo, whose
// own tests use it.
package bench

import (
	"errors"
	"os"
	"strconv"
	"time"
)

// EnvInt returns the environment variable's positive value, or fallback.
func EnvInt(variable string, fallback int) int {
	if value, err := strconv.Atoi(os.Getenv(variable)); err == nil && value > 0 {
		return value
	}
	return fallback
}

// ServiceAddress is the service address a client dials over DPUMesh.
func ServiceAddress() (ip string, port int, err error) {
	ip = os.Getenv("DPUMESH_SERVICE_IP")
	port, err = strconv.Atoi(os.Getenv("DPUMESH_SERVICE_PORT"))
	if err != nil || ip == "" || port < 1 || port > 65535 {
		return "", 0, errors.New("DPUMESH_SERVICE_IP and DPUMESH_SERVICE_PORT select the service address")
	}
	return ip, port, nil
}

// Percentile returns the fraction quantile of sorted, or 0 when it is empty.
func Percentile(sorted []time.Duration, fraction float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[int(fraction*float64(len(sorted)-1))]
}
