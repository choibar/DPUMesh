package dialer

// Added by mesh-bench/dsb-choibar (not in the fork): the :authority of a service's gRPC calls.
//
// The fork dials consul://<consul>/srv-<service>; consul hands back the Service's DNS name (patch 4 of PATCHES.md),
// but gRPC takes the :authority from the dial target, so every call carries "srv-<service>". Istio's sidecar finds no
// Service by that name and passes the call through unrouted (no mTLS, none of the Service's routes or policies).
// With HR_AUTHORITY_SRV_<SERVICE>=<Service DNS name>:<port> the calls carry the name of the Service they go to.

import (
	"os"
	"strings"

	"google.golang.org/grpc"
)

// authority returns the WithAuthority option for a dial name (consul://host/srv-geo), or nil when its variable is unset.
func authority(name string) grpc.DialOption {
	svc := name[strings.LastIndex(name, "/")+1:]
	if a := os.Getenv("HR_AUTHORITY_" + strings.ToUpper(strings.ReplaceAll(svc, "-", "_"))); a != "" {
		return grpc.WithAuthority(a)
	}
	return nil
}
