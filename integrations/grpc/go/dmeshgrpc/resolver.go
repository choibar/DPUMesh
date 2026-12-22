package dmeshgrpc

import (
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"

	"google.golang.org/grpc/resolver"
)

// Scheme names DPUMesh targets that follow the DPU's flow scaling:
// "dmesh:///<ip>:<port>". The resolver gives a ClientConn one address per
// stream the DPU asks it to keep to the target (SCALE), and round_robin
// spreads RPCs over the streams that are READY. Address 0 is the target
// itself; address k > 0 is "conn/<k>/<target>", which Dial opens as another
// stream to the same target.
const Scheme = "dmesh"

// staticScheme lists several targets, as Online Boutique's own resolver does.
const staticScheme = "static"

const roundRobinConfig = `{"loadBalancingConfig":[{"round_robin":{}}]}`

const streamPrefix = "conn/"

// targetScale is the DPU's request for one target and the resolvers that
// follow it.
type targetScale struct {
	streams   int
	seq       uint32 // last SCALE applied; 0 = none yet
	resolvers map[*scaleResolver]struct{}
}

// scaling is the process's scale state per target, shared by every ClientConn
// of that target: one built later starts at the current count.
var scaling = struct {
	sync.Mutex
	// apply serializes state pushes, so ClientConns see SCALEs in order. It
	// is never taken by Close, which gRPC may call while holding its own locks.
	apply   sync.Mutex
	targets map[string]*targetScale
}{targets: make(map[string]*targetScale)}

// scaleOfLocked returns target's state, one stream until the first SCALE.
// Requires scaling's lock.
func scaleOfLocked(target string) *targetScale {
	scale := scaling.targets[target]
	if scale == nil {
		scale = &targetScale{streams: 1, resolvers: make(map[*scaleResolver]struct{})}
		scaling.targets[target] = scale
	}
	return scale
}

// applyScale sets target's stream count for every ClientConn of it and
// returns how many there are. A SCALE older than the last applied one (seq
// wraps) changes nothing.
func applyScale(target string, count int, seq uint32) int {
	scaling.apply.Lock()
	defer scaling.apply.Unlock()
	scaling.Lock()
	scale := scaleOfLocked(target)
	if scale.seq != 0 && int32(seq-scale.seq) <= 0 {
		defer scaling.Unlock()
		return len(scale.resolvers)
	}
	scale.seq, scale.streams = seq, max(count, 1)
	resolvers := make([]*scaleResolver, 0, len(scale.resolvers))
	for r := range scale.resolvers {
		resolvers = append(resolvers, r)
	}
	scaling.Unlock()
	for _, r := range resolvers {
		r.push()
	}
	return len(resolvers)
}

type scaleResolver struct {
	targets []string
	// The target is each address's ServerName: the authority of its RPCs and
	// what vipPicker groups streams by.
	useTargetAuthority bool
	clientConn         resolver.ClientConn
}

func (*scaleResolver) ResolveNow(resolver.ResolveNowOptions) {}

func (r *scaleResolver) Close() {
	scaling.Lock()
	for _, target := range r.targets {
		delete(scaling.targets[target].resolvers, r)
	}
	scaling.Unlock()
}

// push gives the ClientConn one address per stream. Its callers serialize
// updates with scaling.apply. It reads all counts under scaling's state lock,
// then drops it before calling back into gRPC, which may close a resolver
// while it holds its own lock.
func (r *scaleResolver) push() {
	var addresses []resolver.Address
	scaling.Lock()
	for _, target := range r.targets {
		for stream := range scaling.targets[target].streams {
			address := resolver.Address{Addr: streamAddress(target, stream)}
			if r.useTargetAuthority {
				address.ServerName = target
			}
			addresses = append(addresses, address)
		}
	}
	scaling.Unlock()
	config := roundRobinConfig
	if len(r.targets) > 1 {
		config = vipRoundRobinConfig
	}
	_ = r.clientConn.UpdateState(resolver.State{
		Addresses:     addresses,
		ServiceConfig: r.clientConn.ParseServiceConfig(config),
	})
}

// scaleBuilder builds the scale resolver for targets of its scheme: any
// "<ip>:<port>" or "<name>:<port>" of Scheme, a single VIP in passthrough or
// DNS, and a VIP list in static.
type scaleBuilder struct{ scheme string }

func (b scaleBuilder) Scheme() string { return b.scheme }

func (b scaleBuilder) Build(target resolver.Target, cc resolver.ClientConn, opts resolver.BuildOptions) (resolver.Resolver, error) {
	targets, err := b.scaledTargets(target.Endpoint())
	if err != nil {
		return nil, err
	}
	if len(targets) == 0 {
		// The application's registered resolver handles targets outside this VIP format.
		if registered := resolver.Get(b.scheme); registered != nil {
			return registered.Build(target, cc, opts)
		}
		return nil, fmt.Errorf("dmeshgrpc: no resolver for scheme %q", b.scheme)
	}
	r := &scaleResolver{targets: targets, useTargetAuthority: b.scheme == staticScheme, clientConn: cc}
	scaling.apply.Lock()
	defer scaling.apply.Unlock()
	scaling.Lock()
	for _, target := range targets {
		scaleOfLocked(target).resolvers[r] = struct{}{}
	}
	scaling.Unlock()
	r.push()
	return r, nil
}

// scaledTargets returns the targets of endpoint this resolver scales: none
// when the endpoint is left to the scheme's own resolver.
func (b scaleBuilder) scaledTargets(endpoint string) ([]string, error) {
	if b.scheme == Scheme {
		_, _, err := splitTarget(endpoint)
		return []string{endpoint}, err
	}
	if b.scheme == staticScheme {
		return staticServiceAddresses(endpoint), nil
	}
	if !isServiceAddress(endpoint) {
		return nil, nil
	}
	return []string{endpoint}, nil
}

// staticServiceAddresses splits a list of service addresses, or returns nil
// when an entry is something else.
func staticServiceAddresses(endpoint string) []string {
	var addresses []string
	for _, entry := range strings.Split(endpoint, ",") {
		address := strings.TrimSpace(entry)
		if address == "" || slices.Contains(addresses, address) {
			continue
		}
		if !isServiceAddress(address) {
			return nil
		}
		addresses = append(addresses, address)
	}
	return addresses
}

// isServiceAddress reports whether target is "<ip>:<port>" with a literal IP.
func isServiceAddress(target string) bool {
	host, _, err := splitTarget(target)
	return err == nil && net.ParseIP(host) != nil
}

func splitTarget(target string) (host string, port int, err error) {
	host, portText, err := net.SplitHostPort(target)
	if err != nil {
		return "", 0, err
	}
	port, err = strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return "", 0, fmt.Errorf("dmeshgrpc: %q has no valid port", target)
	}
	return host, port, nil
}

// streamAddress names a target's stream, and streamTarget is its inverse.
func streamAddress(target string, stream int) string {
	if stream == 0 {
		return target
	}
	return streamPrefix + strconv.Itoa(stream) + "/" + target
}

func streamTarget(address string) (string, error) {
	rest, hasPrefix := strings.CutPrefix(address, streamPrefix)
	if !hasPrefix {
		return address, nil
	}
	stream, target, hasTarget := strings.Cut(rest, "/")
	if _, err := strconv.Atoi(stream); err != nil || !hasTarget {
		return "", fmt.Errorf("dmeshgrpc: malformed stream address %q", address)
	}
	return target, nil
}
