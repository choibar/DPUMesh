package dmeshgrpc

import (
	"fmt"
	"net"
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

const roundRobin = `{"loadBalancingConfig":[{"round_robin":{}}]}`

const connPrefix = "conn/"

type scaleTarget struct {
	count     int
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
	targets map[string]*scaleTarget
}{targets: make(map[string]*scaleTarget)}

type scaleResolver struct {
	targets            []string
	useTargetAuthority bool
	cc                 resolver.ClientConn
}

func (*scaleResolver) ResolveNow(resolver.ResolveNowOptions) {}

func (r *scaleResolver) Close() {
	scaling.Lock()
	for _, target := range r.targets {
		delete(scaling.targets[target].resolvers, r)
	}
	scaling.Unlock()
}

// Build and applyScale serialize updates with scaling.apply. Read all counts
// under scaling's state lock, then drop it before calling back into gRPC, which
// may close a resolver while it holds its own lock.
func (r *scaleResolver) push() {
	var addresses []resolver.Address
	scaling.Lock()
	for _, target := range r.targets {
		streams := scaleAddresses(target, scaling.targets[target].count)
		if r.useTargetAuthority {
			for i := range streams {
				streams[i].ServerName = target
			}
		}
		addresses = append(addresses, streams...)
	}
	scaling.Unlock()
	config := roundRobin
	if len(r.targets) > 1 {
		config = vipRoundRobinConfig
	}
	_ = r.cc.UpdateState(resolver.State{
		Addresses:     addresses,
		ServiceConfig: r.cc.ParseServiceConfig(config),
	})
}

func scaleAddresses(target string, count int) []resolver.Address {
	if count < 1 {
		count = 1
	}
	out := make([]resolver.Address, count)
	for k := range out {
		addr := target
		if k > 0 {
			addr = connPrefix + strconv.Itoa(k) + "/" + target
		}
		out[k] = resolver.Address{Addr: addr}
	}
	return out
}

// scaleBuilder builds the scale resolver for Scheme, single VIP targets in
// passthrough or DNS, and the VIP lists used by OB's static resolver.
type scaleBuilder struct{ scheme string }

func (b scaleBuilder) Scheme() string {
	if b.scheme == "" {
		return Scheme
	}
	return b.scheme
}

// serviceAddress reports whether target is "<ip>:<port>" with a literal IP.
func serviceAddress(target string) bool {
	host, _, err := net.SplitHostPort(target)
	if err != nil || net.ParseIP(host) == nil {
		return false
	}
	_, err = splitTarget(target)
	return err == nil
}

func (b scaleBuilder) Build(t resolver.Target, cc resolver.ClientConn, opts resolver.BuildOptions) (resolver.Resolver, error) {
	target := t.Endpoint()
	targets := []string{target}
	if b.scheme == "static" {
		targets = staticServiceAddresses(target)
	} else if b.scheme != "" && !serviceAddress(target) {
		targets = nil
	}
	if len(targets) == 0 {
		// The application's registered resolver handles targets outside this VIP format.
		if g := resolver.Get(b.scheme); g != nil {
			return g.Build(t, cc, opts)
		}
		return nil, fmt.Errorf("dmeshgrpc: no resolver for scheme %q", b.scheme)
	}
	if b.scheme == "" {
		if _, err := splitTarget(target); err != nil {
			return nil, err
		}
	}
	r := &scaleResolver{targets: targets, useTargetAuthority: b.scheme == "static", cc: cc}
	scaling.apply.Lock()
	defer scaling.apply.Unlock()
	scaling.Lock()
	for _, vip := range targets {
		st := scaling.targets[vip]
		if st == nil {
			st = &scaleTarget{count: 1, resolvers: make(map[*scaleResolver]struct{})}
			scaling.targets[vip] = st
		}
		st.resolvers[r] = struct{}{}
	}
	scaling.Unlock()
	r.push()
	return r, nil
}

func staticServiceAddresses(endpoint string) []string {
	var addresses []string
	seen := make(map[string]bool)
	for _, entry := range strings.Split(endpoint, ",") {
		address := strings.TrimSpace(entry)
		if address == "" {
			continue
		}
		if !serviceAddress(address) {
			return nil
		}
		if !seen[address] {
			seen[address] = true
			addresses = append(addresses, address)
		}
	}
	return addresses
}

// applyScale sets target's stream count for every ClientConn of it and
// returns how many there are. A SCALE older than the last applied one (seq
// wraps) changes nothing.
func applyScale(target string, count int, seq uint32) int {
	if count < 1 {
		count = 1
	}
	scaling.apply.Lock()
	defer scaling.apply.Unlock()
	scaling.Lock()
	st := scaling.targets[target]
	if st == nil {
		st = &scaleTarget{count: 1, resolvers: make(map[*scaleResolver]struct{})}
		scaling.targets[target] = st
	}
	if st.seq != 0 && int32(seq-st.seq) <= 0 {
		n := len(st.resolvers)
		scaling.Unlock()
		return n
	}
	st.seq, st.count = seq, count
	rs := make([]*scaleResolver, 0, len(st.resolvers))
	for r := range st.resolvers {
		rs = append(rs, r)
	}
	scaling.Unlock()
	for _, r := range rs {
		r.push()
	}
	return len(rs)
}

// dialAddress strips a "conn/<k>/" stream prefix.
func dialAddress(addr string) (string, error) {
	rest, ok := strings.CutPrefix(addr, connPrefix)
	if !ok {
		return addr, nil
	}
	i := strings.IndexByte(rest, '/')
	if i <= 0 {
		return "", fmt.Errorf("dmeshgrpc: malformed stream address %q", addr)
	}
	if _, err := strconv.Atoi(rest[:i]); err != nil {
		return "", fmt.Errorf("dmeshgrpc: malformed stream address %q", addr)
	}
	return rest[i+1:], nil
}

func splitTarget(addr string) (int, error) {
	_, p, err := net.SplitHostPort(addr)
	if err != nil {
		return 0, err
	}
	port, err := strconv.Atoi(p)
	if err != nil || port < 1 || port > 65535 {
		return 0, fmt.Errorf("dmeshgrpc: %q has no valid port", addr)
	}
	return port, nil
}
