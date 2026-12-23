package dmeshgrpc

import (
	"sync/atomic"

	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/balancer/base"
)

const vipRoundRobinName = "dmesh_vip_round_robin"
const vipRoundRobinConfig = `{"loadBalancingConfig":[{"` + vipRoundRobinName + `":{}}]}`

func init() {
	balancer.Register(base.NewBalancerBuilder(vipRoundRobinName, vipPickerBuilder{}, base.Config{HealthCheck: true}))
}

type vipPickerBuilder struct{}

func (vipPickerBuilder) Build(info base.PickerBuildInfo) balancer.Picker {
	if len(info.ReadySCs) == 0 {
		return base.NewErrPicker(balancer.ErrNoSubConnAvailable)
	}

	// The static resolver keeps the original VIP as ServerName on every
	// connection to it, including addresses with a conn/<k>/ prefix.
	byVIP := make(map[string][]balancer.SubConn)
	for connection, ready := range info.ReadySCs {
		vip := ready.Address.ServerName
		byVIP[vip] = append(byVIP[vip], connection)
	}
	picker := &vipPicker{groups: make([][]balancer.SubConn, 0, len(byVIP))}
	for _, connections := range byVIP {
		picker.groups = append(picker.groups, connections)
	}
	return picker
}

type vipPicker struct {
	// gRPC may call Pick concurrently. The groups are immutable once published.
	groups [][]balancer.SubConn
	picks  atomic.Uint64
}

func (p *vipPicker) Pick(balancer.PickInfo) (balancer.PickResult, error) {
	pick := p.picks.Add(1) - 1
	vipCount := uint64(len(p.groups))
	connections := p.groups[pick%vipCount]
	// Each complete pass over the VIPs advances the connection within each VIP.
	round := pick / vipCount
	return balancer.PickResult{SubConn: connections[round%uint64(len(connections))]}, nil
}
