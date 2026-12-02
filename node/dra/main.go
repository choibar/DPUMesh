// dpumesh-dra: the node's DRA driver for host SFs (function.dpumesh.io).
//
// Each host SF of the DPU's PF is one device, sf-<vhca>. The scheduler gives
// a Pod one through its ResourceClaim and the controller turns the allocation
// into the signed function= record by which the DPU names every session on
// that SF. This driver only gates time, never identity:
//
//   - prepare: the claim's SF leaves the published pool, and the Pod's
//     containers start only after the DPU answers that a session on the SF
//     now registers as this Pod (FUNCTION_READY);
//   - unprepare: the DPU ends the Pod's use of the SF (FUNCTION_RELEASE), and
//     the SF returns to the pool only once the DPU reports it released, so a
//     reused SF never carries the previous Pod's sessions or binding.
//
// The container gets the SF's uverbs node, DPUMESH_DEV and read-only library
// mounts through CDI: no privilege, no host path in the Pod spec.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/dynamic-resource-allocation/kubeletplugin"
	"k8s.io/dynamic-resource-allocation/resourceslice"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
)

const (
	driverName = "function.dpumesh.io"
	cdiKind    = "dpumesh.io/function"
)

type config struct {
	nodeName, kubeconfig, lister, parent string
	cdiDir, stateFile                    string
	mounts                               []string
	dpuAddress, dpuServerName            string
	ca, cert, key                        string
	readyTimeout, releaseTimeout         time.Duration
}

// claimState is what unprepare needs after the claim may be gone.
type claimState struct {
	Namespace string   `json:"namespace"`
	Name      string   `json:"name"`
	PodUID    string   `json:"podUID"`
	Vhcas     []uint16 `json:"vhcas"`
	Releasing bool     `json:"releasing"`
}

type driver struct {
	cfg       config
	dpu       *dpuControl
	functions map[uint16]hostFunction
	helper    *kubeletplugin.Helper

	mu     sync.Mutex
	claims map[types.UID]*claimState
}

func main() {
	var cfg config
	var mounts string
	klog.InitFlags(nil)
	flag.StringVar(&cfg.nodeName, "node-name", os.Getenv("NODE_NAME"), "this node's Kubernetes name")
	flag.StringVar(&cfg.kubeconfig, "kubeconfig", "", "kubeconfig (default: in-cluster)")
	flag.StringVar(&cfg.lister, "functions-bin", "/usr/local/bin/dpumesh-functions", "dpumesh-functions binary")
	flag.StringVar(&cfg.parent, "parent-pci", "", "only SFs of this PF (PCI address, e.g. 0000:0b:00.1)")
	flag.StringVar(&cfg.cdiDir, "cdi-dir", "/var/run/cdi", "CDI spec directory the runtime reads")
	flag.StringVar(&cfg.stateFile, "state-file", "/var/lib/dpumesh-dra/claims.json", "prepared claims")
	flag.StringVar(&mounts, "mounts", "", "comma list of host[:container] paths mounted read-only")
	flag.StringVar(&cfg.dpuAddress, "dpu-address", "192.168.100.2:4791", "DPU local control address")
	flag.StringVar(&cfg.dpuServerName, "dpu-server-name", "", "name in the DPU's server certificate")
	flag.StringVar(&cfg.ca, "ca", "/etc/dpumesh/local-tls/ca.crt", "CA of the DPU's certificate")
	flag.StringVar(&cfg.cert, "cert", "/etc/dpumesh/local-tls/node.crt", "node client certificate")
	flag.StringVar(&cfg.key, "key", "/etc/dpumesh/local-tls/node.key", "node client key")
	flag.DurationVar(&cfg.readyTimeout, "ready-timeout", 30*time.Second, "prepare waits this long for the DPU")
	flag.DurationVar(&cfg.releaseTimeout, "release-timeout", 5*time.Second, "unprepare waits this long, then releases in the background")
	flag.Parse()
	for _, m := range strings.Split(mounts, ",") {
		if m != "" {
			cfg.mounts = append(cfg.mounts, m)
		}
	}
	if cfg.nodeName == "" || cfg.dpuServerName == "" {
		klog.Fatal("--node-name and --dpu-server-name are required")
	}
	if err := run(cfg); err != nil {
		klog.Fatal(err)
	}
}

func run(cfg config) error {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	rc, err := restConfig(cfg.kubeconfig)
	if err != nil {
		return err
	}
	client, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return err
	}
	dpu, err := newDPUControl(cfg.dpuAddress, cfg.dpuServerName, cfg.ca, cfg.cert, cfg.key)
	if err != nil {
		return err
	}
	found, err := discoverFunctions(cfg.lister, cfg.parent)
	if err != nil {
		return err
	}
	d := &driver{cfg: cfg, dpu: dpu, functions: map[uint16]hostFunction{}, claims: map[types.UID]*claimState{}}
	for _, f := range found {
		d.functions[f.Vhca] = f
	}
	if err := d.load(); err != nil {
		return err
	}
	klog.Infof("%d host SFs, %d claims held from before", len(d.functions), len(d.claims))

	// The helper listens in the kubelet's plugin directory but does not make it.
	for _, dir := range []string{cfg.cdiDir, filepath.Join(kubeletplugin.KubeletPluginsDir, driverName)} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	helper, err := kubeletplugin.Start(ctx, d,
		kubeletplugin.KubeClient(client), kubeletplugin.NodeName(cfg.nodeName),
		kubeletplugin.DriverName(driverName))
	if err != nil {
		return err
	}
	d.helper = helper
	defer helper.Stop()
	if err := d.publish(ctx); err != nil {
		return err
	}
	go d.background(ctx)
	<-ctx.Done()
	return nil
}

func restConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig != "" {
		return clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	return rest.InClusterConfig()
}

// publish offers every SF that no claim holds and none is being released.
func (d *driver) publish(ctx context.Context) error {
	d.mu.Lock()
	held := map[uint16]bool{}
	for _, c := range d.claims {
		for _, v := range c.Vhcas {
			held[v] = true
		}
	}
	var devices []resourceapi.Device
	for vhca, f := range d.functions {
		if held[vhca] {
			continue
		}
		devices = append(devices, resourceapi.Device{
			Name: f.deviceName(),
			Attributes: map[resourceapi.QualifiedName]resourceapi.DeviceAttribute{
				"vhca":   {IntValue: ptr.To(int64(f.Vhca))},
				"sfnum":  {IntValue: ptr.To(int64(f.SFNum))},
				"ibdev":  {StringValue: ptr.To(f.IBDev)},
				"parent": {StringValue: ptr.To(f.Parent)},
			},
		})
	}
	d.mu.Unlock()
	sort.Slice(devices, func(i, j int) bool { return devices[i].Name < devices[j].Name })
	return d.helper.PublishResources(ctx, resourceslice.DriverResources{
		Pools: map[string]resourceslice.Pool{d.cfg.nodeName: {Slices: []resourceslice.Slice{{Devices: devices}}}},
	})
}

func (d *driver) PrepareResourceClaims(ctx context.Context, claims []*resourceapi.ResourceClaim) (map[types.UID]kubeletplugin.PrepareResult, error) {
	result := map[types.UID]kubeletplugin.PrepareResult{}
	for _, claim := range claims {
		result[claim.UID] = d.prepare(ctx, claim)
	}
	return result, nil
}

func (d *driver) prepare(ctx context.Context, claim *resourceapi.ResourceClaim) kubeletplugin.PrepareResult {
	fail := func(format string, args ...any) kubeletplugin.PrepareResult {
		err := fmt.Errorf(format, args...)
		klog.Errorf("prepare %s/%s: %v", claim.Namespace, claim.Name, err)
		return kubeletplugin.PrepareResult{Err: err}
	}
	if claim.Status.Allocation == nil {
		return fail("not allocated")
	}
	var pods []string
	for _, consumer := range claim.Status.ReservedFor {
		if consumer.Resource == "pods" && consumer.APIGroup == "" {
			pods = append(pods, string(consumer.UID))
		}
	}
	// One SF is one Pod's identity; a shared claim gets none.
	if len(pods) != 1 {
		return fail("reserved for %d Pods; an SF serves exactly one", len(pods))
	}
	podUID := pods[0]
	var results []resourceapi.DeviceRequestAllocationResult
	var vhcas []uint16
	for _, r := range claim.Status.Allocation.Devices.Results {
		if r.Driver != driverName {
			continue
		}
		var vhca uint16
		if _, err := fmt.Sscanf(r.Device, "sf-%d", &vhca); err != nil || r.Pool != d.cfg.nodeName {
			return fail("device %s/%s is not one of this node's SFs", r.Pool, r.Device)
		}
		if _, ok := d.functions[vhca]; !ok {
			return fail("SF %d is not on this node", vhca)
		}
		results = append(results, r)
		vhcas = append(vhcas, vhca)
	}
	if len(results) == 0 {
		return kubeletplugin.PrepareResult{}
	}

	// Hold the SFs before anything else: from here on the scheduler cannot
	// offer them to another claim, whatever happens to this one.
	d.mu.Lock()
	for uid, other := range d.claims {
		for _, held := range other.Vhcas {
			for _, v := range vhcas {
				if held == v && uid != claim.UID {
					d.mu.Unlock()
					return fail("SF %d is still held by claim %s/%s", v, other.Namespace, other.Name)
				}
			}
		}
	}
	d.claims[claim.UID] = &claimState{Namespace: claim.Namespace, Name: claim.Name, PodUID: podUID, Vhcas: vhcas}
	err := d.saveLocked()
	d.mu.Unlock()
	if err != nil {
		return fail("state: %v", err)
	}
	if err := d.publish(ctx); err != nil {
		return fail("withholding the SF: %v", err)
	}

	for _, vhca := range vhcas {
		if err := d.waitReady(ctx, vhca, podUID); err != nil {
			return fail("SF %d for Pod %s: %v", vhca, podUID, err)
		}
	}
	var devices []kubeletplugin.Device
	for i, r := range results {
		id, err := d.writeCDI(claim.UID, i, d.functions[vhcas[i]])
		if err != nil {
			return fail("CDI: %v", err)
		}
		devices = append(devices, kubeletplugin.Device{
			Requests: []string{r.Request}, PoolName: r.Pool, DeviceName: r.Device, CDIDeviceIDs: []string{id},
		})
	}
	klog.Infof("prepared %s/%s: Pod %s on SFs %v", claim.Namespace, claim.Name, podUID, vhcas)
	return kubeletplugin.PrepareResult{Devices: devices}
}

// waitReady returns once the DPU registers sessions on the SF as the Pod: its
// topology binds them and no earlier Pod's session remains.
func (d *driver) waitReady(ctx context.Context, vhca uint16, podUID string) error {
	deadline := time.Now().Add(d.cfg.readyTimeout)
	for {
		err := d.dpu.Ready(vhca, podUID)
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("DPU not ready: %v", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func (d *driver) UnprepareResourceClaims(ctx context.Context, claims []kubeletplugin.NamespacedObject) (map[types.UID]error, error) {
	result := map[types.UID]error{}
	for _, claim := range claims {
		d.mu.Lock()
		state := d.claims[claim.UID]
		if state != nil {
			state.Releasing = true
			_ = d.saveLocked()
		}
		d.mu.Unlock()
		for i := 0; i < 16; i++ {
			_ = os.Remove(d.cdiPath(claim.UID, i))
		}
		result[claim.UID] = nil
		if state == nil {
			continue
		}
		// The Pod is gone from the kubelet's view; its SF stays out of the
		// pool until the DPU confirms, here or in the background.
		deadline := time.Now().Add(d.cfg.releaseTimeout)
		for !d.release(ctx, claim.UID) && time.Now().Before(deadline) {
			time.Sleep(200 * time.Millisecond)
		}
	}
	return result, nil
}

// release asks the DPU to end the claim's SFs; on success the claim is
// forgotten and its SFs offered again. Returns whether it is done.
func (d *driver) release(ctx context.Context, uid types.UID) bool {
	d.mu.Lock()
	state := d.claims[uid]
	d.mu.Unlock()
	if state == nil {
		return true
	}
	for _, vhca := range state.Vhcas {
		if err := d.dpu.Release(vhca, state.PodUID); err != nil {
			if !errors.Is(err, errPending) {
				klog.Warningf("release SF %d of %s/%s: %v", vhca, state.Namespace, state.Name, err)
			}
			return false
		}
	}
	d.mu.Lock()
	delete(d.claims, uid)
	err := d.saveLocked()
	d.mu.Unlock()
	if err != nil {
		klog.Errorf("state: %v", err)
	}
	klog.Infof("released %s/%s: SFs %v back in the pool", state.Namespace, state.Name, state.Vhcas)
	if err := d.publish(ctx); err != nil {
		klog.Errorf("publish: %v", err)
	}
	return true
}

func (d *driver) background(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for tick := 0; ; tick++ {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		d.mu.Lock()
		var pending []types.UID
		for uid, c := range d.claims {
			if c.Releasing {
				pending = append(pending, uid)
			}
		}
		d.mu.Unlock()
		for _, uid := range pending {
			d.release(ctx, uid)
		}
		if tick%5 == 0 {
			if err := d.dpu.Ping(); err != nil {
				klog.V(2).Infof("DPU control: %v", err)
			}
		}
	}
}

func (d *driver) HandleError(ctx context.Context, err error, msg string) {
	klog.Errorf("%s: %v", msg, err)
	if !errors.Is(err, kubeletplugin.ErrRecoverable) {
		klog.Errorf("unrecoverable; exiting")
		os.Exit(1)
	}
}

func (d *driver) cdiPath(uid types.UID, index int) string {
	return filepath.Join(d.cfg.cdiDir, fmt.Sprintf("dpumesh.io-function_%s-%d.json", uid, index))
}

// writeCDI names the container edits for one prepared SF. The CDI device is
// named after the claim, never reused, so a runtime cache cannot hit an old one.
func (d *driver) writeCDI(uid types.UID, index int, f hostFunction) (string, error) {
	name := fmt.Sprintf("%s-%d", uid, index)
	var mounts []map[string]any
	for _, m := range d.cfg.mounts {
		host, container, ok := strings.Cut(m, ":")
		if !ok {
			container = host
		}
		mounts = append(mounts, map[string]any{
			"hostPath": host, "containerPath": container,
			"options": []string{"ro", "nosuid", "nodev", "rbind"},
		})
	}
	spec := map[string]any{
		"cdiVersion": "0.6.0",
		"kind":       cdiKind,
		"devices": []map[string]any{{
			"name": name,
			"containerEdits": map[string]any{
				"env":         []string{"DPUMESH_DEV=" + f.IBDev},
				"deviceNodes": []map[string]any{{"path": f.Uverbs, "permissions": "rw"}},
				"mounts":      mounts,
			},
		}},
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		return "", err
	}
	if err := writeAtomic(d.cdiPath(uid, index), raw, 0o644); err != nil {
		return "", err
	}
	return cdiKind + "=" + name, nil
}

func (d *driver) load() error {
	raw, err := os.ReadFile(d.cfg.stateFile)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, &d.claims)
}

func (d *driver) saveLocked() error {
	raw, err := json.Marshal(d.claims)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(d.cfg.stateFile), 0o700); err != nil {
		return err
	}
	return writeAtomic(d.cfg.stateFile, raw, 0o600)
}

func writeAtomic(path string, data []byte, mode os.FileMode) error {
	tmp := filepath.Join(filepath.Dir(path), "."+filepath.Base(path)+".new")
	if err := os.WriteFile(tmp, data, mode); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
