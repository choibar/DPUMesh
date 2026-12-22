package main

// The life of a claim: prepare holds its SFs and waits until the DPU registers
// sessions on them as the claim's Pod; unprepare releases them at the DPU
// before they are offered again.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"time"

	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/dynamic-resource-allocation/kubeletplugin"
	"k8s.io/dynamic-resource-allocation/resourceslice"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
)

const (
	pollInterval    = 200 * time.Millisecond
	releaseInterval = time.Second
	pingInterval    = 5 * time.Second
)

// claimState is what unprepare needs after the claim may be gone. It is kept
// in the state file, so a restarted driver still holds and releases its SFs.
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
	functions map[string]hostFunction // by device name
	helper    *kubeletplugin.Helper

	mu     sync.Mutex
	claims map[types.UID]*claimState
}

func newDriver(cfg config, dpu *dpuControl, functions []hostFunction) (*driver, error) {
	d := &driver{
		cfg: cfg, dpu: dpu,
		functions: map[string]hostFunction{}, claims: map[types.UID]*claimState{},
	}
	for _, function := range functions {
		d.functions[function.deviceName()] = function
	}
	raw, err := os.ReadFile(cfg.stateFile)
	if err == nil {
		err = json.Unmarshal(raw, &d.claims)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	klog.Infof("%d host SFs, %d claims held from before", len(d.functions), len(d.claims))
	return d, nil
}

// holderLocked returns the claim that holds the SF, or nil.
func (d *driver) holderLocked(vhca uint16) (types.UID, *claimState) {
	for uid, claim := range d.claims {
		if slices.Contains(claim.Vhcas, vhca) {
			return uid, claim
		}
	}
	return "", nil
}

// publish offers every SF that no claim holds; one being released is still held.
func (d *driver) publish(ctx context.Context) error {
	var devices []resourceapi.Device
	d.mu.Lock()
	for name, function := range d.functions {
		if _, holder := d.holderLocked(function.vhca); holder != nil {
			continue
		}
		devices = append(devices, resourceapi.Device{
			Name: name,
			Attributes: map[resourceapi.QualifiedName]resourceapi.DeviceAttribute{
				"vhca":   {IntValue: ptr.To(int64(function.vhca))},
				"sfnum":  {IntValue: ptr.To(int64(function.sfNumber))},
				"ibdev":  {StringValue: ptr.To(function.ibDevice)},
				"parent": {StringValue: ptr.To(function.parentPCI)},
			},
		})
	}
	d.mu.Unlock()
	sort.Slice(devices, func(i, j int) bool { return devices[i].Name < devices[j].Name })
	pool := resourceslice.Pool{Slices: []resourceslice.Slice{{Devices: devices}}}
	return d.helper.PublishResources(ctx, resourceslice.DriverResources{
		Pools: map[string]resourceslice.Pool{d.cfg.nodeName: pool},
	})
}

func (d *driver) PrepareResourceClaims(ctx context.Context, claims []*resourceapi.ResourceClaim) (map[types.UID]kubeletplugin.PrepareResult, error) {
	results := map[types.UID]kubeletplugin.PrepareResult{}
	for _, claim := range claims {
		devices, err := d.prepare(ctx, claim)
		if err != nil {
			klog.Errorf("prepare %s/%s: %v", claim.Namespace, claim.Name, err)
		}
		results[claim.UID] = kubeletplugin.PrepareResult{Devices: devices, Err: err}
	}
	return results, nil
}

func (d *driver) prepare(ctx context.Context, claim *resourceapi.ResourceClaim) ([]kubeletplugin.Device, error) {
	if claim.Status.Allocation == nil {
		return nil, errors.New("not allocated")
	}
	podUID, err := claimingPod(claim)
	if err != nil {
		return nil, err
	}
	var allocated []resourceapi.DeviceRequestAllocationResult
	var functions []hostFunction
	state := &claimState{Namespace: claim.Namespace, Name: claim.Name, PodUID: podUID}
	for _, result := range claim.Status.Allocation.Devices.Results {
		if result.Driver != driverName {
			continue
		}
		function, found := d.functions[result.Device]
		if !found || result.Pool != d.cfg.nodeName {
			return nil, fmt.Errorf("device %s/%s is not one of this node's SFs", result.Pool, result.Device)
		}
		allocated = append(allocated, result)
		functions = append(functions, function)
		state.Vhcas = append(state.Vhcas, function.vhca)
	}
	if len(functions) == 0 {
		return nil, nil
	}

	// Hold the SFs before anything else: from here on the scheduler cannot
	// offer them to another claim, whatever happens to this one.
	if err := d.hold(claim.UID, state); err != nil {
		return nil, err
	}
	if err := d.publish(ctx); err != nil {
		return nil, fmt.Errorf("withholding the SF: %w", err)
	}
	for _, function := range functions {
		if err := d.waitReady(ctx, function.vhca, podUID); err != nil {
			return nil, fmt.Errorf("SF %d for Pod %s: %w", function.vhca, podUID, err)
		}
	}
	var devices []kubeletplugin.Device
	for i, function := range functions {
		cdiID, err := d.writeCDI(claim.UID, i, function)
		if err != nil {
			return nil, fmt.Errorf("CDI: %w", err)
		}
		devices = append(devices, kubeletplugin.Device{
			Requests: []string{allocated[i].Request}, PoolName: allocated[i].Pool,
			DeviceName: allocated[i].Device, CDIDeviceIDs: []string{cdiID},
		})
	}
	klog.Infof("prepared %s/%s: Pod %s on SFs %v", claim.Namespace, claim.Name, podUID, state.Vhcas)
	return devices, nil
}

// claimingPod returns the UID of the one Pod the claim is reserved for. One SF
// is one Pod's identity; a shared claim gets none.
func claimingPod(claim *resourceapi.ResourceClaim) (string, error) {
	var pods []string
	for _, consumer := range claim.Status.ReservedFor {
		if consumer.Resource == "pods" && consumer.APIGroup == "" {
			pods = append(pods, string(consumer.UID))
		}
	}
	if len(pods) != 1 {
		return "", fmt.Errorf("reserved for %d Pods; an SF serves exactly one", len(pods))
	}
	return pods[0], nil
}

// hold records that the claim owns its SFs, unless another claim still does.
func (d *driver) hold(uid types.UID, claim *claimState) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, vhca := range claim.Vhcas {
		if holderUID, holder := d.holderLocked(vhca); holder != nil && holderUID != uid {
			return fmt.Errorf("SF %d is still held by claim %s/%s", vhca, holder.Namespace, holder.Name)
		}
	}
	d.claims[uid] = claim
	if err := d.saveLocked(); err != nil {
		return fmt.Errorf("state: %w", err)
	}
	return nil
}

// waitReady returns once the DPU registers sessions on the SF as the Pod: its
// topology binds them and no earlier Pod's session remains.
func (d *driver) waitReady(ctx context.Context, vhca uint16, podUID string) error {
	deadline := time.Now().Add(d.cfg.readyTimeout)
	for {
		err := d.dpu.functionReady(vhca, podUID)
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("DPU not ready: %w", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

func (d *driver) UnprepareResourceClaims(ctx context.Context, claims []kubeletplugin.NamespacedObject) (map[types.UID]error, error) {
	results := map[types.UID]error{}
	for _, claim := range claims {
		d.unprepare(ctx, claim.UID)
		results[claim.UID] = nil
	}
	return results, nil
}

// unprepare never fails: the Pod is gone from the kubelet's view, and its SFs
// stay out of the pool until the DPU confirms, here or in the background.
func (d *driver) unprepare(ctx context.Context, uid types.UID) {
	d.mu.Lock()
	if claim := d.claims[uid]; claim != nil {
		claim.Releasing = true
		_ = d.saveLocked()
	}
	d.mu.Unlock()
	d.removeCDI(uid)
	deadline := time.Now().Add(d.cfg.releaseTimeout)
	for !d.release(ctx, uid) && time.Now().Before(deadline) {
		time.Sleep(pollInterval)
	}
}

// release asks the DPU to end the claim's use of its SFs; once it has, the
// claim is forgotten and the SFs offered again. Returns whether it is done.
func (d *driver) release(ctx context.Context, uid types.UID) bool {
	d.mu.Lock()
	claim := d.claims[uid]
	d.mu.Unlock()
	if claim == nil {
		return true
	}
	for _, vhca := range claim.Vhcas {
		if err := d.dpu.releaseFunction(vhca, claim.PodUID); err != nil {
			if !errors.Is(err, errPending) {
				klog.Warningf("release SF %d of %s/%s: %v", vhca, claim.Namespace, claim.Name, err)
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
	klog.Infof("released %s/%s: SFs %v back in the pool", claim.Namespace, claim.Name, claim.Vhcas)
	if err := d.publish(ctx); err != nil {
		klog.Errorf("publish: %v", err)
	}
	return true
}

// maintain retries the releases the DPU has not confirmed and keeps the
// control session alive.
func (d *driver) maintain(ctx context.Context) {
	ticker := time.NewTicker(releaseInterval)
	defer ticker.Stop()
	for tick := 0; ; tick++ {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		var releasing []types.UID
		d.mu.Lock()
		for uid, claim := range d.claims {
			if claim.Releasing {
				releasing = append(releasing, uid)
			}
		}
		d.mu.Unlock()
		for _, uid := range releasing {
			d.release(ctx, uid)
		}
		if tick%int(pingInterval/releaseInterval) == 0 {
			if err := d.dpu.ping(); err != nil {
				klog.V(2).Infof("DPU control: %v", err)
			}
		}
	}
}

func (d *driver) HandleError(_ context.Context, err error, message string) {
	klog.Errorf("%s: %v", message, err)
	if !errors.Is(err, kubeletplugin.ErrRecoverable) {
		klog.Errorf("unrecoverable; exiting")
		os.Exit(1)
	}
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
	temporary := filepath.Join(filepath.Dir(path), "."+filepath.Base(path)+".new")
	if err := os.WriteFile(temporary, data, mode); err != nil {
		return err
	}
	return os.Rename(temporary, path)
}
