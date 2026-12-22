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
	"flag"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/dynamic-resource-allocation/kubeletplugin"
	"k8s.io/klog/v2"
)

const driverName = "function.dpumesh.io"

type config struct {
	nodeName, kubeconfig, lister, parentPCI string
	cdiDir, stateFile                       string
	mounts                                  []string
	dpuAddress, dpuServerName               string
	ca, cert, key                           string
	readyTimeout, releaseTimeout            time.Duration
}

func main() {
	var cfg config
	var mounts string
	klog.InitFlags(nil)
	flag.StringVar(&cfg.nodeName, "node-name", os.Getenv("NODE_NAME"), "this node's Kubernetes name")
	flag.StringVar(&cfg.kubeconfig, "kubeconfig", "", "kubeconfig (default: in-cluster)")
	flag.StringVar(&cfg.lister, "functions-bin", "/usr/local/bin/dpumesh-functions", "dpumesh-functions binary")
	flag.StringVar(&cfg.parentPCI, "parent-pci", "", "only SFs of this PF (PCI address, e.g. 0000:0b:00.1)")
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
	cfg.mounts = strings.FieldsFunc(mounts, func(r rune) bool { return r == ',' })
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

	// With an empty path this is the in-cluster configuration.
	clientConfig, err := clientcmd.BuildConfigFromFlags("", cfg.kubeconfig)
	if err != nil {
		return err
	}
	client, err := kubernetes.NewForConfig(clientConfig)
	if err != nil {
		return err
	}
	dpu, err := newDPUControl(cfg.dpuAddress, cfg.dpuServerName, cfg.ca, cfg.cert, cfg.key)
	if err != nil {
		return err
	}
	functions, err := discoverFunctions(cfg.lister, cfg.parentPCI)
	if err != nil {
		return err
	}
	d, err := newDriver(cfg, dpu, functions)
	if err != nil {
		return err
	}

	// The helper listens in the kubelet's plugin directory but does not make it.
	for _, dir := range []string{cfg.cdiDir, filepath.Join(kubeletplugin.KubeletPluginsDir, driverName)} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	d.helper, err = kubeletplugin.Start(ctx, d,
		kubeletplugin.KubeClient(client), kubeletplugin.NodeName(cfg.nodeName),
		kubeletplugin.DriverName(driverName))
	if err != nil {
		return err
	}
	defer d.helper.Stop()
	if err := d.publish(ctx); err != nil {
		return err
	}
	go d.maintain(ctx)
	<-ctx.Done()
	return nil
}
