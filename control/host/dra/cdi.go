package main

// The CDI specs through which the container runtime gives a container its SF:
// the uverbs node, DPUMESH_DEV and the read-only library mounts.

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"k8s.io/apimachinery/pkg/types"
)

const cdiKind = "dpumesh.io/function"

func (d *driver) cdiPath(claim types.UID, index string) string {
	return filepath.Join(d.cfg.cdiDir, fmt.Sprintf("dpumesh.io-function_%s-%s.json", claim, index))
}

// writeCDI writes one prepared SF's spec and returns its CDI device ID. The
// device is named after the claim, never reused, so a runtime cache cannot
// hit an old one.
func (d *driver) writeCDI(claim types.UID, index int, function hostFunction) (string, error) {
	name := fmt.Sprintf("%s-%d", claim, index)
	var mounts []map[string]any
	for _, mount := range d.cfg.mounts {
		hostPath, containerPath, found := strings.Cut(mount, ":")
		if !found {
			containerPath = hostPath
		}
		mounts = append(mounts, map[string]any{
			"hostPath": hostPath, "containerPath": containerPath,
			"options": []string{"ro", "nosuid", "nodev", "rbind"},
		})
	}
	spec, err := json.Marshal(map[string]any{
		"cdiVersion": "0.6.0",
		"kind":       cdiKind,
		"devices": []map[string]any{{
			"name": name,
			"containerEdits": map[string]any{
				"env":         []string{"DPUMESH_DEV=" + function.ibDevice},
				"deviceNodes": []map[string]any{{"path": function.uverbsNode, "permissions": "rw"}},
				"mounts":      mounts,
			},
		}},
	})
	if err != nil {
		return "", err
	}
	if err := writeAtomic(d.cdiPath(claim, fmt.Sprint(index)), spec, 0o644); err != nil {
		return "", err
	}
	return cdiKind + "=" + name, nil
}

func (d *driver) removeCDI(claim types.UID) {
	paths, _ := filepath.Glob(d.cdiPath(claim, "*"))
	for _, path := range paths {
		_ = os.Remove(path)
	}
}
