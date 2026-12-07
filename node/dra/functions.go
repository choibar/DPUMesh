package main

// Host SFs of one PF, as the pod sees them: the IB device the library opens
// (DPUMESH_DEV), its uverbs node, and the vhca id the DPU reads on the SF's
// representor. dpumesh-functions (the host library build) reads the vhca ids
// through DOCA; everything else is sysfs.

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
)

type hostFunction struct {
	Vhca   uint16
	IBDev  string
	Uverbs string // /dev/infiniband/uverbsN
	SFNum  int
	Parent string // the PF's PCI address
}

func (f hostFunction) deviceName() string { return fmt.Sprintf("sf-%d", f.Vhca) }

func discoverFunctions(lister, parent string) ([]hostFunction, error) {
	out, err := exec.Command(lister).Output()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", lister, err)
	}
	var functions []hostFunction
	scanner := bufio.NewScanner(bytes.NewReader(out))
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) != 3 || fields[1] != "sf" {
			continue
		}
		vhca, err := strconv.ParseUint(fields[2], 10, 16)
		if err != nil {
			continue
		}
		device := filepath.Join("/sys/class/infiniband", fields[0], "device")
		aux, err := filepath.EvalSymlinks(device)
		if err != nil {
			continue
		}
		pf := filepath.Base(filepath.Dir(aux))
		if parent != "" && pf != parent {
			continue
		}
		verbs, _ := filepath.Glob(filepath.Join(aux, "infiniband_verbs", "uverbs*"))
		if len(verbs) != 1 {
			continue
		}
		sfnum := -1
		if raw, err := os.ReadFile(filepath.Join(aux, "sfnum")); err == nil {
			sfnum, _ = strconv.Atoi(strings.TrimSpace(string(raw)))
		}
		functions = append(functions, hostFunction{
			Vhca: uint16(vhca), IBDev: fields[0], SFNum: sfnum, Parent: pf,
			Uverbs: filepath.Join("/dev/infiniband", filepath.Base(verbs[0])),
		})
	}
	return functions, scanner.Err()
}
