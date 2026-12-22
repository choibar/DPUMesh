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
	vhca       uint16
	ibDevice   string
	uverbsNode string // /dev/infiniband/uverbsN
	sfNumber   int
	parentPCI  string // the PF's PCI address
}

// deviceName is the SF's name in the ResourceSlice and in the controller's
// function= records.
func (f hostFunction) deviceName() string { return fmt.Sprintf("sf-%d", f.vhca) }

// discoverFunctions runs lister, which prints "<ib-device> sf <vhca>" per SF.
// An empty parentPCI takes the SFs of every PF.
func discoverFunctions(lister, parentPCI string) ([]hostFunction, error) {
	listing, err := exec.Command(lister).Output()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", lister, err)
	}
	var functions []hostFunction
	scanner := bufio.NewScanner(bytes.NewReader(listing))
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) != 3 || fields[1] != "sf" {
			continue
		}
		vhca, err := strconv.ParseUint(fields[2], 10, 16)
		if err != nil {
			continue
		}
		function, ok := readFunction(fields[0])
		if ok && (parentPCI == "" || function.parentPCI == parentPCI) {
			function.vhca = uint16(vhca)
			functions = append(functions, function)
		}
	}
	return functions, scanner.Err()
}

// readFunction reads what sysfs says of an SF's IB device; false when the
// device is gone or has no single uverbs node.
func readFunction(ibDevice string) (hostFunction, bool) {
	device, err := filepath.EvalSymlinks(filepath.Join("/sys/class/infiniband", ibDevice, "device"))
	if err != nil {
		return hostFunction{}, false
	}
	verbs, _ := filepath.Glob(filepath.Join(device, "infiniband_verbs", "uverbs*"))
	if len(verbs) != 1 {
		return hostFunction{}, false
	}
	sfNumber := -1
	if raw, err := os.ReadFile(filepath.Join(device, "sfnum")); err == nil {
		sfNumber, _ = strconv.Atoi(strings.TrimSpace(string(raw)))
	}
	return hostFunction{
		ibDevice:   ibDevice,
		uverbsNode: filepath.Join("/dev/infiniband", filepath.Base(verbs[0])),
		sfNumber:   sfNumber,
		parentPCI:  filepath.Base(filepath.Dir(device)),
	}, true
}
