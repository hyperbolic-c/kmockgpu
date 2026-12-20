package capture

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

// VendorFromPCIVendorID maps a canonical PCI vendor hex ID to model.VendorID (§3.2).
func VendorFromPCIVendorID(hexID string) (model.VendorID, bool) {
	switch strings.ToLower(strings.TrimSpace(hexID)) {
	case "0x10de":
		return model.VendorNVIDIA, true
	case "0x19e5":
		return model.VendorAscend, true
	case "0x9999":
		return model.VendorMetaX, true
	case "0x1d22":
		return model.VendorKunlunXin, true
	default:
		return "", false
	}
}

// IsAcceleratorPCIClass verifies that a PCI class code corresponds to a display/3D/processing accelerator
// (0x0300xx VGA, 0x0302xx 3D, 0x0380xx Display, 0x1200xx Processing Accelerator) so NICs/audio functions
// from the same PCI vendor are NEVER misclassified as GPUs/NPUs (Codex P2-06).
func IsAcceleratorPCIClass(classHex string) bool {
	c := strings.ToLower(strings.TrimSpace(classHex))
	return strings.HasPrefix(c, "0x0300") ||
		strings.HasPrefix(c, "0x0302") ||
		strings.HasPrefix(c, "0x0380") ||
		strings.HasPrefix(c, "0x1200")
}

// HostCollector abstracts read-only host evidence gathering.
type HostCollector interface {
	Collect(ctx context.Context) (*CaptureBundle, error)
}

// OSReadOnlyCollector performs read-only Linux sysfs/proc/dev evidence collection (§5.6),
// propagating required-source I/O errors, honoring context cancellation, filtering PCI classes,
// and recording honest per-surface EvidenceStatus (Codex P1-22 & P2-06).
type OSReadOnlyCollector struct {
	SysPCIDir       string // default: /sys/bus/pci/devices
	ProcModulesPath string // default: /proc/modules
	DevDir          string // default: /dev
	NowFunc         func() time.Time
}

func (c OSReadOnlyCollector) Collect(ctx context.Context) (*CaptureBundle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	nowFn := c.NowFunc
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	sysPCI := c.SysPCIDir
	if sysPCI == "" {
		sysPCI = "/sys/bus/pci/devices"
	}
	procMod := c.ProcModulesPath
	if procMod == "" {
		procMod = "/proc/modules"
	}
	devDir := c.DevDir
	if devDir == "" {
		devDir = "/dev"
	}

	hostname, _ := os.Hostname()
	ips, macs := collectNetIdentifiers()

	bundle := &CaptureBundle{
		SchemaVersion: BundleSchemaVersion,
		CapturedAt:    nowFn().UTC(),
		Scrubbed:      false,
		EvidenceSources: map[string]EvidenceStatus{
			"pci_sysfs":       EvidenceUnavailable,
			"kernel_modules":  EvidenceUnavailable,
			"dev_nodes":       EvidenceUnavailable,
			"smi":             EvidenceUnavailable,
			"abi_symbols":     EvidenceUnavailable,
			"hami_annotation": EvidenceUnavailable,
			"metrics":         EvidenceUnavailable,
		},
		Host: HostMetadata{
			Hostname:     hostname,
			IPAddresses:  ips,
			MACAddresses: macs,
		},
	}

	// 1. Scan /sys/bus/pci/devices read-only for known accelerator vendors + accelerator PCI classes!
	entries, err := os.ReadDir(sysPCI)
	if err != nil {
		return nil, fmt.Errorf("read required PCI sysfs dir %s: %w", sysPCI, err)
	}
	bundle.EvidenceSources["pci_sysfs"] = EvidenceCollected
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		devPath := filepath.Join(sysPCI, e.Name())
		vID := readTrimmed(filepath.Join(devPath, "vendor"))
		vendor, ok := VendorFromPCIVendorID(vID)
		if !ok {
			continue
		}
		cls := strings.ToLower(readTrimmed(filepath.Join(devPath, "class")))
		if cls != "" && !IsAcceleratorPCIClass(cls) {
			continue // P2-06: Skip non-accelerator functions (e.g. HDMI audio / NICs) from same PCI vendor!
		}
		dID := strings.ToLower(readTrimmed(filepath.Join(devPath, "device")))
		// P2-06: Distinguish unknown NUMA (-1) from NUMA node 0!
		numa := -1
		if rawNuma := readTrimmed(filepath.Join(devPath, "numa_node")); rawNuma != "" {
			if n, nerr := strconv.Atoi(rawNuma); nerr == nil {
				numa = n
			}
		}
		bundle.PCIDevices = append(bundle.PCIDevices, PCIDeviceRecord{
			BDF:         strings.ToLower(e.Name()),
			Vendor:      vendor,
			PCIVendorID: strings.ToLower(vID),
			PCIDeviceID: dID,
			PCIClass:    cls,
			NUMANode:    numa,
		})
	}
	sort.Slice(bundle.PCIDevices, func(i, j int) bool { return bundle.PCIDevices[i].BDF < bundle.PCIDevices[j].BDF })

	// 2. Scan /proc/modules read-only for relevant accelerator modules.
	if f, err := os.Open(procMod); err == nil {
		defer func() { _ = f.Close() }()
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			fields := strings.Fields(sc.Text())
			if len(fields) == 0 {
				continue
			}
			mod := fields[0]
			if isAcceleratorModule(mod) {
				bundle.KernelModules = append(bundle.KernelModules, mod)
			}
		}
		if err := sc.Err(); err != nil {
			return nil, fmt.Errorf("scan %s: %w", procMod, err)
		}
		sort.Strings(bundle.KernelModules)
		bundle.EvidenceSources["kernel_modules"] = EvidenceCollected
	}

	// 3. Scan /dev for known vendor char devices (read-only metadata).
	if devEntries, err := os.ReadDir(devDir); err == nil {
		for _, e := range devEntries {
			name := e.Name()
			if strings.HasPrefix(name, "nvidia") ||
				strings.HasPrefix(name, "davinci") ||
				strings.HasPrefix(name, "devmm") ||
				strings.HasPrefix(name, "hisi_hdc") ||
				strings.HasPrefix(name, "mxcd") ||
				strings.HasPrefix(name, "xpu") {
				bundle.DevNodes = append(bundle.DevNodes, DevNodeRecord{
					Path: filepath.Join("/dev", name),
				})
			}
		}
		sort.Slice(bundle.DevNodes, func(i, j int) bool { return bundle.DevNodes[i].Path < bundle.DevNodes[j].Path })
		bundle.EvidenceSources["dev_nodes"] = EvidenceCollected
	}

	return bundle, nil
}

// CaptureFromAgentView builds a CaptureBundle from a kmockgpu ImmutableView + optional Prometheus text + ABI symbols + HAMi annotations.
// P0-15: Leaves Scrubbed=false so unscrubbed nodeName/annotations are NEVER falsely marked scrubbed!
func CaptureFromAgentView(
	view model.ImmutableView,
	prometheusText string,
	abiSymbols map[string][]string,
	hamiAnnos map[string]string,
) *CaptureBundle {
	b := &CaptureBundle{
		SchemaVersion: BundleSchemaVersion,
		CapturedAt:    time.Now().UTC(),
		Scrubbed:      false, // P0-15: Never mark Scrubbed=true before running Scrub()!
		EvidenceSources: map[string]EvidenceStatus{
			"pci_sysfs":       EvidenceCollected,
			"smi":             EvidenceCollected,
			"abi_symbols":     EvidenceUnavailable,
			"hami_annotation": EvidenceUnavailable,
			"metrics":         EvidenceUnavailable,
		},
		Host:            HostMetadata{Hostname: view.NodeName},
		ABISymbols:      make(map[string][]string, len(abiSymbols)),
		HAMiAnnotations: make(map[string]string, len(hamiAnnos)),
	}
	if len(abiSymbols) > 0 {
		b.EvidenceSources["abi_symbols"] = EvidenceCollected
	}
	if len(hamiAnnos) > 0 {
		b.EvidenceSources["hami_annotation"] = EvidenceCollected
	}
	for k, syms := range abiSymbols {
		cp := append([]string(nil), syms...)
		sort.Strings(cp)
		b.ABISymbols[k] = cp
	}
	for k, v := range hamiAnnos {
		b.HAMiAnnotations[k] = v
	}

	var devs []model.DeviceSpec
	for _, d := range view.DevicesByUID {
		if !d.BusPresent {
			continue
		}
		devs = append(devs, d)
	}
	sort.Slice(devs, func(i, j int) bool { return devs[i].Identity.EffectiveBDF < devs[j].Identity.EffectiveBDF })

	for _, d := range devs {
		pciVendor, pciDev, pciCls := defaultPCIIDsForVendor(d.Identity.Vendor, d.Model)
		bdf := strings.ToLower(d.Identity.EffectiveBDF)
		b.PCIDevices = append(b.PCIDevices, PCIDeviceRecord{
			BDF:         bdf,
			Vendor:      d.Identity.Vendor,
			PCIVendorID: pciVendor,
			PCIDeviceID: pciDev,
			PCIClass:    pciCls,
			NUMANode:    d.Identity.NUMANode,
		})
		b.SMIDevices = append(b.SMIDevices, SMIDeviceRecord{
			Vendor:        d.Identity.Vendor,
			Index:         d.Identity.PhysicalIndex,
			Model:         d.Model,
			DriverVersion: d.DriverVersion,
			UUID:          d.Identity.VendorUUID,
			SerialNumber:  d.Identity.SerialNumber,
			PCIBDF:        bdf,
			MemoryBytes:   d.PhysicalMemoryBytes,
			NUMANode:      d.Identity.NUMANode,
			NetworkID:     d.Identity.NetworkID,
			Healthy:       d.Healthy,
		})
	}

	if prometheusText != "" {
		b.Metrics = ParsePrometheusMetrics(prometheusText)
		if len(b.Metrics) > 0 {
			b.EvidenceSources["metrics"] = EvidenceCollected
		}
	}
	return b
}

// ParsePrometheusMetrics parses Prometheus 0.0.4 exposition text handling quoted/escaped label values
// (commas, braces, escaped quotes) and rejecting unparseable numeric values instead of coercing to 0 (Codex P2-08).
func ParsePrometheusMetrics(raw string) []CapturedMetric {
	var out []CapturedMetric
	sc := bufio.NewScanner(strings.NewReader(raw))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		m, ok := parsePrometheusSampleLine(line)
		if ok {
			out = append(out, m)
		}
	}
	return out
}

func parsePrometheusSampleLine(line string) (CapturedMetric, bool) {
	braceIdx := strings.IndexByte(line, '{')
	if braceIdx < 0 {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return CapturedMetric{}, false
		}
		val, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			return CapturedMetric{}, false
		}
		return CapturedMetric{Name: fields[0], Labels: map[string]string{}, Value: val}, true
	}

	name := strings.TrimSpace(line[:braceIdx])
	if name == "" {
		return CapturedMetric{}, false
	}

	// Scan inside {...} respecting quoted strings and backslash escapes!
	labels := make(map[string]string)
	i := braceIdx + 1
	n := len(line)
	for i < n {
		for i < n && (line[i] == ' ' || line[i] == '\t' || line[i] == ',') {
			i++
		}
		if i >= n {
			return CapturedMetric{}, false
		}
		if line[i] == '}' {
			i++
			break
		}
		eqIdx := strings.IndexByte(line[i:], '=')
		if eqIdx <= 0 {
			return CapturedMetric{}, false
		}
		key := strings.TrimSpace(line[i : i+eqIdx])
		i += eqIdx + 1
		if i >= n || line[i] != '"' {
			return CapturedMetric{}, false
		}
		i++ // skip opening quote
		var valBuf strings.Builder
		closed := false
		for i < n {
			ch := line[i]
			if ch == '\\' && i+1 < n {
				next := line[i+1]
				switch next {
				case 'n':
					valBuf.WriteByte('\n')
				case '\\':
					valBuf.WriteByte('\\')
				case '"':
					valBuf.WriteByte('"')
				default:
					valBuf.WriteByte(next)
				}
				i += 2
				continue
			}
			if ch == '"' {
				i++
				closed = true
				break
			}
			valBuf.WriteByte(ch)
			i++
		}
		if !closed {
			return CapturedMetric{}, false
		}
		labels[key] = valBuf.String()
	}

	rest := strings.Fields(strings.TrimSpace(line[i:]))
	if len(rest) == 0 {
		return CapturedMetric{}, false
	}
	val, err := strconv.ParseFloat(rest[0], 64)
	if err != nil {
		return CapturedMetric{}, false
	}
	return CapturedMetric{Name: name, Labels: labels, Value: val}, true
}

func defaultPCIIDsForVendor(v model.VendorID, modelName string) (vendorID, deviceID, classID string) {
	upper := strings.ToUpper(modelName)
	switch v {
	case model.VendorNVIDIA:
		if strings.Contains(upper, "H100") {
			return "0x10de", "0x2330", "0x030200"
		}
		if strings.Contains(upper, "L40S") {
			return "0x10de", "0x26b9", "0x030200"
		}
		if strings.Contains(upper, "80GB") {
			return "0x10de", "0x20b2", "0x030200"
		}
		return "0x10de", "0x20b0", "0x030200"
	case model.VendorAscend:
		if strings.Contains(upper, "310P") {
			return "0x19e5", "0xd500", "0x120000"
		}
		return "0x19e5", "0xd802", "0x120000"
	case model.VendorMetaX:
		return "0x9999", "0x4001", "0x038000"
	case model.VendorKunlunXin:
		return "0x1d22", "0x3684", "0x120000"
	default:
		return "0x0000", "0x0000", "0x000000"
	}
}

func isAcceleratorModule(mod string) bool {
	m := strings.ToLower(mod)
	for _, prefix := range []string{"nvidia", "gdrdrv", "drv_davinci", "drv_devmng", "drv_pcie", "metax", "mx", "xpu"} {
		if strings.HasPrefix(m, prefix) {
			return true
		}
	}
	return false
}

func readTrimmed(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

func collectNetIdentifiers() (ips, macs []string) {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil, nil
	}
	for _, iface := range ifaces {
		if iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		if mac := iface.HardwareAddr.String(); mac != "" {
			macs = append(macs, mac)
		}
		if addrs, err := iface.Addrs(); err == nil {
			for _, a := range addrs {
				ipStr := strings.Split(a.String(), "/")[0]
				if ipStr != "" {
					ips = append(ips, ipStr)
				}
			}
		}
	}
	sort.Strings(ips)
	sort.Strings(macs)
	return ips, macs
}

// ValidateBundle checks capture bundle schema invariants and duplicate BDFs (Codex P1-23).
func ValidateBundle(b *CaptureBundle) error {
	if b == nil {
		return errors.New("capture bundle is nil")
	}
	if b.SchemaVersion != BundleSchemaVersion {
		return fmt.Errorf("unsupported capture bundle schemaVersion %q (expected %q)", b.SchemaVersion, BundleSchemaVersion)
	}
	seenPCI := make(map[string]bool, len(b.PCIDevices))
	for _, p := range b.PCIDevices {
		k := strings.ToLower(strings.TrimSpace(p.BDF))
		if k == "" {
			return errors.New("capture bundle contains PCI device with empty BDF")
		}
		if seenPCI[k] {
			return fmt.Errorf("capture bundle contains duplicate PCI BDF %q", k)
		}
		seenPCI[k] = true
	}
	seenSMI := make(map[string]bool, len(b.SMIDevices))
	for _, s := range b.SMIDevices {
		k := strings.ToLower(strings.TrimSpace(s.PCIBDF))
		if k == "" {
			return errors.New("capture bundle contains SMI device with empty pciBDF")
		}
		if seenSMI[k] {
			return fmt.Errorf("capture bundle contains duplicate SMI pciBDF %q", k)
		}
		seenSMI[k] = true
	}
	return nil
}
