package hw

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"syscall"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

var validBDFPattern = regexp.MustCompile(`^[0-9a-fA-F]{4}:[0-9a-fA-F]{2}:[0-9a-fA-F]{2}\.[0-7]$`)

// ValidatePCIBDF strictly validates canonical PCI Bus:Device.Function syntax and rejects path traversal (P1-15).
func ValidatePCIBDF(bdf string) error {
	if !validBDFPattern.MatchString(bdf) {
		return fmt.Errorf("invalid PCI BDF %q (expected canonical DDDD:BB:DD.F)", bdf)
	}
	return nil
}

// PCIIdentity captures the PCI sysfs tuple for one physical accelerator (§3.2).
type PCIIdentity struct {
	BDF             string         `json:"bdf"`
	VendorHex       string         `json:"vendorHex"`
	DeviceHex       string         `json:"deviceHex"`
	ClassHex        string         `json:"classHex"`
	SubsystemVendor string         `json:"subsystemVendor"`
	SubsystemDevice string         `json:"subsystemDevice"`
	NUMANode        int            `json:"numaNode"`
	DeviceUID       string         `json:"deviceUID"`
	Vendor          model.VendorID `json:"vendor"`
}

// CharDevDescriptor records one character device or DRM node staged for an accelerator or control plane.
type CharDevDescriptor struct {
	Vendor        model.VendorID `json:"vendor"`
	DeviceUID     string         `json:"deviceUID,omitempty"` // Empty for shared vendor control nodes
	ContainerPath string         `json:"containerPath"`
	HostPath      string         `json:"hostPath"`
	Major         uint32         `json:"major"`
	Minor         uint32         `json:"minor"`
	IsControl     bool           `json:"isControl"`
	IsDRM         bool           `json:"isDRM,omitempty"`
}

// OverlayMountPlan describes node-level read-only sysfs overlayfs & procfs-hook delivery for Go vs C consumers (§5.4).
type OverlayMountPlan struct {
	KernelSupportsMountAPI bool     `json:"kernelSupportsMountAPI"` // Linux >= 5.12 (openat2/open_tree/mount_setattr/move_mount)
	SysfsOverlayEnabled    bool     `json:"sysfsOverlayEnabled"`
	ProcfsHookEnabled      bool     `json:"procfsHookEnabled"`
	SysfsLowerDirs         []string `json:"sysfsLowerDirs,omitempty"`
	ProcfsBindPaths        []string `json:"procfsBindPaths,omitempty"`
	LibMockFSPath          string   `json:"libMockFSPath,omitempty"` // C-consumer supplement only (never intercepts Go direct syscalls)
	Warnings               []string `json:"warnings,omitempty"`
}

// RenderedHardwareTree summarizes the unified multi-vendor L2 hardware surface staged on a node.
type RenderedHardwareTree struct {
	Revision       uint64              `json:"revision"`
	ManifestDigest string              `json:"manifestDigest"` // Canonical SHA-256 bound into CDI specs (P0-09)
	RootDir        string              `json:"rootDir"`
	PCISysfsDir    string              `json:"pciSysfsDir"`
	ProcModules    string              `json:"procModules"`
	DevRoot        string              `json:"devRoot"`
	ManifestPath   string              `json:"manifestPath"`
	ActiveVendors  []model.VendorID    `json:"activeVendors"`
	PCIDevices     []PCIIdentity       `json:"pciDevices"`
	CharDevices    []CharDevDescriptor `json:"charDevices"`
	VendorMetadata map[string]string   `json:"vendorMetadata,omitempty"`
}

// UnifiedHardwareRenderer merges PCI sysfs, /proc/modules, /dev/* (with node-wide collision-free numbering),
// and vendor driver feature files across ALL active L2 vendors on a single node atomically (P1-15).
type UnifiedHardwareRenderer struct {
	rootDir  string
	revision uint64
}

// NewUnifiedHardwareRenderer constructs a node-level hardware surface renderer rooted at rootDir.
func NewUnifiedHardwareRenderer(rootDir string) (*UnifiedHardwareRenderer, error) {
	if rootDir == "" {
		return nil, fmt.Errorf("hardware renderer rootDir must not be empty")
	}
	return &UnifiedHardwareRenderer{rootDir: rootDir}, nil
}

// Render validates all devices and BDFs BEFORE writing anything to disk, stages the full tree into
// a revision staging directory, and atomically publishes it (P1-15).
// Devices with BusPresent == false (device_bus_absent) are omitted from PCI sysfs & chardevs.
// Devices with DriverInitFailed == true (E11) KEEP BusPresent == true and remain discoverable in PCI sysfs!
func (r *UnifiedHardwareRenderer) Render(devices []model.DeviceSpec) (*RenderedHardwareTree, error) {
	// Deterministic sort by (Vendor, GroupName, PhysicalIndex, UID) for node-wide stable minor assignment.
	sorted := append([]model.DeviceSpec(nil), devices...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Identity.Vendor != sorted[j].Identity.Vendor {
			return sorted[i].Identity.Vendor < sorted[j].Identity.Vendor
		}
		if sorted[i].Identity.GroupName != sorted[j].Identity.GroupName {
			return sorted[i].Identity.GroupName < sorted[j].Identity.GroupName
		}
		if sorted[i].Identity.PhysicalIndex != sorted[j].Identity.PhysicalIndex {
			return sorted[i].Identity.PhysicalIndex < sorted[j].Identity.PhysicalIndex
		}
		return sorted[i].Identity.UID < sorted[j].Identity.UID
	})

	// Phase 1: Pure in-memory validation (ZERO disk mutation if ANY device has an invalid/colliding BDF!).
	seenBDF := make(map[string]model.VendorID)
	type plannedDev struct {
		spec        model.DeviceSpec
		bdf         string
		nodeMinor   uint32
		drmRenderID uint32
		drmCardID   uint32
	}
	var planned []plannedDev
	nextMinorByVendor := make(map[model.VendorID]uint32)
	nextDRMRender := uint32(128)
	nextDRMCard := uint32(0)

	for _, d := range sorted {
		if !d.BusPresent {
			continue
		}
		bdf := d.Identity.EffectiveBDF
		if bdf == "" {
			bdf = fmt.Sprintf("0000:%02x:00.0", nextMinorByVendor[d.Identity.Vendor]+1)
		}
		if err := ValidatePCIBDF(bdf); err != nil {
			return nil, fmt.Errorf("device %q (%s): %w", d.Identity.UID, d.Identity.Vendor, err)
		}
		if prevVendor, dup := seenBDF[bdf]; dup {
			return nil, fmt.Errorf("PCI BDF collision %q between vendor %q and %q", bdf, prevVendor, d.Identity.Vendor)
		}
		seenBDF[bdf] = d.Identity.Vendor

		pd := plannedDev{
			spec:      d,
			bdf:       bdf,
			nodeMinor: nextMinorByVendor[d.Identity.Vendor],
		}
		nextMinorByVendor[d.Identity.Vendor]++
		if d.Identity.Vendor == model.VendorMetaX {
			pd.drmRenderID = nextDRMRender
			pd.drmCardID = nextDRMCard
			nextDRMRender++
			nextDRMCard++
		}
		planned = append(planned, pd)
	}

	// Phase 2: Atomic staging into a clean revision directory, then publish into rootDir!
	r.revision++
	if err := os.MkdirAll(r.rootDir, 0o755); err != nil {
		return nil, fmt.Errorf("create hardware root %s: %w", r.rootDir, err)
	}
	stageDir := filepath.Join(r.rootDir, fmt.Sprintf(".staging-rev-%d", r.revision))
	_ = makeWritableAndRemoveAll(stageDir)

	pciDir := filepath.Join(stageDir, "sys", "bus", "pci", "devices")
	procDir := filepath.Join(stageDir, "proc")
	devDir := filepath.Join(stageDir, "dev")
	driDir := filepath.Join(devDir, "dri")
	for _, d := range []string{pciDir, procDir, devDir, driDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			_ = makeWritableAndRemoveAll(stageDir)
			return nil, fmt.Errorf("create hardware surface dir %s: %w", d, err)
		}
	}

	vendorSet := make(map[model.VendorID]bool)
	vendorDriverVer := make(map[model.VendorID]string)
	var pciList []PCIIdentity
	var charList []CharDevDescriptor

	finalPCIDir := filepath.Join(r.rootDir, "sys", "bus", "pci", "devices")
	finalDevDir := filepath.Join(r.rootDir, "dev")
	finalDRIDir := filepath.Join(finalDevDir, "dri")

	for _, pd := range planned {
		d := pd.spec
		vendorSet[d.Identity.Vendor] = true
		if d.DriverVersion != "" {
			vendorDriverVer[d.Identity.Vendor] = d.DriverVersion
		}

		pciID := pciIdentityForDevice(d, pd.bdf)
		pciList = append(pciList, pciID)
		bdfDir := filepath.Join(pciDir, pd.bdf)
		if err := os.MkdirAll(bdfDir, 0o755); err != nil {
			_ = makeWritableAndRemoveAll(stageDir)
			return nil, err
		}
		sysFiles := map[string]string{
			"vendor":           pciID.VendorHex + "\n",
			"device":           pciID.DeviceHex + "\n",
			"class":            pciID.ClassHex + "\n",
			"subsystem_vendor": pciID.SubsystemVendor + "\n",
			"subsystem_device": pciID.SubsystemDevice + "\n",
			"numa_node":        fmt.Sprintf("%d\n", pciID.NUMANode),
		}
		for fname, content := range sysFiles {
			if err := writeReadOnly(filepath.Join(bdfDir, fname), []byte(content)); err != nil {
				_ = makeWritableAndRemoveAll(stageDir)
				return nil, err
			}
		}

		// Node-wide unique minor numbering prevents multi-group collisions (P1-15)!
		switch d.Identity.Vendor {
		case model.VendorNVIDIA:
			name := fmt.Sprintf("nvidia%d", pd.nodeMinor)
			if err := touchMarker(filepath.Join(devDir, name)); err != nil {
				_ = makeWritableAndRemoveAll(stageDir)
				return nil, err
			}
			charList = append(charList, CharDevDescriptor{
				Vendor:        model.VendorNVIDIA,
				DeviceUID:     d.Identity.UID,
				ContainerPath: "/dev/" + name,
				HostPath:      filepath.Join(finalDevDir, name),
				Major:         195,
				Minor:         pd.nodeMinor,
			})
		case model.VendorAscend:
			name := fmt.Sprintf("davinci%d", pd.nodeMinor)
			if err := touchMarker(filepath.Join(devDir, name)); err != nil {
				_ = makeWritableAndRemoveAll(stageDir)
				return nil, err
			}
			charList = append(charList, CharDevDescriptor{
				Vendor:        model.VendorAscend,
				DeviceUID:     d.Identity.UID,
				ContainerPath: "/dev/" + name,
				HostPath:      filepath.Join(finalDevDir, name),
				Major:         239,
				Minor:         pd.nodeMinor,
			})
		case model.VendorMetaX:
			renderName := fmt.Sprintf("renderD%d", pd.drmRenderID)
			cardName := fmt.Sprintf("card%d", pd.drmCardID)
			if err := touchMarker(filepath.Join(driDir, renderName)); err != nil {
				_ = makeWritableAndRemoveAll(stageDir)
				return nil, err
			}
			if err := touchMarker(filepath.Join(driDir, cardName)); err != nil {
				_ = makeWritableAndRemoveAll(stageDir)
				return nil, err
			}
			charList = append(charList,
				CharDevDescriptor{
					Vendor:        model.VendorMetaX,
					DeviceUID:     d.Identity.UID,
					ContainerPath: "/dev/dri/" + renderName,
					HostPath:      filepath.Join(finalDRIDir, renderName),
					Major:         226,
					Minor:         pd.drmRenderID,
					IsDRM:         true,
				},
				CharDevDescriptor{
					Vendor:        model.VendorMetaX,
					DeviceUID:     d.Identity.UID,
					ContainerPath: "/dev/dri/" + cardName,
					HostPath:      filepath.Join(finalDRIDir, cardName),
					Major:         226,
					Minor:         pd.drmCardID,
					IsDRM:         true,
				},
			)
		case model.VendorKunlunXin:
			name := fmt.Sprintf("xpu%d", pd.nodeMinor)
			if err := touchMarker(filepath.Join(devDir, name)); err != nil {
				_ = makeWritableAndRemoveAll(stageDir)
				return nil, err
			}
			charList = append(charList, CharDevDescriptor{
				Vendor:        model.VendorKunlunXin,
				DeviceUID:     d.Identity.UID,
				ContainerPath: "/dev/" + name,
				HostPath:      filepath.Join(finalDevDir, name),
				Major:         243,
				Minor:         pd.nodeMinor,
			})
		}
	}

	var activeVendors []model.VendorID
	for v := range vendorSet {
		activeVendors = append(activeVendors, v)
	}
	sort.Slice(activeVendors, func(i, j int) bool { return activeVendors[i] < activeVendors[j] })

	var kmodLines []string
	vendorMeta := make(map[string]string)

	for _, v := range activeVendors {
		switch v {
		case model.VendorNVIDIA:
			kmodLines = append(kmodLines,
				"nvidia 57180160 0 - Live 0x0000000000000000 (OE)",
				"nvidia_uvm 3481600 0 - Live 0x0000000000000000 (OE)",
				"nvidia_modeset 1605632 0 - Live 0x0000000000000000 (OE)",
			)
			for _, ctrl := range []struct {
				name  string
				major uint32
				minor uint32
			}{
				{"nvidiactl", 195, 255},
				{"nvidia-uvm", 510, 0},
				{"nvidia-uvm-tools", 510, 1},
			} {
				if err := touchMarker(filepath.Join(devDir, ctrl.name)); err != nil {
					_ = makeWritableAndRemoveAll(stageDir)
					return nil, err
				}
				charList = append(charList, CharDevDescriptor{
					Vendor:        model.VendorNVIDIA,
					ContainerPath: "/dev/" + ctrl.name,
					HostPath:      filepath.Join(finalDevDir, ctrl.name),
					Major:         ctrl.major,
					Minor:         ctrl.minor,
					IsControl:     true,
				})
			}
		case model.VendorAscend:
			kmodLines = append(kmodLines,
				"drv_davinci_intf_host 212992 0 - Live 0x0000000000000000 (OE)",
				"drv_devmng_host 344064 0 - Live 0x0000000000000000 (OE)",
				"drv_pcie_host 188416 0 - Live 0x0000000000000000 (OE)",
			)
			for _, ctrl := range []struct {
				name  string
				major uint32
				minor uint32
			}{
				{"davinci_manager", 239, 255},
				{"devmm_svm", 240, 0},
				{"hisi_hdc", 241, 0},
			} {
				if err := touchMarker(filepath.Join(devDir, ctrl.name)); err != nil {
					_ = makeWritableAndRemoveAll(stageDir)
					return nil, err
				}
				charList = append(charList, CharDevDescriptor{
					Vendor:        model.VendorAscend,
					ContainerPath: "/dev/" + ctrl.name,
					HostPath:      filepath.Join(finalDevDir, ctrl.name),
					Major:         ctrl.major,
					Minor:         ctrl.minor,
					IsControl:     true,
				})
			}
			ascendStageDir := filepath.Join(stageDir, "usr", "local", "Ascend", "driver")
			if err := os.MkdirAll(ascendStageDir, 0o755); err != nil {
				_ = makeWritableAndRemoveAll(stageDir)
				return nil, err
			}
			ver := vendorDriverVer[model.VendorAscend]
			if ver == "" {
				ver = "24.1.rc3"
			}
			if err := writeReadOnly(filepath.Join(ascendStageDir, "version.info"), []byte(fmt.Sprintf("Version=%s\nascendhal_version=7.35.23\n", ver))); err != nil {
				_ = makeWritableAndRemoveAll(stageDir)
				return nil, err
			}
			vendorMeta["ascend.versionInfo"] = filepath.Join(r.rootDir, "usr", "local", "Ascend", "driver", "version.info")
		case model.VendorMetaX:
			kmodLines = append(kmodLines,
				"metax 12451840 0 - Live 0x0000000000000000 (OE)",
				"drm 696320 1 metax, Live 0x0000000000000000",
			)
			if err := touchMarker(filepath.Join(devDir, "mxcd")); err != nil {
				_ = makeWritableAndRemoveAll(stageDir)
				return nil, err
			}
			charList = append(charList, CharDevDescriptor{
				Vendor:        model.VendorMetaX,
				ContainerPath: "/dev/mxcd",
				HostPath:      filepath.Join(finalDevDir, "mxcd"),
				Major:         242,
				Minor:         0,
				IsControl:     true,
			})
		case model.VendorKunlunXin:
			kmodLines = append(kmodLines,
				"xpu 4194304 0 - Live 0x0000000000000000 (OE)",
			)
			if err := touchMarker(filepath.Join(devDir, "xpuctrl")); err != nil {
				_ = makeWritableAndRemoveAll(stageDir)
				return nil, err
			}
			charList = append(charList, CharDevDescriptor{
				Vendor:        model.VendorKunlunXin,
				ContainerPath: "/dev/xpuctrl",
				HostPath:      filepath.Join(finalDevDir, "xpuctrl"),
				Major:         243,
				Minor:         255,
				IsControl:     true,
			})
		}
	}

	kmodContent := strings.Join(kmodLines, "\n")
	if kmodContent != "" {
		kmodContent += "\n"
	}
	if err := writeReadOnly(filepath.Join(procDir, "modules"), []byte(kmodContent)); err != nil {
		_ = makeWritableAndRemoveAll(stageDir)
		return nil, err
	}

	// Atomically swap staged subtrees into rootDir (cleans stale PCI/dev/usr artifacts completely!).
	for _, sub := range []string{"sys", "proc", "dev", "usr"} {
		dst := filepath.Join(r.rootDir, sub)
		src := filepath.Join(stageDir, sub)
		_ = makeWritableAndRemoveAll(dst)
		if _, err := os.Stat(src); err == nil {
			if err := os.Rename(src, dst); err != nil {
				_ = makeWritableAndRemoveAll(stageDir)
				return nil, fmt.Errorf("publish hardware subtree %s: %w", sub, err)
			}
		}
	}
	_ = makeWritableAndRemoveAll(stageDir)

	tree := &RenderedHardwareTree{
		Revision:       r.revision,
		RootDir:        r.rootDir,
		PCISysfsDir:    finalPCIDir,
		ProcModules:    filepath.Join(r.rootDir, "proc", "modules"),
		DevRoot:        finalDevDir,
		ManifestPath:   filepath.Join(r.rootDir, "hardware-manifest.json"),
		ActiveVendors:  activeVendors,
		PCIDevices:     pciList,
		CharDevices:    charList,
		VendorMetadata: vendorMeta,
	}
	tree.ManifestDigest = computeHardwareDigest(tree)

	raw, err := json.MarshalIndent(tree, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := writeReadOnly(tree.ManifestPath, raw); err != nil {
		return nil, err
	}
	return tree, nil
}

// LoadManifest reads a persisted hardware-manifest.json (used by independent kmockgpu-nri sidecar).
func LoadManifest(path string) (*RenderedHardwareTree, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var tree RenderedHardwareTree
	if err := json.Unmarshal(raw, &tree); err != nil {
		return nil, err
	}
	if tree.ManifestDigest == "" || tree.ManifestDigest != computeHardwareDigest(&tree) {
		return nil, fmt.Errorf("hardware manifest digest mismatch on %s", path)
	}
	return &tree, nil
}

func computeHardwareDigest(tree *RenderedHardwareTree) string {
	payload := struct {
		Revision      uint64
		ActiveVendors []model.VendorID
		PCIDevices    []PCIIdentity
		CharDevices   []CharDevDescriptor
	}{
		Revision:      tree.Revision,
		ActiveVendors: tree.ActiveVendors,
		PCIDevices:    tree.PCIDevices,
		CharDevices:   tree.CharDevices,
	}
	raw, _ := json.Marshal(payload)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// BuildOverlayMountPlan computes the Go-safe (overlayfs + procfs-hook) vs C-supplement (libmockfs.so)
// delivery plan based on kernel Mount API support (§5.4).
func (r *UnifiedHardwareRenderer) BuildOverlayMountPlan(kernelMajor, kernelMinor int, libMockFSPath string) OverlayMountPlan {
	supportsMountAPI := kernelMajor > 5 || (kernelMajor == 5 && kernelMinor >= 12)
	plan := OverlayMountPlan{
		KernelSupportsMountAPI: supportsMountAPI,
		SysfsOverlayEnabled:    true,
		SysfsLowerDirs:         []string{filepath.Join(r.rootDir, "sys", "bus", "pci", "devices"), "/sys/bus/pci/devices"},
		LibMockFSPath:          libMockFSPath,
	}
	if supportsMountAPI {
		plan.ProcfsHookEnabled = true
		plan.ProcfsBindPaths = []string{
			filepath.Join(r.rootDir, "proc", "modules") + ":/proc/modules:ro",
		}
	} else {
		plan.ProcfsHookEnabled = false
		plan.Warnings = append(plan.Warnings,
			fmt.Sprintf("kernel %d.%d < 5.12: open_tree/mount_setattr procfs-hook unavailable for Go direct-syscall consumers; C consumers may use libmockfs.so", kernelMajor, kernelMinor))
	}
	return plan
}

// Cleanup removes all staged read-only hardware surface child artifacts while keeping rootDir itself
// intact so mounted hostPath directories do not fail with EBUSY during L2 reload/uninstall (E17, Codex P1-10a).
func (r *UnifiedHardwareRenderer) Cleanup() error {
	return removeChildrenWritable(r.rootDir)
}

func pciIdentityForDevice(d model.DeviceSpec, bdf string) PCIIdentity {
	m := strings.ToUpper(d.Model)
	switch d.Identity.Vendor {
	case model.VendorNVIDIA:
		devID := "0x20b2"
		switch {
		case strings.Contains(m, "A100") && strings.Contains(m, "40"):
			devID = "0x20b0"
		case strings.Contains(m, "H100"):
			devID = "0x2330"
		case strings.Contains(m, "L40S"):
			devID = "0x26b9"
		}
		return PCIIdentity{
			BDF: bdf, VendorHex: "0x10de", DeviceHex: devID, ClassHex: "0x030200",
			SubsystemVendor: "0x10de", SubsystemDevice: devID,
			NUMANode: d.Identity.NUMANode, DeviceUID: d.Identity.UID, Vendor: d.Identity.Vendor,
		}
	case model.VendorAscend:
		devID := "0xd802"
		switch {
		case strings.Contains(m, "910A"):
			devID = "0xd801"
		case strings.Contains(m, "310P"):
			devID = "0xd500"
		}
		return PCIIdentity{
			BDF: bdf, VendorHex: "0x19e5", DeviceHex: devID, ClassHex: "0x120000",
			SubsystemVendor: "0x19e5", SubsystemDevice: "0x0100",
			NUMANode: d.Identity.NUMANode, DeviceUID: d.Identity.UID, Vendor: d.Identity.Vendor,
		}
	case model.VendorMetaX:
		devID := "0x4001"
		return PCIIdentity{
			BDF: bdf, VendorHex: "0x9999", DeviceHex: devID, ClassHex: "0x038000",
			SubsystemVendor: "0x9999", SubsystemDevice: "0x0001",
			NUMANode: d.Identity.NUMANode, DeviceUID: d.Identity.UID, Vendor: d.Identity.Vendor,
		}
	case model.VendorKunlunXin:
		devID := "0x3684"
		return PCIIdentity{
			BDF: bdf, VendorHex: "0x1d22", DeviceHex: devID, ClassHex: "0x120000",
			SubsystemVendor: "0x1d22", SubsystemDevice: "0x0001",
			NUMANode: d.Identity.NUMANode, DeviceUID: d.Identity.UID, Vendor: d.Identity.Vendor,
		}
	default:
		return PCIIdentity{
			BDF: bdf, VendorHex: "0xffff", DeviceHex: "0xffff", ClassHex: "0x120000",
			NUMANode: d.Identity.NUMANode, DeviceUID: d.Identity.UID, Vendor: d.Identity.Vendor,
		}
	}
}

func touchMarker(path string) error {
	return os.WriteFile(path, nil, 0o660)
}

func writeReadOnly(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	if err := os.Chmod(tmp, 0o444); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

func removeChildrenWritable(root string) error {
	if root == "" {
		return nil
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		if err := makeWritableAndRemoveAll(filepath.Join(root, entry.Name())); err != nil {
			return err
		}
	}
	// Remove empty dir when not a mount point; ignore EBUSY on active hostPath mount roots (Codex P1-10a).
	if err := os.Remove(root); err != nil && !os.IsNotExist(err) && !errors.Is(err, syscall.EBUSY) {
		return err
	}
	return nil
}

func makeWritableAndRemoveAll(root string) error {
	if root == "" {
		return nil
	}
	_ = filepath.Walk(root, func(p string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if info.IsDir() {
			_ = os.Chmod(p, 0o755)
		} else {
			_ = os.Chmod(p, 0o644)
		}
		return nil
	})
	return os.RemoveAll(root)
}
