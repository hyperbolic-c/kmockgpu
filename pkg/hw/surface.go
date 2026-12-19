package hw

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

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

// UnifiedHardwareRenderer merges PCI sysfs, /proc/modules, /dev/* (including unified /dev/dri minors),
// and vendor driver feature files across ALL active L2 vendors on a single node without cross-vendor clobbering (§7).
type UnifiedHardwareRenderer struct {
	rootDir string
}

// NewUnifiedHardwareRenderer constructs a node-level hardware surface renderer rooted at rootDir.
func NewUnifiedHardwareRenderer(rootDir string) (*UnifiedHardwareRenderer, error) {
	if rootDir == "" {
		return nil, fmt.Errorf("hardware renderer rootDir must not be empty")
	}
	return &UnifiedHardwareRenderer{rootDir: rootDir}, nil
}

// Render stages the merged multi-vendor L2 surface for the specified devices.
// Devices with BusPresent == false (device_bus_absent) are omitted from PCI sysfs & chardevs.
// Devices with DriverInitFailed == true (E11) KEEP BusPresent == true and remain discoverable in PCI sysfs!
func (r *UnifiedHardwareRenderer) Render(devices []model.DeviceSpec) (*RenderedHardwareTree, error) {
	pciDir := filepath.Join(r.rootDir, "sys", "bus", "pci", "devices")
	procDir := filepath.Join(r.rootDir, "proc")
	devDir := filepath.Join(r.rootDir, "dev")
	driDir := filepath.Join(devDir, "dri")
	for _, d := range []string{pciDir, procDir, devDir, driDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, fmt.Errorf("create hardware surface dir %s: %w", d, err)
		}
	}

	// Deterministic sort by (Vendor, PhysicalIndex, UID).
	sorted := append([]model.DeviceSpec(nil), devices...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Identity.Vendor != sorted[j].Identity.Vendor {
			return sorted[i].Identity.Vendor < sorted[j].Identity.Vendor
		}
		if sorted[i].Identity.PhysicalIndex != sorted[j].Identity.PhysicalIndex {
			return sorted[i].Identity.PhysicalIndex < sorted[j].Identity.PhysicalIndex
		}
		return sorted[i].Identity.UID < sorted[j].Identity.UID
	})

	seenBDF := make(map[string]model.VendorID)
	vendorSet := make(map[model.VendorID]bool)
	vendorDriverVer := make(map[model.VendorID]string)
	var pciList []PCIIdentity
	var charList []CharDevDescriptor

	// Unified node-level DRM minor allocator prevents cross-vendor /dev/dri/renderD* & card* collisions!
	nextDRMRIndex := uint32(128)
	nextDRMCard := uint32(0)

	// Clean stale PCI BDF directories that are no longer bus-present (e.g., device_bus_absent).
	activeBDFs := make(map[string]bool)

	for _, d := range sorted {
		if !d.BusPresent {
			continue
		}
		bdf := d.Identity.EffectiveBDF
		if bdf == "" {
			bdf = fmt.Sprintf("0000:%02x:00.0", d.Identity.PhysicalIndex+1)
		}
		if prevVendor, dup := seenBDF[bdf]; dup {
			return nil, fmt.Errorf("PCI BDF collision %q between vendor %q and %q", bdf, prevVendor, d.Identity.Vendor)
		}
		seenBDF[bdf] = d.Identity.Vendor
		activeBDFs[bdf] = true
		vendorSet[d.Identity.Vendor] = true
		if d.DriverVersion != "" {
			vendorDriverVer[d.Identity.Vendor] = d.DriverVersion
		}

		// 1. Render merged PCI sysfs directory.
		pciID := pciIdentityForDevice(d, bdf)
		pciList = append(pciList, pciID)
		bdfDir := filepath.Join(pciDir, bdf)
		if err := os.MkdirAll(bdfDir, 0o755); err != nil {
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
				return nil, err
			}
		}

		// 2. Render per-device character devices & unified /dev/dri nodes.
		switch d.Identity.Vendor {
		case model.VendorNVIDIA:
			hp := filepath.Join(devDir, fmt.Sprintf("nvidia%d", d.Identity.PhysicalIndex))
			if err := touchMarker(hp); err != nil {
				return nil, err
			}
			charList = append(charList, CharDevDescriptor{
				Vendor:        model.VendorNVIDIA,
				DeviceUID:     d.Identity.UID,
				ContainerPath: fmt.Sprintf("/dev/nvidia%d", d.Identity.PhysicalIndex),
				HostPath:      hp,
				Major:         195,
				Minor:         uint32(d.Identity.PhysicalIndex),
			})
		case model.VendorAscend:
			hp := filepath.Join(devDir, fmt.Sprintf("davinci%d", d.Identity.PhysicalIndex))
			if err := touchMarker(hp); err != nil {
				return nil, err
			}
			charList = append(charList, CharDevDescriptor{
				Vendor:        model.VendorAscend,
				DeviceUID:     d.Identity.UID,
				ContainerPath: fmt.Sprintf("/dev/davinci%d", d.Identity.PhysicalIndex),
				HostPath:      hp,
				Major:         239,
				Minor:         uint32(d.Identity.PhysicalIndex),
			})
		case model.VendorMetaX:
			renderPath := filepath.Join(driDir, fmt.Sprintf("renderD%d", nextDRMRIndex))
			cardPath := filepath.Join(driDir, fmt.Sprintf("card%d", nextDRMCard))
			if err := touchMarker(renderPath); err != nil {
				return nil, err
			}
			if err := touchMarker(cardPath); err != nil {
				return nil, err
			}
			charList = append(charList,
				CharDevDescriptor{
					Vendor:        model.VendorMetaX,
					DeviceUID:     d.Identity.UID,
					ContainerPath: fmt.Sprintf("/dev/dri/renderD%d", nextDRMRIndex),
					HostPath:      renderPath,
					Major:         226,
					Minor:         nextDRMRIndex,
					IsDRM:         true,
				},
				CharDevDescriptor{
					Vendor:        model.VendorMetaX,
					DeviceUID:     d.Identity.UID,
					ContainerPath: fmt.Sprintf("/dev/dri/card%d", nextDRMCard),
					HostPath:      cardPath,
					Major:         226,
					Minor:         nextDRMCard,
					IsDRM:         true,
				},
			)
			nextDRMRIndex++
			nextDRMCard++
		case model.VendorKunlunXin:
			hp := filepath.Join(devDir, fmt.Sprintf("xpu%d", d.Identity.PhysicalIndex))
			if err := touchMarker(hp); err != nil {
				return nil, err
			}
			charList = append(charList, CharDevDescriptor{
				Vendor:        model.VendorKunlunXin,
				DeviceUID:     d.Identity.UID,
				ContainerPath: fmt.Sprintf("/dev/xpu%d", d.Identity.PhysicalIndex),
				HostPath:      hp,
				Major:         243,
				Minor:         uint32(d.Identity.PhysicalIndex),
			})
		}
	}

	// Prune bus-absent BDF directories left over from previous revisions.
	if existingEntries, err := os.ReadDir(pciDir); err == nil {
		for _, e := range existingEntries {
			if e.IsDir() && !activeBDFs[e.Name()] {
				_ = makeWritableAndRemoveAll(filepath.Join(pciDir, e.Name()))
			}
		}
	}

	// 3. Stage shared vendor control devices, merged /proc/modules, and vendor feature paths (§3.2).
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
				hp := filepath.Join(devDir, ctrl.name)
				if err := touchMarker(hp); err != nil {
					return nil, err
				}
				charList = append(charList, CharDevDescriptor{
					Vendor:        model.VendorNVIDIA,
					ContainerPath: "/dev/" + ctrl.name,
					HostPath:      hp,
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
				hp := filepath.Join(devDir, ctrl.name)
				if err := touchMarker(hp); err != nil {
					return nil, err
				}
				charList = append(charList, CharDevDescriptor{
					Vendor:        model.VendorAscend,
					ContainerPath: "/dev/" + ctrl.name,
					HostPath:      hp,
					Major:         ctrl.major,
					Minor:         ctrl.minor,
					IsControl:     true,
				})
			}
			// Stage /usr/local/Ascend/driver/version.info (§3.2).
			ascendDir := filepath.Join(r.rootDir, "usr", "local", "Ascend", "driver")
			if err := os.MkdirAll(ascendDir, 0o755); err != nil {
				return nil, err
			}
			ver := vendorDriverVer[model.VendorAscend]
			if ver == "" {
				ver = "24.1.rc3"
			}
			verInfoPath := filepath.Join(ascendDir, "version.info")
			if err := writeReadOnly(verInfoPath, []byte(fmt.Sprintf("Version=%s\nascendhal_version=7.35.23\n", ver))); err != nil {
				return nil, err
			}
			vendorMeta["ascend.versionInfo"] = verInfoPath
		case model.VendorMetaX:
			kmodLines = append(kmodLines,
				"metax 12451840 0 - Live 0x0000000000000000 (OE)",
				"drm 696320 1 metax, Live 0x0000000000000000",
			)
			hp := filepath.Join(devDir, "mxcd")
			if err := touchMarker(hp); err != nil {
				return nil, err
			}
			charList = append(charList, CharDevDescriptor{
				Vendor:        model.VendorMetaX,
				ContainerPath: "/dev/mxcd",
				HostPath:      hp,
				Major:         242,
				Minor:         0,
				IsControl:     true,
			})
		case model.VendorKunlunXin:
			kmodLines = append(kmodLines,
				"xpu 4194304 0 - Live 0x0000000000000000 (OE)",
			)
			hp := filepath.Join(devDir, "xpuctrl")
			if err := touchMarker(hp); err != nil {
				return nil, err
			}
			charList = append(charList, CharDevDescriptor{
				Vendor:        model.VendorKunlunXin,
				ContainerPath: "/dev/xpuctrl",
				HostPath:      hp,
				Major:         243,
				Minor:         255,
				IsControl:     true,
			})
		}
	}

	procModulesPath := filepath.Join(procDir, "modules")
	kmodContent := strings.Join(kmodLines, "\n")
	if kmodContent != "" {
		kmodContent += "\n"
	}
	if err := writeReadOnly(procModulesPath, []byte(kmodContent)); err != nil {
		return nil, err
	}

	tree := &RenderedHardwareTree{
		RootDir:        r.rootDir,
		PCISysfsDir:    pciDir,
		ProcModules:    procModulesPath,
		DevRoot:        devDir,
		ManifestPath:   filepath.Join(r.rootDir, "hardware-manifest.json"),
		ActiveVendors:  activeVendors,
		PCIDevices:     pciList,
		CharDevices:    charList,
		VendorMetadata: vendorMeta,
	}
	raw, err := json.MarshalIndent(tree, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := writeReadOnly(tree.ManifestPath, raw); err != nil {
		return nil, err
	}
	return tree, nil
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

// Cleanup removes all staged read-only hardware surface artifacts cleanly (E17).
func (r *UnifiedHardwareRenderer) Cleanup() error {
	return makeWritableAndRemoveAll(r.rootDir)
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
		devID := "0xd802" // 910B default [C]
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
		devID := "0x4001" // C500 [C]
		return PCIIdentity{
			BDF: bdf, VendorHex: "0x9999", DeviceHex: devID, ClassHex: "0x038000",
			SubsystemVendor: "0x9999", SubsystemDevice: "0x0001",
			NUMANode: d.Identity.NUMANode, DeviceUID: d.Identity.UID, Vendor: d.Identity.Vendor,
		}
	case model.VendorKunlunXin:
		devID := "0x3684" // PF [C]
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
	if _, err := os.Stat(path); err == nil {
		return nil
	}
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

func makeWritableAndRemoveAll(root string) error {
	if root == "" {
		return nil
	}
	_ = filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
		if err != nil {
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
