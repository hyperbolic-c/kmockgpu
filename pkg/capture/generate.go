package capture

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/fault"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	"gopkg.in/yaml.v3"
)

// GenerateOptions controls strict evidence requirements for profile & golden generation (Codex P1-22).
type GenerateOptions struct {
	// AllowInferred must be explicitly true to allow fallback model/32GiB inference when SMI evidence is absent.
	AllowInferred bool
}

// Generate turns a scrubbed CaptureBundle into a validated MockNodeProfile YAML and GoldenSnapshot JSON,
// refusing fabricated model/memory inference when SMI evidence is missing (Codex P1-22).
func Generate(bundle *CaptureBundle, profileName string) ([]byte, *GoldenSnapshot, *v1alpha1.MockNodeProfile, error) {
	return GenerateWithOptions(bundle, profileName, GenerateOptions{AllowInferred: false})
}

// GenerateWithOptions executes generation with explicit control over approximate/inferred fallback mode.
func GenerateWithOptions(bundle *CaptureBundle, profileName string, opts GenerateOptions) ([]byte, *GoldenSnapshot, *v1alpha1.MockNodeProfile, error) {
	if err := ValidateBundle(bundle); err != nil {
		return nil, nil, nil, err
	}
	if !bundle.Scrubbed {
		return nil, nil, nil, errors.New("refusing to generate profile from unscrubbed CaptureBundle (run scrub first)")
	}
	if profileName == "" {
		profileName = "captured-profile"
	}

	pciByBDF := make(map[string]PCIDeviceRecord, len(bundle.PCIDevices))
	for _, p := range bundle.PCIDevices {
		pciByBDF[strings.ToLower(p.BDF)] = p
	}

	type devRec struct {
		vendor        model.VendorID
		model         string
		driverVersion string
		bdf           string
		pciVendorID   string
		pciDeviceID   string
		numaNode      int
		networkID     int
		memBytes      uint64
	}
	var devs []devRec
	inferred := false

	if len(bundle.SMIDevices) > 0 {
		for _, sd := range bundle.SMIDevices {
			bdf := strings.ToLower(sd.PCIBDF)
			pci, hasPCI := pciByBDF[bdf]
			numa := sd.NUMANode
			if numa < 0 && hasPCI && pci.NUMANode >= 0 {
				numa = pci.NUMANode
			}
			if numa < 0 {
				numa = 0
			}
			mem := sd.MemoryBytes
			if mem == 0 {
				if !opts.AllowInferred {
					return nil, nil, nil, fmt.Errorf("SMI device %s has memoryBytes=0: refusing fabricated default (pass --allow-inferred to approximate)", bdf)
				}
				mem = 32 * model.GiB
				inferred = true
			}
			devs = append(devs, devRec{
				vendor:        sd.Vendor,
				model:         sd.Model,
				driverVersion: sd.DriverVersion,
				bdf:           bdf,
				pciVendorID:   pci.PCIVendorID,
				pciDeviceID:   pci.PCIDeviceID,
				numaNode:      numa,
				networkID:     sd.NetworkID,
				memBytes:      mem,
			})
		}
	} else {
		// P1-22: Never silently fabricate NVIDIA A100/32GiB evidence when SMI was never collected!
		if !opts.AllowInferred {
			return nil, nil, nil, errors.New("capture bundle lacks SMI evidence: refusing to fabricate model/memory for authoritative profile/golden (collect SMI evidence or pass --allow-inferred)")
		}
		inferred = true
		for i, p := range bundle.PCIDevices {
			numa := p.NUMANode
			if numa < 0 {
				numa = 0
			}
			devs = append(devs, devRec{
				vendor:      p.Vendor,
				model:       defaultModelForVendor(p.Vendor),
				bdf:         strings.ToLower(p.BDF),
				pciVendorID: p.PCIVendorID,
				pciDeviceID: p.PCIDeviceID,
				numaNode:    numa,
				networkID:   i,
				memBytes:    32 * model.GiB,
			})
		}
	}
	if len(devs) == 0 {
		return nil, nil, nil, errors.New("capture bundle contains 0 accelerator devices")
	}

	// Group by (vendor, model) deterministically; check for heterogeneous memory/driver conflicts (Codex P2-07).
	type groupKey struct {
		vendor model.VendorID
		model  string
	}
	grouped := make(map[groupKey][]devRec)
	for _, d := range devs {
		k := groupKey{vendor: d.vendor, model: d.model}
		grouped[k] = append(grouped[k], d)
	}
	keys := make([]groupKey, 0, len(grouped))
	for k := range grouped {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].vendor != keys[j].vendor {
			return keys[i].vendor < keys[j].vendor
		}
		return keys[i].model < keys[j].model
	})

	// P2-07: Track claimed whole-card resourceNames so heterogeneous same-vendor models get distinct resource names
	// or explicit rejection instead of failing OwnershipPlan validation silently!
	usedResources := make(map[string]bool)
	numaSet := make(map[int]bool)
	var groups []v1alpha1.AcceleratorGroupSpec
	var goldenDevs []GoldenDeviceExpect

	for idx, k := range keys {
		list := grouped[k]
		sort.Slice(list, func(i, j int) bool { return list[i].bdf < list[j].bdf })

		// Verify uniform memory & driver version within a single group (P2-07).
		for _, d := range list[1:] {
			if d.memBytes != list[0].memBytes {
				return nil, nil, nil, fmt.Errorf("heterogeneous memory sizes (%d vs %d) for %s/%s cannot be collapsed into one group",
					list[0].memBytes, d.memBytes, k.vendor, k.model)
			}
			if d.driverVersion != list[0].driverVersion {
				return nil, nil, nil, fmt.Errorf("heterogeneous driver versions (%q vs %q) for %s/%s cannot be collapsed into one group",
					list[0].driverVersion, d.driverVersion, k.vendor, k.model)
			}
		}

		groupName := fmt.Sprintf("%s-pool-%d", k.vendor, idx)
		slots := make([]v1alpha1.SlotSpec, 0, len(list))
		for si, d := range list {
			numaSet[d.numaNode] = true
			slots = append(slots, v1alpha1.SlotSpec{
				SlotKey:   fmt.Sprintf("card-%d", si),
				PCIBDF:    d.bdf,
				NUMANode:  d.numaNode,
				NetworkID: d.networkID,
			})
			goldenDevs = append(goldenDevs, GoldenDeviceExpect{
				Vendor:        d.vendor,
				Model:         d.model,
				PCIBDF:        d.bdf,
				PCIVendorID:   d.pciVendorID,
				PCIDeviceID:   d.pciDeviceID,
				NUMANode:      d.numaNode,
				MemoryBytes:   d.memBytes,
				DriverVersion: d.driverVersion,
			})
		}

		resName := defaultResourceForVendor(k.vendor, k.model)
		if usedResources[resName] {
			resName = fmt.Sprintf("%s-%d", resName, idx)
		}
		usedResources[resName] = true

		groups = append(groups, v1alpha1.AcceleratorGroupSpec{
			Name:          groupName,
			Vendor:        k.vendor,
			Fidelity:      ownership.FidelityL1,
			Model:         k.model,
			DriverVersion: list[0].driverVersion,
			Count:         len(list),
			Slots:         slots,
			OwnershipPlan: ownership.OwnershipPlan{
				Resources: []ownership.ResourceOwnership{{
					ResourceName:     resName,
					Publisher:        ownership.PublisherKmockGPU,
					AllocationEngine: ownership.EngineDevicePlugin,
				}},
				MetricsPublisher: ownership.PublisherKmockGPU,
				HardwareSurfaces: ownership.PublisherDisabled,
			},
			Resources: v1alpha1.GroupResourcesSpec{
				Physical: v1alpha1.PhysicalResourceSpec{
					MemoryBytes: list[0].memBytes,
				},
				Allocatable: v1alpha1.AllocatableResourceSpec{
					MemoryBytes:        list[0].memBytes,
					ComputeBasisPoints: model.ComputeBasisPointsFull,
				},
			},
		})
	}

	var numaNodes []v1alpha1.NUMANodeSpec
	for id := range numaSet {
		numaNodes = append(numaNodes, v1alpha1.NUMANodeSpec{ID: id})
	}
	sort.Slice(numaNodes, func(i, j int) bool { return numaNodes[i].ID < numaNodes[j].ID })

	prof := &v1alpha1.MockNodeProfile{
		APIVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindProfile,
		Metadata:   v1alpha1.ObjectMeta{Name: profileName},
		Spec: v1alpha1.NodeProfileSpec{
			RandomSeed: 20261220,
			KernelLog: v1alpha1.KernelLogSpec{
				Mode:                fault.KernelLogSimulated,
				HostWriteAuthorized: false,
			},
			NodeTopology:      v1alpha1.NodeTopologySpec{NUMANodes: numaNodes},
			AcceleratorGroups: groups,
		},
	}
	prof.ApplyDefaults()
	if err := prof.Validate(); err != nil {
		return nil, nil, nil, fmt.Errorf("generated MockNodeProfile failed strict validation: %w", err)
	}

	body, err := yaml.Marshal(prof)
	if err != nil {
		return nil, nil, nil, err
	}
	var outBuf bytes.Buffer
	fmt.Fprintf(&outBuf, "# Generated by kmock-capture (collect -> scrub -> generate)\n")
	fmt.Fprintf(&outBuf, "# Provenance: host=%s capturedAt=%s pciDevices=%d smiDevices=%d inferred=%v\n",
		bundle.Host.Hostname, bundle.CapturedAt.UTC().Format(time.RFC3339), len(bundle.PCIDevices), len(bundle.SMIDevices), inferred)
	if inferred {
		fmt.Fprintf(&outBuf, "# Field sources: slots[].pciBDF & numaNode <- /sys/bus/pci; model/memoryBytes <- INFERRED (approx mode)\n")
	} else {
		fmt.Fprintf(&outBuf, "# Field sources: slots[].pciBDF & numaNode <- /sys/bus/pci; model/memoryBytes/driverVersion <- *-smi\n")
	}
	outBuf.Write(body)

	if _, err := v1alpha1.ParseProfile(outBuf.Bytes()); err != nil {
		return nil, nil, nil, fmt.Errorf("round-trip ParseProfile verification failed: %w", err)
	}

	metricSet := make(map[string]bool)
	for _, m := range bundle.Metrics {
		metricSet[m.Name] = true
	}
	var metricNames []string
	for name := range metricSet {
		metricNames = append(metricNames, name)
	}
	sort.Strings(metricNames)

	var hamiKeys []string
	for k := range bundle.HAMiAnnotations {
		hamiKeys = append(hamiKeys, k)
	}
	sort.Strings(hamiKeys)

	golden := &GoldenSnapshot{
		SchemaVersion:      BundleSchemaVersion,
		GeneratedAt:        time.Now().UTC(),
		ProfileName:        profileName,
		InferredFallback:   inferred,
		ExpectedDevices:    goldenDevs,
		ExpectedMetrics:    metricNames,
		ExpectedABISymbols: bundle.ABISymbols,
		ExpectedHAMiKeys:   hamiKeys,
	}

	return outBuf.Bytes(), golden, prof, nil
}

func defaultModelForVendor(v model.VendorID) string {
	switch v {
	case model.VendorNVIDIA:
		return "NVIDIA A100-SXM4-40GB"
	case model.VendorAscend:
		return "Ascend910B4"
	case model.VendorMetaX:
		return "MetaX C500"
	case model.VendorKunlunXin:
		return "KunlunXin R200"
	default:
		return "GenericAccelerator"
	}
}

func defaultResourceForVendor(v model.VendorID, modelName string) string {
	switch v {
	case model.VendorNVIDIA:
		return "nvidia.com/gpu"
	case model.VendorAscend:
		clean := strings.ReplaceAll(modelName, " ", "")
		if clean == "" {
			clean = "Ascend910B4"
		}
		return "huawei.com/" + clean
	case model.VendorMetaX:
		return "metax-tech.com/gpu"
	case model.VendorKunlunXin:
		return "kunlunxin.com/xpu"
	default:
		return fmt.Sprintf("kmockgpu.io/%s", v)
	}
}
