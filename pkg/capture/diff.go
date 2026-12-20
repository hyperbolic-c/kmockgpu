package capture

import (
	"errors"
	"fmt"
	"sort"
	"strings"
)

// ValidateGolden enforces fail-closed schema & completeness validation on a GoldenSnapshot
// so `{}` or empty/corrupt goldens NEVER produce a false-positive PASS (Codex P1-23)!
func ValidateGolden(g *GoldenSnapshot) error {
	if g == nil {
		return errors.New("golden snapshot is nil")
	}
	if g.SchemaVersion != BundleSchemaVersion {
		return fmt.Errorf("unsupported golden schemaVersion %q (expected %q)", g.SchemaVersion, BundleSchemaVersion)
	}
	if len(g.ExpectedDevices) == 0 {
		return errors.New("golden snapshot must declare at least one expectedDevice")
	}
	seen := make(map[string]bool, len(g.ExpectedDevices))
	for _, d := range g.ExpectedDevices {
		bdf := strings.ToLower(strings.TrimSpace(d.PCIBDF))
		if bdf == "" {
			return errors.New("golden expectedDevice missing pciBDF")
		}
		if seen[bdf] {
			return fmt.Errorf("golden snapshot contains duplicate expectedDevice pciBDF %q", bdf)
		}
		seen[bdf] = true
	}
	return nil
}

// Diff compares a candidate kmockgpu CaptureBundle against a scrubbed hardware GoldenSnapshot,
// strictly validating both inputs first and failing closed on missing required evidence (Codex P1-23 & P2-08).
func Diff(golden *GoldenSnapshot, candidate *CaptureBundle) DiffReport {
	var findings []DiffFinding
	if err := ValidateGolden(golden); err != nil {
		return DiffReport{
			Passed: false,
			Errors: 1,
			Findings: []DiffFinding{{
				Category: CatInvalidInput,
				Severity: SeverityError,
				Path:     "golden",
				Message:  err.Error(),
			}},
		}
	}
	if err := ValidateBundle(candidate); err != nil {
		return DiffReport{
			Passed: false,
			Errors: 1,
			Findings: []DiffFinding{{
				Category: CatInvalidInput,
				Severity: SeverityError,
				Path:     "candidate",
				Message:  err.Error(),
			}},
		}
	}

	candPCI := make(map[string]PCIDeviceRecord, len(candidate.PCIDevices))
	for _, p := range candidate.PCIDevices {
		candPCI[strings.ToLower(p.BDF)] = p
	}
	candSMI := make(map[string]SMIDeviceRecord, len(candidate.SMIDevices))
	for _, s := range candidate.SMIDevices {
		candSMI[strings.ToLower(s.PCIBDF)] = s
	}

	expectedBDFs := make(map[string]bool, len(golden.ExpectedDevices))
	for _, exp := range golden.ExpectedDevices {
		bdf := strings.ToLower(exp.PCIBDF)
		expectedBDFs[bdf] = true
		p, hasPCI := candPCI[bdf]
		s, hasSMI := candSMI[bdf]

		if !hasPCI && !hasSMI {
			findings = append(findings, DiffFinding{
				Category: CatMissingDevice,
				Severity: SeverityError,
				Path:     fmt.Sprintf("devices[%s]", bdf),
				Expected: fmt.Sprintf("%s %s", exp.Vendor, exp.Model),
				Actual:   "<missing>",
				Message:  fmt.Sprintf("expected %s device at PCI BDF %s is missing from candidate", exp.Vendor, bdf),
			})
			continue
		}

		// P1-23: Missing PCI evidence when golden specifies PCI identity/NUMA is an ERROR, not a silent bypass!
		if !hasPCI && (exp.PCIVendorID != "" || exp.NUMANode >= 0) {
			findings = append(findings, DiffFinding{
				Category: CatMissingEvidence,
				Severity: SeverityError,
				Path:     fmt.Sprintf("pci[%s]", bdf),
				Expected: fmt.Sprintf("vendor=%s numa=%d", exp.PCIVendorID, exp.NUMANode),
				Actual:   "<missing PCI evidence>",
				Message:  "candidate omitted required PCI evidence for expected device",
			})
		} else if hasPCI {
			if exp.PCIVendorID != "" && !strings.EqualFold(exp.PCIVendorID, p.PCIVendorID) {
				findings = append(findings, DiffFinding{
					Category: CatPCIIDDrift,
					Severity: SeverityError,
					Path:     fmt.Sprintf("pci[%s].vendorID", bdf),
					Expected: exp.PCIVendorID,
					Actual:   p.PCIVendorID,
					Message:  "PCI vendor ID mismatch",
				})
			}
			if exp.PCIDeviceID != "" && !strings.EqualFold(exp.PCIDeviceID, p.PCIDeviceID) {
				findings = append(findings, DiffFinding{
					Category: CatPCIIDDrift,
					Severity: SeverityWarning,
					Path:     fmt.Sprintf("pci[%s].deviceID", bdf),
					Expected: exp.PCIDeviceID,
					Actual:   p.PCIDeviceID,
					Message:  "PCI device ID differs from golden hardware capture",
				})
			}
			if exp.NUMANode >= 0 && exp.NUMANode != p.NUMANode {
				findings = append(findings, DiffFinding{
					Category: CatNUMAMismatch,
					Severity: SeverityError,
					Path:     fmt.Sprintf("pci[%s].numaNode", bdf),
					Expected: fmt.Sprintf("%d", exp.NUMANode),
					Actual:   fmt.Sprintf("%d", p.NUMANode),
					Message:  "NUMA topology mismatch",
				})
			}
		}

		// P1-23: Missing SMI evidence when golden specifies memory/model is an ERROR, not a silent bypass!
		if !hasSMI && (exp.MemoryBytes > 0 || exp.Model != "") {
			findings = append(findings, DiffFinding{
				Category: CatMissingEvidence,
				Severity: SeverityError,
				Path:     fmt.Sprintf("smi[%s]", bdf),
				Expected: fmt.Sprintf("model=%s memory=%d", exp.Model, exp.MemoryBytes),
				Actual:   "<missing SMI evidence>",
				Message:  "candidate omitted required SMI evidence for expected device",
			})
		} else if hasSMI {
			if exp.MemoryBytes > 0 && s.MemoryBytes != exp.MemoryBytes {
				findings = append(findings, DiffFinding{
					Category: CatMemoryMismatch,
					Severity: SeverityError,
					Path:     fmt.Sprintf("smi[%s].memoryBytes", bdf),
					Expected: fmt.Sprintf("%d", exp.MemoryBytes),
					Actual:   fmt.Sprintf("%d", s.MemoryBytes),
					Message:  "device memory capacity mismatch",
				})
			}
			if exp.Model != "" && s.Model != exp.Model {
				findings = append(findings, DiffFinding{
					Category: CatModelDrift,
					Severity: SeverityWarning,
					Path:     fmt.Sprintf("smi[%s].model", bdf),
					Expected: exp.Model,
					Actual:   s.Model,
					Message:  "device model string differs from golden capture",
				})
			}
			// P2-08: Compare driver versions when recorded in golden!
			if exp.DriverVersion != "" && s.DriverVersion != exp.DriverVersion {
				findings = append(findings, DiffFinding{
					Category: CatDriverVersionDrift,
					Severity: SeverityWarning,
					Path:     fmt.Sprintf("smi[%s].driverVersion", bdf),
					Expected: exp.DriverVersion,
					Actual:   s.DriverVersion,
					Message:  "driver version differs from golden capture",
				})
			}
		}
	}

	for bdf, s := range candSMI {
		if !expectedBDFs[bdf] {
			findings = append(findings, DiffFinding{
				Category: CatExtraDevice,
				Severity: SeverityWarning,
				Path:     fmt.Sprintf("devices[%s]", bdf),
				Expected: "<none>",
				Actual:   fmt.Sprintf("%s %s", s.Vendor, s.Model),
				Message:  fmt.Sprintf("unexpected extra device at PCI BDF %s", bdf),
			})
		}
	}

	candMetrics := make(map[string]bool, len(candidate.Metrics))
	for _, m := range candidate.Metrics {
		candMetrics[m.Name] = true
	}
	for _, expMetric := range golden.ExpectedMetrics {
		if !candMetrics[expMetric] {
			findings = append(findings, DiffFinding{
				Category: CatMissingMetric,
				Severity: SeverityError,
				Path:     fmt.Sprintf("metrics.%s", expMetric),
				Expected: "present",
				Actual:   "missing",
				Message:  fmt.Sprintf("expected exporter metric %q not emitted by candidate", expMetric),
			})
		}
	}

	libNames := make([]string, 0, len(golden.ExpectedABISymbols))
	for lib := range golden.ExpectedABISymbols {
		libNames = append(libNames, lib)
	}
	sort.Strings(libNames)
	for _, lib := range libNames {
		candSet := make(map[string]bool)
		for _, sym := range candidate.ABISymbols[lib] {
			candSet[sym] = true
		}
		for _, sym := range golden.ExpectedABISymbols[lib] {
			if !candSet[sym] {
				findings = append(findings, DiffFinding{
					Category: CatMissingABISymbol,
					Severity: SeverityError,
					Path:     fmt.Sprintf("abiSymbols[%s].%s", lib, sym),
					Expected: sym,
					Actual:   "<missing>",
					Message:  fmt.Sprintf("required ABI symbol %q missing from %s", sym, lib),
				})
			}
		}
	}

	for _, key := range golden.ExpectedHAMiKeys {
		val, ok := candidate.HAMiAnnotations[key]
		if !ok || strings.TrimSpace(val) == "" {
			findings = append(findings, DiffFinding{
				Category: CatAnnotationSchemaDrift,
				Severity: SeverityError,
				Path:     fmt.Sprintf("hamiAnnotations[%s]", key),
				Expected: "non-empty value",
				Actual:   "missing",
				Message:  fmt.Sprintf("expected HAMi annotation key %q missing or empty", key),
			})
		}
	}

	sort.Slice(findings, func(i, j int) bool {
		if findings[i].Severity != findings[j].Severity {
			return findings[i].Severity < findings[j].Severity
		}
		return findings[i].Path < findings[j].Path
	})

	var errCnt, warnCnt int
	for _, f := range findings {
		if f.Severity == SeverityError {
			errCnt++
		} else {
			warnCnt++
		}
	}
	return DiffReport{
		Passed:   errCnt == 0,
		Errors:   errCnt,
		Warnings: warnCnt,
		Findings: findings,
	}
}
