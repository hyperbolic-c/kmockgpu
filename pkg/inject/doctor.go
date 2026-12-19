package inject

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
)

// NodeProbe abstracts OS/runtime capability inspection for both live nodes (`kmockctl doctor`) and tests (E14).
type NodeProbe interface {
	RuntimeKind() string        // "containerd" | "k3s-containerd" | "unknown"
	ContainerdVersion() string  // e.g., "2.4.3", "2.0.5", "1.7.30"
	NRISocketAvailable() bool   // True if /var/run/nri/nri.sock exists & is reachable
	KubeletSockAvailable() bool // True if /var/lib/kubelet/device-plugins/kubelet.sock exists
	KernelVersion() string      // e.g., "6.8.0"
	OverlayFSAvailable() bool
	HasCapMknod() bool
	SELinuxMode() string           // "disabled" | "permissive" | "enforcing"
	TopologyManagerPolicy() string // "none" | "best-effort" | "restricted" | "single-numa-node"
	CPUManagerPolicy() string      // "none" | "static"
}

// DoctorReport summarizes probed node capabilities, recommended delivery mode, and actionable diagnostics (§5.4).
type DoctorReport struct {
	RuntimeKind           string   `json:"runtimeKind"`
	ContainerdVersion     string   `json:"containerdVersion"`
	NRIAvailable          bool     `json:"nriAvailable"`
	KubeletSockAvailable  bool     `json:"kubeletSockAvailable"`
	KernelVersion         string   `json:"kernelVersion"`
	ProcfsHookSupported   bool     `json:"procfsHookSupported"` // Requires Linux >= 5.12 Mount API
	OverlayFSAvailable    bool     `json:"overlayFSAvailable"`
	HasCapMknod           bool     `json:"hasCapMknod"`
	SELinuxMode           string   `json:"selinuxMode"`
	TopologyManagerPolicy string   `json:"topologyManagerPolicy"`
	CPUManagerPolicy      string   `json:"cpuManagerPolicy"`
	L1Supported           bool     `json:"l1Supported"`
	L2Supported           bool     `json:"l2Supported"`
	RecommendedL2Mode     string   `json:"recommendedL2Mode"` // "raw/cdi" | "raw" | "unsupported"
	Warnings              []string `json:"warnings,omitempty"`
	Blockers              []string `json:"blockers,omitempty"`
}

// RunDoctor evaluates node runtime capabilities following architecture v2.1 §5.4 matrix.
func RunDoctor(probe NodeProbe) DoctorReport {
	r := DoctorReport{
		RuntimeKind:           probe.RuntimeKind(),
		ContainerdVersion:     probe.ContainerdVersion(),
		NRIAvailable:          probe.NRISocketAvailable(),
		KubeletSockAvailable:  probe.KubeletSockAvailable(),
		KernelVersion:         probe.KernelVersion(),
		OverlayFSAvailable:    probe.OverlayFSAvailable(),
		HasCapMknod:           probe.HasCapMknod(),
		SELinuxMode:           probe.SELinuxMode(),
		TopologyManagerPolicy: probe.TopologyManagerPolicy(),
		CPUManagerPolicy:      probe.CPUManagerPolicy(),
		L1Supported:           true,
	}

	major, minor := parseMajorMinor(r.ContainerdVersion)
	kMaj, kMin := parseMajorMinor(r.KernelVersion)
	r.ProcfsHookSupported = kMaj > 5 || (kMaj == 5 && kMin >= 12)

	if !r.KubeletSockAvailable {
		r.Warnings = append(r.Warnings, "kubelet device-plugin socket not found on host; L1 requires kubelet socket mount in cluster mode")
	}

	if !r.NRIAvailable {
		r.L2Supported = false
		r.RecommendedL2Mode = "unsupported"
		r.Blockers = append(r.Blockers, fmt.Sprintf(
			"NRI socket unavailable on %s (containerd %s): L1-A/B/C works, but L2 hardware injection is disabled (fail-closed, no Mutating Webhook fallback)",
			r.RuntimeKind, r.ContainerdVersion))
	} else {
		r.L2Supported = true
		switch {
		case major == 2 && minor == 0:
			// containerd 2.0.x has NRI+CDI device drop bug -> force raw mode (§5.4).
			r.RecommendedL2Mode = "raw"
			r.Warnings = append(r.Warnings, "containerd 2.0.x detected: forcing L2 NRI 'raw' mode to avoid 2.0.x NRI+CDI device-drop defect (upgrade to >=2.1 for raw/cdi)")
		case major >= 2 && minor >= 1:
			r.RecommendedL2Mode = "raw/cdi"
		case major == 1 && minor >= 7:
			r.RecommendedL2Mode = "raw"
			r.Warnings = append(r.Warnings, "containerd 1.7.x detected: ensure NRI is explicitly enabled and containerd >= 1.7.30 for NRI+CDI")
		default:
			r.RecommendedL2Mode = "raw"
		}
	}

	if !r.ProcfsHookSupported {
		r.Warnings = append(r.Warnings, fmt.Sprintf("kernel %s < 5.12: /proc/driver injection via procfs-hook (openat2/mount_setattr) unavailable", r.KernelVersion))
	}
	if !r.OverlayFSAvailable {
		r.Warnings = append(r.Warnings, "overlayfs unavailable: Go-consumer /sys/bus/pci merged view unavailable")
	}
	if r.TopologyManagerPolicy == "" || r.TopologyManagerPolicy == "none" {
		r.Warnings = append(r.Warnings, "kubelet TopologyManager policy is 'none': reporting Device Plugin TopologyInfo.Nodes alone will not enforce NUMA alignment")
	}
	if r.SELinuxMode == "enforcing" {
		r.Warnings = append(r.Warnings, "SELinux enforcing detected: verify container_t UDS connect & read-only bind label policy")
	}

	return r
}

// ValidateProfileAgainstCapabilities enforces §5.4 & E14 fail-closed rules:
//   - L1 profiles succeed even when NRI is absent (e.g., K3s without NRI enabled).
//   - Any group requesting `fidelity: l2` MUST fail closed with a clear diagnostic if NRI is unavailable.
func ValidateProfileAgainstCapabilities(profile *v1alpha1.MockNodeProfile, report DoctorReport) error {
	var errs []error
	for _, g := range profile.Spec.AcceleratorGroups {
		if g.Fidelity == ownership.FidelityL2 && !report.L2Supported {
			errs = append(errs, fmt.Errorf(
				"group %q requests fidelity=l2, but node (%s, containerd=%s) does not support L2: NRI socket unavailable (run `kmockctl doctor` for remediation; L1-A/B/C remains supported)",
				g.Name, report.RuntimeKind, report.ContainerdVersion))
		}
	}
	return errors.Join(errs...)
}

// OSNodeProbe inspects the local host filesystem for `kmockctl doctor`.
type OSNodeProbe struct {
	NRISockPath     string
	KubeletSockPath string
}

func (p OSNodeProbe) RuntimeKind() string {
	if _, err := os.Stat("/run/k3s/containerd/containerd.sock"); err == nil {
		return "k3s-containerd"
	}
	if _, err := os.Stat("/run/containerd/containerd.sock"); err == nil {
		return "containerd"
	}
	return runtime.GOOS + "-local"
}

func (p OSNodeProbe) ContainerdVersion() string { return "unknown" }

func (p OSNodeProbe) NRISocketAvailable() bool {
	candidates := []string{p.NRISockPath, "/var/run/nri/nri.sock", "/run/k3s/nri/nri.sock"}
	for _, c := range candidates {
		if c == "" {
			continue
		}
		// P0-12 / P1-11: Verify target is an actual Unix domain socket (never accept a regular file like go.mod!).
		if fi, err := os.Stat(c); err == nil && fi.Mode()&os.ModeSocket != 0 {
			return true
		}
	}
	return false
}

func (p OSNodeProbe) KubeletSockAvailable() bool {
	path := p.KubeletSockPath
	if path == "" {
		path = "/var/lib/kubelet/device-plugins/kubelet.sock"
	}
	fi, err := os.Stat(path)
	return err == nil && fi.Mode()&os.ModeSocket != 0
}

func (p OSNodeProbe) KernelVersion() string {
	if raw, err := os.ReadFile("/proc/sys/kernel/osrelease"); err == nil {
		return strings.TrimSpace(string(raw))
	}
	return "0.0"
}

func (p OSNodeProbe) OverlayFSAvailable() bool {
	raw, err := os.ReadFile("/proc/filesystems")
	if err != nil {
		return false
	}
	return strings.Contains(string(raw), "overlay")
}

func (p OSNodeProbe) HasCapMknod() bool             { return os.Geteuid() == 0 }
func (p OSNodeProbe) SELinuxMode() string           { return "disabled" }
func (p OSNodeProbe) TopologyManagerPolicy() string { return "none" }
func (p OSNodeProbe) CPUManagerPolicy() string      { return "none" }

func parseMajorMinor(ver string) (int, int) {
	ver = strings.TrimPrefix(strings.TrimSpace(ver), "v")
	parts := strings.Split(ver, ".")
	if len(parts) < 2 {
		return 0, 0
	}
	maj, _ := strconv.Atoi(parts[0])
	minStr := parts[1]
	for i, ch := range minStr {
		if ch < '0' || ch > '9' {
			minStr = minStr[:i]
			break
		}
	}
	minor, _ := strconv.Atoi(minStr)
	return maj, minor
}
