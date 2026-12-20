package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/capture"
	"github.com/hyperbolic-c/kmockgpu/pkg/fault"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/defaults"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	sub := os.Args[1]
	args := os.Args[2:]

	switch sub {
	case "doctor":
		runDoctor(args)
	case "validate":
		runValidate(args)
	case "explain":
		runExplain(args)
	case "fault":
		runFault(args)
	case "diff":
		runDiff(args)
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", sub)
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "Usage: kmockctl <doctor|validate|explain|fault|diff> [flags]")
}

func runDiff(args []string) {
	fs := flag.NewFlagSet("diff", flag.ExitOnError)
	goldenPath := fs.String("golden", "", "Path to GoldenSnapshot JSON")
	candidatePath := fs.String("candidate", "", "Path to candidate CaptureBundle JSON")
	profilePath := fs.String("profile", "", "Optional MockNodeProfile YAML to synthesize a candidate CaptureBundle directly")
	nodeName := fs.String("node", "node-local", "Node name when synthesizing candidate from --profile")
	_ = fs.Parse(args)
	if fs.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "unexpected positional arguments: %v\n", fs.Args())
		os.Exit(2)
	}
	if *goldenPath == "" || (*candidatePath == "" && *profilePath == "") || (*candidatePath != "" && *profilePath != "") {
		fmt.Fprintln(os.Stderr, "Usage: kmockctl diff --golden <golden.json> (--candidate <bundle.json> | --profile <profile.yaml>)")
		os.Exit(2)
	}
	rawGolden, err := os.ReadFile(*goldenPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read golden %s: %v\n", *goldenPath, err)
		os.Exit(1)
	}
	var golden capture.GoldenSnapshot
	if err := json.Unmarshal(rawGolden, &golden); err != nil {
		fmt.Fprintf(os.Stderr, "parse golden: %v\n", err)
		os.Exit(1)
	}

	var cand *capture.CaptureBundle
	if *candidatePath != "" {
		rawCand, err := os.ReadFile(*candidatePath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "read candidate %s: %v\n", *candidatePath, err)
			os.Exit(1)
		}
		var b capture.CaptureBundle
		if err := json.Unmarshal(rawCand, &b); err != nil {
			fmt.Fprintf(os.Stderr, "parse candidate: %v\n", err)
			os.Exit(1)
		}
		cand = &b
	} else {
		prof, err := v1alpha1.LoadProfile(*profilePath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "load profile: %v\n", err)
			os.Exit(1)
		}
		reg := defaults.NewDefaultRegistry()
		view := model.ImmutableView{
			NodeName:     *nodeName,
			Revision:     1,
			Groups:       make(map[string]model.Inventory),
			DevicesByUID: make(map[string]model.DeviceSpec),
		}
		for _, g := range prof.Spec.AcceleratorGroups {
			vp, ok := reg.Get(g.Vendor)
			if !ok {
				fmt.Fprintf(os.Stderr, "unknown vendor %q\n", g.Vendor)
				os.Exit(1)
			}
			inv, err := vp.BuildInventory(model.NodeMeta{NodeName: *nodeName}, g, nil)
			if err != nil {
				fmt.Fprintf(os.Stderr, "build inventory: %v\n", err)
				os.Exit(1)
			}
			view.Groups[g.Name] = inv
			for _, d := range inv.Devices {
				view.DevicesByUID[d.Identity.UID] = d
			}
		}
		var metricsProviders []model.MetricsProvider
		for _, v := range reg.All() {
			if mp, ok := v.(model.MetricsProvider); ok {
				metricsProviders = append(metricsProviders, mp)
			}
		}
		exp := l1.NewUnifiedExporter(metricsProviders...)
		exp.UpdateView(view)
		metricsText, err := exp.RenderMetrics()
		if err != nil {
			fmt.Fprintf(os.Stderr, "render metrics: %v\n", err)
			os.Exit(1)
		}
		cand = capture.CaptureFromAgentView(view, metricsText, nil, nil)
	}

	report := capture.Diff(&golden, cand)
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(report)
	if !report.Passed {
		os.Exit(1)
	}
}

func runFault(args []string) {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "Usage: kmockctl fault <inject|clear|events> [--sock /run/kmockgpu/admin/control.sock] [--device <uid>] [--type <faultType>]")
		os.Exit(2)
	}
	action := args[0]
	fs := flag.NewFlagSet("fault", flag.ExitOnError)
	sock := fs.String("sock", "/run/kmockgpu/admin/control.sock", "Path to kmockgpu admin control socket")
	deviceUID := fs.String("device", "", "Target stable DeviceUID")
	faultType := fs.String("type", string(fault.FaultDeviceLost), "Fault type (device_lost|device_bus_absent|ecc_double_bit|page_retirement|contained_error)")
	afterSeq := fs.Uint64("after-seq", 0, "Return FaultEvents with sequence > after-seq")
	_ = fs.Parse(args[1:])

	var req agent.AdminRequest
	switch action {
	case "inject":
		req = agent.AdminRequest{Command: "fault_inject", DeviceUID: *deviceUID, FaultType: fault.FaultType(*faultType)}
	case "clear":
		req = agent.AdminRequest{Command: "fault_clear", DeviceUID: *deviceUID, FaultType: fault.FaultType(*faultType)}
	case "events":
		req = agent.AdminRequest{Command: "fault_events", AfterSeq: *afterSeq}
	default:
		fmt.Fprintf(os.Stderr, "unknown fault action %q\n", action)
		os.Exit(2)
	}

	resp, err := agent.SendAdminCommand(*sock, req, 5*time.Second)
	if err != nil {
		fmt.Fprintf(os.Stderr, "admin command failed: %v\n", err)
		os.Exit(1)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(resp)
}

func runDoctor(args []string) {
	fs := flag.NewFlagSet("doctor", flag.ExitOnError)
	asJSON := fs.Bool("json", false, "Output report as JSON")
	profilePath := fs.String("profile", "", "Optional MockNodeProfile to validate against probed node capabilities")
	_ = fs.Parse(args)

	report := inject.RunDoctor(inject.OSNodeProbe{})
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(report)
	} else {
		fmt.Printf("Runtime:           %s (containerd=%s)\n", report.RuntimeKind, report.ContainerdVersion)
		fmt.Printf("Kernel:            %s (procfs-hook>=5.12: %v, overlayfs: %v)\n", report.KernelVersion, report.ProcfsHookSupported, report.OverlayFSAvailable)
		fmt.Printf("NRI Available:     %v\n", report.NRIAvailable)
		fmt.Printf("Kubelet Socket:    %v\n", report.KubeletSockAvailable)
		fmt.Printf("TopologyManager:   %s (CPUManager: %s)\n", report.TopologyManagerPolicy, report.CPUManagerPolicy)
		fmt.Printf("L1 Supported:      %v\n", report.L1Supported)
		fmt.Printf("L2 Supported:      %v (recommended mode: %s)\n", report.L2Supported, report.RecommendedL2Mode)
		for _, w := range report.Warnings {
			fmt.Printf("WARNING: %s\n", w)
		}
		for _, b := range report.Blockers {
			fmt.Printf("BLOCKER: %s\n", b)
		}
	}

	if *profilePath != "" {
		prof, err := v1alpha1.LoadProfile(*profilePath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "profile error: %v\n", err)
			os.Exit(1)
		}
		if err := inject.ValidateProfileAgainstCapabilities(prof, report); err != nil {
			fmt.Fprintf(os.Stderr, "CAPABILITY REJECTED: %v\n", err)
			os.Exit(1)
		}
	}
}

func runValidate(args []string) {
	fs := flag.NewFlagSet("validate", flag.ExitOnError)
	profilePath := fs.String("profile", "", "Path to MockNodeProfile YAML")
	nodeName := fs.String("node", "node-local", "Node name for deterministic UID generation")
	_ = fs.Parse(args)

	if *profilePath == "" {
		fmt.Fprintln(os.Stderr, "--profile is required")
		os.Exit(2)
	}

	prof, err := v1alpha1.LoadProfile(*profilePath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "INVALID profile: %v\n", err)
		os.Exit(1)
	}

	specs, err := buildAndValidateBudgets(prof, *nodeName)
	if err != nil {
		fmt.Fprintf(os.Stderr, "VALIDATION FAILED: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("VALID profile %q (%d groups, %d kmockgpu-owned resources passed worst-case proto.Size() budget)\n",
		prof.Metadata.Name, len(prof.Spec.AcceleratorGroups), len(specs))
}

func runExplain(args []string) {
	fs := flag.NewFlagSet("explain", flag.ExitOnError)
	profilePath := fs.String("profile", "", "Path to MockNodeProfile YAML")
	nodeName := fs.String("node", "node-local", "Node name for deterministic UID generation")
	_ = fs.Parse(args)

	if *profilePath == "" {
		fmt.Fprintln(os.Stderr, "--profile is required")
		os.Exit(2)
	}
	prof, err := v1alpha1.LoadProfile(*profilePath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "profile error: %v\n", err)
		os.Exit(1)
	}
	specs, err := buildAndValidateBudgets(prof, *nodeName)
	if err != nil {
		fmt.Fprintf(os.Stderr, "budget error: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("Profile: %s (kernelLog.mode=%s)\n", prof.Metadata.Name, prof.Spec.KernelLog.Mode)
	for _, s := range specs {
		ids := make([]string, len(s.Devices))
		for i, d := range s.Devices {
			ids[i] = d.KubeletDevID
		}
		worst := l1.WorstCaseProtoSize(ids, s.IncludeTopology)
		fmt.Printf("  - resource=%s vendor=%s group=%s count=%d worstCaseBytes=%d (budget=%d)\n",
			s.ResourceName, s.Vendor, s.GroupName, len(s.Devices), worst, s.MaxListAndWatchBytes)
	}
}

func buildAndValidateBudgets(prof *v1alpha1.MockNodeProfile, nodeName string) ([]model.ResourceSpec, error) {
	reg := defaults.NewDefaultRegistry()
	view := model.ImmutableView{
		NodeName:     nodeName,
		Revision:     1,
		Groups:       make(map[string]model.Inventory),
		DevicesByUID: make(map[string]model.DeviceSpec),
	}
	for _, g := range prof.Spec.AcceleratorGroups {
		vp, ok := reg.Get(g.Vendor)
		if !ok {
			return nil, fmt.Errorf("unknown vendor %q", g.Vendor)
		}
		inv, err := vp.BuildInventory(model.NodeMeta{NodeName: nodeName}, g, nil)
		if err != nil {
			return nil, err
		}
		view.Groups[g.Name] = inv
		for _, d := range inv.Devices {
			view.DevicesByUID[d.Identity.UID] = d
		}
	}

	var specs []model.ResourceSpec
	for _, v := range reg.All() {
		rp, ok := v.(model.ResourceProvider)
		if !ok {
			continue
		}
		s, err := rp.BuildResources(view)
		if err != nil {
			return nil, err
		}
		for _, spec := range s {
			ids := make([]string, len(spec.Devices))
			for i, d := range spec.Devices {
				ids[i] = d.KubeletDevID
			}
			worst := l1.WorstCaseProtoSize(ids, spec.IncludeTopology)
			if err := l1.ValidateBudget(worst, spec.MaxListAndWatchBytes); err != nil {
				return nil, fmt.Errorf("resource %q: %w", spec.ResourceName, err)
			}
		}
		specs = append(specs, s...)
	}
	return specs, nil
}
