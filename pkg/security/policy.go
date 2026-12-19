package security

import (
	"fmt"
	"strings"
)

// ManagementWhitelistRule grants read-only ManagementView ONLY when all specified fields match (§6.1).
type ManagementWhitelistRule struct {
	Namespace      string
	ServiceAccount string
	RequiredLabels map[string]string
}

// PodIdentity describes a Pod requesting a UDS/Mokka view.
type PodIdentity struct {
	Namespace      string
	Name           string
	ServiceAccount string
	Labels         map[string]string
	Annotations    map[string]string // Untrusted! Ordinary Pods MUST NOT gain ManagementView via annotations.
}

// AuthorizeManagementView returns true ONLY if the pod matches a non-empty cluster-admin whitelist rule (P1-10).
// Every rule MUST specify at least Namespace AND ServiceAccount (empty/wildcard rules are rejected fail-closed).
// Self-declared annotations (e.g., mokka.nvidia.com/inject=management) are NEVER sufficient.
func AuthorizeManagementView(pod PodIdentity, whitelist []ManagementWhitelistRule) bool {
	if pod.Namespace == "" || pod.ServiceAccount == "" {
		return false
	}
	for _, rule := range whitelist {
		if rule.Namespace == "" || rule.ServiceAccount == "" {
			continue // Reject over-broad/empty rule fail-closed!
		}
		if pod.Namespace != rule.Namespace || pod.ServiceAccount != rule.ServiceAccount {
			continue
		}
		labelsMatch := true
		for k, v := range rule.RequiredLabels {
			if pod.Labels[k] != v {
				labelsMatch = false
				break
			}
		}
		if labelsMatch {
			return true
		}
	}
	return false
}

// AdmissionPatchRequest models a Kubernetes API PATCH submitted by kmockgpu-agent,
// evaluated against the §6.1 ValidatingAdmissionPolicy rules (K8s >= 1.30).
type AdmissionPatchRequest struct {
	AgentNodeName      string   // Verified from ServiceAccount / Node identity
	TargetResource     string   // "nodes" | "pods" | "configmaps"
	TargetNodeName     string   // Target node name (or pod.spec.nodeName)
	MutatedFields      []string // JSON-patch paths, e.g. "/metadata/annotations/hami.io~1vgpu-devices-allocated"
	MutatedAnnotations []string // Decoded annotation keys being added/updated/deleted
}

// AllowedAgentAnnotationPrefixes lists the ONLY annotation prefixes kmockgpu-agent may patch (§6.1).
var AllowedAgentAnnotationPrefixes = []string{
	"kmockgpu.io/",
	"hami.io/",
	"huawei.com/",
	"metax-tech.com/",
	"kunlunxin.com/",
}

// ValidateAgentPatch enforces §6.1 ValidatingAdmissionPolicy invariants:
//  1. Agent may patch ONLY its own node or pods scheduled on its own node.
//  2. Agent may mutate ONLY /metadata/annotations/* and /metadata/labels/kmockgpu.io/* (never pod spec/containers/status).
//  3. Every mutated annotation key must match AllowedAgentAnnotationPrefixes.
func ValidateAgentPatch(req AdmissionPatchRequest) error {
	if req.AgentNodeName == "" {
		return fmt.Errorf("denied: missing authenticated agent node identity")
	}
	if req.TargetResource != "nodes" && req.TargetResource != "pods" {
		return fmt.Errorf("denied: kmockgpu-agent cannot patch resource %q", req.TargetResource)
	}
	if req.TargetNodeName != req.AgentNodeName {
		return fmt.Errorf("denied: agent on node %q cannot patch %s belonging to node %q",
			req.AgentNodeName, req.TargetResource, req.TargetNodeName)
	}

	for _, field := range req.MutatedFields {
		isAnno := strings.HasPrefix(field, "/metadata/annotations/")
		isKmockLabel := strings.HasPrefix(field, "/metadata/labels/kmockgpu.io")
		if !isAnno && !isKmockLabel {
			return fmt.Errorf("denied: agent may not mutate field %q", field)
		}
	}

	for _, key := range req.MutatedAnnotations {
		if !hasAllowedPrefix(key) {
			return fmt.Errorf("denied: annotation key %q is outside kmockgpu-agent allowed prefixes", key)
		}
	}

	return nil
}

// AllowedAgentAnnotationExactKeys lists exact annotation keys permitted in addition to prefixes (§6.1, P0-14).
var AllowedAgentAnnotationExactKeys = map[string]bool{
	"hami-vnpu-core": true,
	"predicate-time": true,
}

func hasAllowedPrefix(key string) bool {
	if AllowedAgentAnnotationExactKeys[key] {
		return true
	}
	for _, p := range AllowedAgentAnnotationPrefixes {
		if strings.HasPrefix(key, p) {
			return true
		}
	}
	return false
}
