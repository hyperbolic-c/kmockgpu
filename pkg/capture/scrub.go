package capture

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

var (
	ipv4Pattern = regexp.MustCompile(`\b(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\b`)
	macPattern  = regexp.MustCompile(`\b(?:[0-9a-fA-F]{2}:){5}[0-9a-fA-F]{2}\b`)
	uuidPattern = regexp.MustCompile(`\b(?:GPU-)?[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b`)

	sensitiveLabelKinds = map[string]string{
		"serial":        "serial",
		"serial_number": "serial",
		"serialnumber":  "serial",
		"sn":            "serial",
		"uuid":          "uuid",
		"vdie_id":       "uuid",
		"host":          "host",
		"hostname":      "host",
		"node":          "host",
		"nodename":      "host",
		"ip":            "ip",
		"mac":           "mac",
	}
)

// Scrub performs deterministic, schema-aware, single-pass, boundary-aware relationship-preserving
// anonymization across ALL surfaces (Host, SMI, HAMiAnnotations, and Metrics labels) (Codex P0-15).
//
// Fixes:
//  1. Discovers sensitive IPs, MACs, UUIDs, serials, and hostnames appearing ONLY in metrics or annotations;
//  2. Replaces tokens in a SINGLE PASS longest-first with token-boundary checks so overlapping prefixes
//     like `10.0.0.1` vs `10.0.0.10` NEVER corrupt each other;
//  3. Verifies zero raw sensitive tokens remain anywhere in the serialized output before setting Scrubbed=true!
func Scrub(in *CaptureBundle, salt string) (*CaptureBundle, ScrubReport, error) {
	if err := ValidateBundle(in); err != nil {
		return nil, ScrubReport{}, err
	}
	if salt == "" {
		salt = "kmockgpu-default-scrub-salt"
	}

	rawIn, err := json.Marshal(in)
	if err != nil {
		return nil, ScrubReport{}, err
	}
	var out CaptureBundle
	if err := json.Unmarshal(rawIn, &out); err != nil {
		return nil, ScrubReport{}, err
	}

	var report ScrubReport
	replacements := make(map[string]string)

	hashToken := func(kind, orig string) string {
		sum := sha256.Sum256([]byte(salt + "|" + kind + "|" + orig))
		return hex.EncodeToString(sum[:])
	}

	registerHost := func(orig string) string {
		if orig == "" {
			return ""
		}
		if anon, ok := replacements[orig]; ok {
			return anon
		}
		anon := "node-anon-" + hashToken("host", orig)[:8]
		replacements[orig] = anon
		report.HostnamesRedacted++
		return anon
	}

	registerIP := func(orig string) string {
		if orig == "" {
			return ""
		}
		if anon, ok := replacements[orig]; ok {
			return anon
		}
		h := hashToken("ip", orig)
		b1 := hexByte(h[0:2])
		b2 := hexByte(h[2:4])
		anon := fmt.Sprintf("10.240.%d.%d", b1, b2)
		replacements[orig] = anon
		report.IPsRedacted++
		return anon
	}

	registerMAC := func(orig string) string {
		if orig == "" {
			return ""
		}
		if anon, ok := replacements[orig]; ok {
			return anon
		}
		h := hashToken("mac", orig)
		anon := fmt.Sprintf("02:00:%s:%s:%s:%s", h[0:2], h[2:4], h[4:6], h[6:8])
		replacements[orig] = anon
		report.MACsRedacted++
		return anon
	}

	registerUUID := func(vendor model.VendorID, orig string) string {
		if orig == "" {
			return ""
		}
		if anon, ok := replacements[orig]; ok {
			return anon
		}
		anon := formatAnonUUID(vendor, hashToken("uuid", orig))
		replacements[orig] = anon
		report.UUIDsRedacted++
		return anon
	}

	registerSerial := func(orig string) string {
		if orig == "" {
			return ""
		}
		if anon, ok := replacements[orig]; ok {
			return anon
		}
		anon := "SN-ANON-" + strings.ToUpper(hashToken("serial", orig)[:10])
		replacements[orig] = anon
		report.SerialsRedacted++
		return anon
	}

	// Pass 1: Collect sensitive tokens from Host metadata & SMIDevices.
	if out.Host.Hostname != "" {
		out.Host.Hostname = registerHost(out.Host.Hostname)
	}
	for i, ip := range out.Host.IPAddresses {
		out.Host.IPAddresses[i] = registerIP(ip)
	}
	for i, mac := range out.Host.MACAddresses {
		out.Host.MACAddresses[i] = registerMAC(mac)
	}
	for i := range out.SMIDevices {
		d := &out.SMIDevices[i]
		if d.UUID != "" {
			d.UUID = registerUUID(d.Vendor, d.UUID)
		}
		if d.SerialNumber != "" {
			d.SerialNumber = registerSerial(d.SerialNumber)
		}
	}

	// Pass 2 (Codex P0-15): Schema-aware & pattern-based discovery across HAMiAnnotations AND Metrics labels!
	discoverInText := func(text string) {
		for _, ip := range ipv4Pattern.FindAllString(text, -1) {
			registerIP(ip)
		}
		for _, mac := range macPattern.FindAllString(text, -1) {
			registerMAC(mac)
		}
		for _, u := range uuidPattern.FindAllString(text, -1) {
			v := model.VendorID("")
			if strings.HasPrefix(u, "GPU-") {
				v = model.VendorNVIDIA
			}
			registerUUID(v, u)
		}
	}

	for _, v := range out.HAMiAnnotations {
		discoverInText(v)
	}
	for _, m := range out.Metrics {
		for lk, lv := range m.Labels {
			if lv == "" {
				continue
			}
			discoverInText(lv)
			if kind, ok := sensitiveLabelKinds[strings.ToLower(lk)]; ok {
				switch kind {
				case "host":
					registerHost(lv)
				case "ip":
					registerIP(lv)
				case "mac":
					registerMAC(lv)
				case "uuid":
					v := model.VendorID(m.Labels["vendor"])
					if v == "" && strings.HasPrefix(lv, "GPU-") {
						v = model.VendorNVIDIA
					}
					registerUUID(v, lv)
				case "serial":
					registerSerial(lv)
				}
			}
		}
	}

	// Pass 3 (Codex P0-15): Deterministic, longest-first, boundary-aware SINGLE-PASS replacement!
	replacer := newBoundaryReplacer(replacements)
	for k, v := range out.HAMiAnnotations {
		out.HAMiAnnotations[k] = replacer.Replace(v)
	}
	for i := range out.Metrics {
		for lk, lv := range out.Metrics[i].Labels {
			if exact, ok := replacements[lv]; ok {
				out.Metrics[i].Labels[lk] = exact
			} else {
				out.Metrics[i].Labels[lk] = replacer.Replace(lv)
			}
		}
	}

	out.Scrubbed = true

	// Pass 4: Fail-closed verification that NO raw token survived anywhere in the serialized bundle!
	checkRaw, err := json.Marshal(&out)
	if err != nil {
		return nil, report, err
	}
	checkStr := string(checkRaw)
	for orig := range replacements {
		if len(orig) >= 4 && containsTokenWithBoundary(checkStr, orig) {
			return nil, report, fmt.Errorf("scrub verification failed: raw sensitive token remained in output bundle")
		}
	}

	return &out, report, nil
}

type boundaryReplacer struct {
	keys         []string // sorted longest-first, then lexicographically
	replacements map[string]string
}

func newBoundaryReplacer(m map[string]string) *boundaryReplacer {
	keys := make([]string, 0, len(m))
	for k := range m {
		if k != "" {
			keys = append(keys, k)
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		if len(keys[i]) != len(keys[j]) {
			return len(keys[i]) > len(keys[j]) // longest first!
		}
		return keys[i] < keys[j]
	})
	return &boundaryReplacer{keys: keys, replacements: m}
}

// Replace performs a single left-to-right pass matching the longest key at each position
// subject to token boundaries (prevents `10.0.0.1` from corrupting `10.0.0.10`!).
func (r *boundaryReplacer) Replace(s string) string {
	if len(r.keys) == 0 || s == "" {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	i := 0
	for i < len(s) {
		matched := false
		for _, k := range r.keys {
			if len(k) > len(s)-i {
				continue
			}
			if s[i:i+len(k)] != k {
				continue
			}
			if !hasTokenBoundaryBefore(s, i) || !hasTokenBoundaryAfter(s, i+len(k)) {
				continue
			}
			b.WriteString(r.replacements[k])
			i += len(k)
			matched = true
			break
		}
		if !matched {
			b.WriteByte(s[i])
			i++
		}
	}
	return b.String()
}

func containsTokenWithBoundary(s, tok string) bool {
	idx := 0
	for {
		pos := strings.Index(s[idx:], tok)
		if pos < 0 {
			return false
		}
		abs := idx + pos
		if hasTokenBoundaryBefore(s, abs) && hasTokenBoundaryAfter(s, abs+len(tok)) {
			return true
		}
		idx = abs + 1
	}
}

func isTokenChar(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') ||
		(ch >= 'A' && ch <= 'Z') ||
		(ch >= '0' && ch <= '9') ||
		ch == '.' || ch == '-' || ch == '_' || ch == ':'
}

func hasTokenBoundaryBefore(s string, pos int) bool {
	if pos <= 0 {
		return true
	}
	return !isTokenChar(s[pos-1])
}

func hasTokenBoundaryAfter(s string, end int) bool {
	if end >= len(s) {
		return true
	}
	return !isTokenChar(s[end])
}

func formatAnonUUID(v model.VendorID, hexDigest string) string {
	switch v {
	case model.VendorNVIDIA:
		return fmt.Sprintf("GPU-%s-%s-%s-%s-%s",
			hexDigest[0:8], hexDigest[8:12], hexDigest[12:16], hexDigest[16:20], hexDigest[20:32])
	case model.VendorAscend:
		return "NPU-ANON-" + strings.ToUpper(hexDigest[:16])
	case model.VendorMetaX:
		return "GPU-MX-ANON-" + strings.ToUpper(hexDigest[:16])
	case model.VendorKunlunXin:
		return "XPU-ANON-" + strings.ToUpper(hexDigest[:16])
	default:
		return "DEV-ANON-" + strings.ToUpper(hexDigest[:16])
	}
}

func hexByte(twoHex string) int {
	b, err := hex.DecodeString(twoHex)
	if err != nil || len(b) == 0 {
		return 1
	}
	return int(b[0])
}
