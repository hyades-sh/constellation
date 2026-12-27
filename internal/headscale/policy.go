package headscale

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// ConstellationPorts are the only Tailscale-mesh TCP ports used by Constellation
// (7443: agent gRPC + transfer receiver + peer ping; 7444: hub gRPC).
var ConstellationPorts = []string{"tcp:7443", "tcp:7444"}

// MergeTenantGrant ensures policyDoc contains an isolated grant allowing nodes of
// tenant ("<tenant>@") to talk only to each other on ConstellationPorts.
// Existing unrelated grants and top-level policy fields (groups, tagOwners, acls,
// hosts, ssh, etc.) are preserved.
func MergeTenantGrant(policyDoc, tenant string) (updated string, changed bool, err error) {
	if err := ValidateTenant(tenant); err != nil {
		return "", false, err
	}
	doc, err := parsePolicy(policyDoc)
	if err != nil {
		return "", false, err
	}
	grants, err := extractGrants(doc)
	if err != nil {
		return "", false, err
	}
	want := tenantGrant(tenant)
	for _, g := range grants {
		if isSameTenantGrant(g, tenant) {
			if stringSliceEqual(asStrings(g["ip"]), ConstellationPorts) {
				// Already present with exact ports; if policyDoc was empty we still write it
				// so Headscale stays fail-closed rather than empty/allow-all.
				if strings.TrimSpace(policyDoc) == "" {
					out, err := formatPolicy(doc, grants)
					return out, true, err
				}
				return policyDoc, false, nil
			}
			// Update ports in place if this exact tenant-only grant had different ports.
			g["ip"] = toAnySlice(ConstellationPorts)
			out, err := formatPolicy(doc, grants)
			return out, true, err
		}
	}
	grants = append(grants, want)
	out, err := formatPolicy(doc, grants)
	return out, true, err
}

// RemoveTenantGrant removes the Constellation isolation grant for tenant while
// preserving every other rule and keeping "grants": [] explicitly present so
// Headscale stays fail-closed instead of reverting to allow-all.
func RemoveTenantGrant(policyDoc, tenant string) (updated string, changed bool, err error) {
	if err := ValidateTenant(tenant); err != nil {
		return "", false, err
	}
	doc, err := parsePolicy(policyDoc)
	if err != nil {
		return "", false, err
	}
	grants, err := extractGrants(doc)
	if err != nil {
		return "", false, err
	}
	kept := make([]map[string]any, 0, len(grants))
	for _, g := range grants {
		if isSameTenantGrant(g, tenant) {
			changed = true
			continue
		}
		kept = append(kept, g)
	}
	if !changed {
		return policyDoc, false, nil
	}
	out, err := formatPolicy(doc, kept)
	return out, true, err
}

func tenantGrant(tenant string) map[string]any {
	principal := tenant + "@"
	return map[string]any{
		"src": []any{principal},
		"dst": []any{principal},
		"ip":  toAnySlice(ConstellationPorts),
	}
}

func isSameTenantGrant(g map[string]any, tenant string) bool {
	principal := tenant + "@"
	src := asStrings(g["src"])
	dst := asStrings(g["dst"])
	return len(src) == 1 && src[0] == principal && len(dst) == 1 && dst[0] == principal
}

func parsePolicy(raw string) (map[string]any, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return map[string]any{"grants": []any{}}, nil
	}
	clean := stripHuJSON(trimmed)
	var doc map[string]any
	if err := json.Unmarshal([]byte(clean), &doc); err != nil {
		return nil, fmt.Errorf("parse headscale policy: %w", err)
	}
	if doc == nil {
		doc = map[string]any{}
	}
	return doc, nil
}

func extractGrants(doc map[string]any) ([]map[string]any, error) {
	raw, exists := doc["grants"]
	if !exists || raw == nil {
		return []map[string]any{}, nil
	}
	list, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("headscale policy field \"grants\" must be an array")
	}
	out := make([]map[string]any, 0, len(list))
	for i, item := range list {
		m, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("headscale policy grants[%d] must be an object", i)
		}
		out = append(out, m)
	}
	return out, nil
}

func formatPolicy(doc map[string]any, grants []map[string]any) (string, error) {
	list := make([]any, len(grants))
	for i, g := range grants {
		list[i] = g
	}
	doc["grants"] = list
	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return "", err
	}
	return string(raw) + "\n", nil
}

func asStrings(v any) []string {
	list, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(list))
	for _, item := range list {
		s, ok := item.(string)
		if !ok {
			return nil
		}
		out = append(out, s)
	}
	return out
}

func toAnySlice(in []string) []any {
	out := make([]any, len(in))
	for i, s := range in {
		out[i] = s
	}
	return out
}

func stringSliceEqual(a, b []string) bool {
	return slices.Equal(a, b)
}

// stripHuJSON removes // line comments, /* */ block comments, and trailing commas
// outside of JSON string literals so Headscale HuJSON policies parse cleanly with encoding/json.
func stripHuJSON(src string) string {
	var noComments strings.Builder
	noComments.Grow(len(src))
	inString := false
	escaped := false
	for i := 0; i < len(src); i++ {
		c := src[i]
		if inString {
			noComments.WriteByte(c)
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' {
				inString = false
			}
			continue
		}
		if c == '"' {
			inString = true
			noComments.WriteByte(c)
			continue
		}
		if c == '/' && i+1 < len(src) {
			if src[i+1] == '/' {
				i += 2
				for i < len(src) && src[i] != '\n' {
					i++
				}
				if i < len(src) {
					noComments.WriteByte('\n')
				}
				continue
			}
			if src[i+1] == '*' {
				i += 2
				for i+1 < len(src) && !(src[i] == '*' && src[i+1] == '/') {
					i++
				}
				i++ // skip '/'
				continue
			}
		}
		noComments.WriteByte(c)
	}

	s := noComments.String()
	var out strings.Builder
	out.Grow(len(s))
	inString = false
	escaped = false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inString {
			out.WriteByte(c)
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' {
				inString = false
			}
			continue
		}
		if c == '"' {
			inString = true
			out.WriteByte(c)
			continue
		}
		if c == ',' {
			j := i + 1
			for j < len(s) && (s[j] == ' ' || s[j] == '\t' || s[j] == '\r' || s[j] == '\n') {
				j++
			}
			if j < len(s) && (s[j] == '}' || s[j] == ']') {
				continue // drop trailing comma
			}
		}
		out.WriteByte(c)
	}
	return out.String()
}
