package headscale

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestValidateTenant(t *testing.T) {
	for _, ok := range []string{"a", "acme", "tenant-1", "org-42-prod"} {
		if err := ValidateTenant(ok); err != nil {
			t.Errorf("ValidateTenant(%q) unexpected error: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "Acme", "acme@", "-acme", "acme-", "a_b", "a b", strings.Repeat("a", 64)} {
		if err := ValidateTenant(bad); err == nil {
			t.Errorf("ValidateTenant(%q) expected error, got nil", bad)
		}
	}
}

func TestMergeAndRemoveTenantGrant(t *testing.T) {
	// 1. Starting from empty policy creates an isolated grant for tenant acme.
	doc, changed, err := MergeTenantGrant("", "acme")
	if err != nil || !changed {
		t.Fatalf("MergeTenantGrant empty: changed=%v err=%v", changed, err)
	}
	// Idempotent second call makes no change.
	doc2, changed, err := MergeTenantGrant(doc, "acme")
	if err != nil || changed || doc2 != doc {
		t.Fatalf("MergeTenantGrant idempotent: changed=%v err=%v", changed, err)
	}

	// 2. Adding a second tenant keeps both isolated and preserves existing entries.
	doc, changed, err = MergeTenantGrant(doc, "beta")
	if err != nil || !changed {
		t.Fatalf("MergeTenantGrant beta: changed=%v err=%v", changed, err)
	}
	var parsed struct {
		Grants []struct {
			Src []string `json:"src"`
			Dst []string `json:"dst"`
			IP  []string `json:"ip"`
		} `json:"grants"`
	}
	if err := json.Unmarshal([]byte(doc), &parsed); err != nil {
		t.Fatalf("invalid JSON output: %v\n%s", err, doc)
	}
	if len(parsed.Grants) != 2 {
		t.Fatalf("want 2 isolated grants, got %d: %s", len(parsed.Grants), doc)
	}
	if parsed.Grants[0].Src[0] != "acme@" || parsed.Grants[0].Dst[0] != "acme@" ||
		parsed.Grants[1].Src[0] != "beta@" || parsed.Grants[1].Dst[0] != "beta@" {
		t.Fatalf("unexpected grants: %+v", parsed.Grants)
	}
	for _, g := range parsed.Grants {
		if len(g.IP) != 2 || g.IP[0] != "tcp:7443" || g.IP[1] != "tcp:7444" {
			t.Fatalf("unexpected ports: %+v", g.IP)
		}
	}

	// 3. Removing one tenant leaves the other intact.
	doc, changed, err = RemoveTenantGrant(doc, "acme")
	if err != nil || !changed {
		t.Fatalf("RemoveTenantGrant acme: changed=%v err=%v", changed, err)
	}
	if strings.Contains(doc, "acme@") || !strings.Contains(doc, "beta@") {
		t.Fatalf("unexpected doc after removing acme:\n%s", doc)
	}

	// 4. Removing the last tenant keeps explicit `"grants": []` (fail-closed, never `{}`).
	doc, changed, err = RemoveTenantGrant(doc, "beta")
	if err != nil || !changed {
		t.Fatalf("RemoveTenantGrant beta: changed=%v err=%v", changed, err)
	}
	if !strings.Contains(doc, `"grants": []`) {
		t.Fatalf("expected explicit empty grants array for fail-closed policy, got:\n%s", doc)
	}
}

func TestMergeTenantGrantPreservesHuJSONAndCustomRules(t *testing.T) {
	hujson := `{
  // Hand-edited Headscale policy with URLs inside strings: "https://example.com/a//b"
  "groups": {
    "group:ops": ["ops@",],
  },
  /* Keep existing custom grants untouched */
  "grants": [
    {
      "src": ["group:ops"],
      "dst": ["tag:bastion"],
      "ip": ["tcp:22",],
    },
  ],
}`
	doc, changed, err := MergeTenantGrant(hujson, "acme")
	if err != nil || !changed {
		t.Fatalf("MergeTenantGrant HuJSON: changed=%v err=%v", changed, err)
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(doc), &parsed); err != nil {
		t.Fatalf("output not valid JSON: %v\n%s", err, doc)
	}
	if _, ok := parsed["groups"]; !ok {
		t.Fatalf("lost groups section:\n%s", doc)
	}
	grants := parsed["grants"].([]any)
	if len(grants) != 2 {
		t.Fatalf("want 2 grants (custom + acme), got %d:\n%s", len(grants), doc)
	}
}
