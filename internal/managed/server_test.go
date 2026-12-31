package managed

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kemalcanbora/constellation/internal/headscale"
)

func TestManagedMultiTenantIsolationAndLifecycle(t *testing.T) {
	// Fake Headscale v1 REST API backing our Managed control plane.
	var (
		nextUserID = 1
		users      []headscale.User
		policy     string
		policySet  bool
		nodes      = []headscale.Node{
			{ID: "101", Name: "constellation-k3s-pc", IPAddresses: []string{"100.64.0.10"}, User: headscale.User{ID: "1", Name: "acme"}},
			{ID: "102", Name: "constellation-agx15", IPAddresses: []string{"100.64.0.11"}, User: headscale.User{ID: "1", Name: "acme"}},
			{ID: "201", Name: "constellation-beta-1", IPAddresses: []string{"100.64.0.20"}, User: headscale.User{ID: "2", Name: "beta"}},
		}
		lastKeyUser string
	)
	hsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/user":
			_ = json.NewEncoder(w).Encode(map[string]any{"users": users})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/user":
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			u := headscale.User{ID: string(rune('0' + nextUserID)), Name: body["name"]}
			nextUserID++
			users = append(users, u)
			_ = json.NewEncoder(w).Encode(map[string]any{"user": u})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/policy":
			if !policySet {
				http.Error(w, `{"message":"acl policy not found"}`, http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]string{"policy": policy})
		case r.Method == http.MethodPut && r.URL.Path == "/api/v1/policy":
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			policy = body["policy"]
			policySet = true
			_ = json.NewEncoder(w).Encode(map[string]string{"policy": policy})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/preauthkey":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			lastKeyUser = body["user"].(string)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"preAuthKey": map[string]any{
					"id":         "k1",
					"user":       map[string]string{"id": lastKeyUser},
					"key":        "hskey-auth-for-user-" + lastKeyUser,
					"expiration": time.Now().UTC().Add(30 * time.Minute),
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/node":
			wantUser := r.URL.Query().Get("user")
			var out []headscale.Node
			for _, n := range nodes {
				if wantUser == "" || n.User.Name == wantUser {
					out = append(out, n)
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"nodes": out})
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/v1/node/"):
			id := strings.TrimPrefix(r.URL.Path, "/api/v1/node/")
			kept := nodes[:0]
			for _, n := range nodes {
				if n.ID != id {
					kept = append(kept, n)
				}
			}
			nodes = kept
			w.WriteHeader(http.StatusOK)
		default:
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer hsSrv.Close()

	hsClient, err := headscale.New(hsSrv.URL, "hs-admin-secret", hsSrv.Client())
	if err != nil {
		t.Fatal(err)
	}
	storePath := filepath.Join(t.TempDir(), "tenants.json")
	store, err := OpenStore(storePath)
	if err != nil {
		t.Fatal(err)
	}
	const adminToken = "super-admin-token"
	srv, err := NewServer(Config{
		Headscale:       hsClient,
		Store:           store,
		HeadscalePublic: "https://mesh.hyades.sh",
		AdminToken:      adminToken,
	})
	if err != nil {
		t.Fatal(err)
	}
	api := httptest.NewServer(srv)
	defer api.Close()

	ctx := context.Background()
	admin, err := NewClient(api.URL, adminToken, api.Client())
	if err != nil {
		t.Fatal(err)
	}

	// 1. Admin creates two independent tenants: acme and beta.
	acmeCreated, err := admin.CreateTenant(ctx, "acme")
	if err != nil {
		t.Fatalf("CreateTenant acme: %v", err)
	}
	betaCreated, err := admin.CreateTenant(ctx, "beta")
	if err != nil {
		t.Fatalf("CreateTenant beta: %v", err)
	}
	if !strings.HasPrefix(acmeCreated.Token, TokenPrefix) || acmeCreated.HeadscaleURL != "https://mesh.hyades.sh" || !acmeCreated.ACLChanged {
		t.Fatalf("unexpected acme create response: %+v", acmeCreated)
	}

	// 2. Store file on disk must NEVER contain plaintext tokens, and reload must still verify tokens.
	diskRaw, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(diskRaw), acmeCreated.Token) || strings.Contains(string(diskRaw), betaCreated.Token) {
		t.Fatal("tenant store leaked plaintext token to disk!")
	}
	reloaded, err := OpenStore(storePath)
	if err != nil {
		t.Fatal(err)
	}
	if rec, ok := reloaded.Lookup(acmeCreated.Token); !ok || rec.Tenant != "acme" {
		t.Fatalf("reloaded store lookup failed: %+v %v", rec, ok)
	}

	// 3. Policy isolates both tenants strictly on Constellation ports.
	if !strings.Contains(policy, `"acme@"`) || !strings.Contains(policy, `"beta@"`) || !strings.Contains(policy, `"tcp:7443"`) {
		t.Fatalf("unexpected multi-tenant policy:\n%s", policy)
	}

	// 4. Customer acme mints a single-use key strictly scoped to acme.
	acmeClient, err := NewClient(api.URL, acmeCreated.Token, api.Client())
	if err != nil {
		t.Fatal(err)
	}
	minted, err := acmeClient.MintKey(ctx, true)
	if err != nil {
		t.Fatalf("acme MintKey: %v", err)
	}
	if minted.Tenant != "acme" || minted.HeadscaleURL != "https://mesh.hyades.sh" || minted.PreAuthKey != "hskey-auth-for-user-1" {
		t.Fatalf("unexpected minted key: %+v", minted)
	}

	// 5. Cross-tenant isolation: acme CANNOT call admin APIs and CANNOT delete beta's node by IP!
	if _, err := acmeClient.ListTenants(ctx); err == nil {
		t.Fatal("customer token was allowed to call admin ListTenants")
	}
	crossCleanup, err := acmeClient.CleanupNodes(ctx, "100.64.0.20", "")
	if err != nil || crossCleanup.Deleted != 0 {
		t.Fatalf("cross-tenant cleanup should delete 0 nodes, got %+v err=%v", crossCleanup, err)
	}
	// acme CAN clean up its own node.
	ownCleanup, err := acmeClient.CleanupNodes(ctx, "100.64.0.10", "")
	if err != nil || ownCleanup.Deleted != 1 {
		t.Fatalf("own cleanup should delete 1 node, got %+v err=%v", ownCleanup, err)
	}

	// 6. Admin revokes acme: deletes remaining acme node (102), removes acme@ ACL, revokes token, leaves beta intact.
	delResp, err := admin.DeleteTenant(ctx, "acme")
	if err != nil {
		t.Fatalf("DeleteTenant acme: %v", err)
	}
	if delResp.TokensRevoked != 1 || delResp.NodesDeleted != 1 || !delResp.ACLChanged {
		t.Fatalf("unexpected DeleteTenant response: %+v", delResp)
	}
	if strings.Contains(policy, `"acme@"`) || !strings.Contains(policy, `"beta@"`) {
		t.Fatalf("policy after deleting acme:\n%s", policy)
	}
	if _, err := acmeClient.MintKey(ctx, false); err == nil {
		t.Fatal("revoked acme token still worked")
	}

	// Beta still works cleanly after acme was deleted.
	betaClient, err := NewClient(api.URL, betaCreated.Token, api.Client())
	if err != nil {
		t.Fatal(err)
	}
	betaKey, err := betaClient.MintKey(ctx, false)
	if err != nil || betaKey.Tenant != "beta" || betaKey.PreAuthKey != "hskey-auth-for-user-2" {
		t.Fatalf("beta should keep working: %+v err=%v", betaKey, err)
	}
}
