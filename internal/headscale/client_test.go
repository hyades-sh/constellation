package headscale

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestClientUserKeyPolicyAndNodeLifecycle(t *testing.T) {
	const wantToken = "hs-api-secret"
	var (
		users        = []User{{ID: "1", Name: "existing"}}
		policy       = ""
		policySet    = false
		deletedNodes []string
		lastKeyReq   map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+wantToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/user":
			_ = json.NewEncoder(w).Encode(map[string]any{"users": users})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/user":
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			u := User{ID: "7", Name: body["name"]}
			users = append(users, u)
			_ = json.NewEncoder(w).Encode(map[string]any{"user": u})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/preauthkey":
			_ = json.NewDecoder(r.Body).Decode(&lastKeyReq)
			// Headscale v0.28+/v0.29 returns "user" as an object in preAuthKey responses.
			_ = json.NewEncoder(w).Encode(map[string]any{
				"preAuthKey": map[string]any{
					"id":         "10",
					"user":       map[string]string{"id": lastKeyReq["user"].(string), "name": "acme"},
					"key":        "hskey-auth-fresh",
					"reusable":   lastKeyReq["reusable"].(bool),
					"ephemeral":  lastKeyReq["ephemeral"].(bool),
					"expiration": time.Now().UTC().Add(30 * time.Minute),
				},
			})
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
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/node":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"nodes": []Node{
					{ID: "41", Name: "constellation-hub", IPAddresses: []string{"100.64.0.1"}, User: User{ID: "7", Name: "acme"}},
					{ID: "42", Name: "constellation-edge", IPAddresses: []string{"100.64.0.2"}, User: User{ID: "7", Name: "acme"}},
					{ID: "99", Name: "constellation-edge", IPAddresses: []string{"100.64.0.99"}, User: User{ID: "1", Name: "existing"}},
				},
			})
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/v1/node/"):
			deletedNodes = append(deletedNodes, strings.TrimPrefix(r.URL.Path, "/api/v1/node/"))
			w.WriteHeader(http.StatusOK)
		default:
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client, err := New(srv.URL, wantToken, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// EnsureUser creates missing tenant and reuses existing tenant.
	u1, err := client.EnsureUser(ctx, "existing")
	if err != nil || u1.ID != "1" {
		t.Fatalf("EnsureUser existing: %+v %v", u1, err)
	}
	u2, err := client.EnsureUser(ctx, "acme")
	if err != nil || u2.ID != "7" || u2.Name != "acme" {
		t.Fatalf("EnsureUser acme: %+v %v", u2, err)
	}

	// CreatePreAuthKey passes numeric user ID string, single-use, non-ephemeral.
	key, err := client.CreatePreAuthKey(ctx, u2.ID, PreAuthKeyOptions{TTL: 20 * time.Minute})
	if err != nil || key.Key != "hskey-auth-fresh" {
		t.Fatalf("CreatePreAuthKey: %+v %v", key, err)
	}
	if lastKeyReq["user"] != "7" || lastKeyReq["reusable"] != false || lastKeyReq["ephemeral"] != false {
		t.Fatalf("unexpected preauthkey payload: %+v", lastKeyReq)
	}

	// EnsureTenantPolicy initializes policy on 404, then becomes idempotent.
	changed, err := client.EnsureTenantPolicy(ctx, "acme")
	if err != nil || !changed {
		t.Fatalf("EnsureTenantPolicy 1st: changed=%v err=%v", changed, err)
	}
	changed, err = client.EnsureTenantPolicy(ctx, "acme")
	if err != nil || changed {
		t.Fatalf("EnsureTenantPolicy 2nd: changed=%v err=%v", changed, err)
	}

	// DeleteMatchingNodes only deletes matching node inside tenant "acme", never "existing".
	n, err := client.DeleteMatchingNodes(ctx, "acme", "100.64.0.2", "constellation-edge")
	if err != nil || n != 1 || len(deletedNodes) != 1 || deletedNodes[0] != "42" {
		t.Fatalf("DeleteMatchingNodes by IP: n=%d deleted=%v err=%v", n, deletedNodes, err)
	}
	n, err = client.DeleteMatchingNodes(ctx, "acme", "", "constellation-hub")
	if err != nil || n != 1 || len(deletedNodes) != 2 || deletedNodes[1] != "41" {
		t.Fatalf("DeleteMatchingNodes by hostname: n=%d deleted=%v err=%v", n, deletedNodes, err)
	}
}

func TestEnsureTenantPolicyFileModeError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"message":"policy update is disabled for non-database policy mode"}`, http.StatusInternalServerError)
	}))
	defer srv.Close()

	client, err := New(srv.URL, "k", srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.EnsureTenantPolicy(context.Background(), "acme")
	if !errors.Is(err, ErrPolicyFileMode) {
		t.Fatalf("expected ErrPolicyFileMode, got: %v", err)
	}
}
