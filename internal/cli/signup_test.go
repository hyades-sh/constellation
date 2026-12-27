package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kemalcanbora/constellation/internal/managed"
)

func TestRunSignupInteractiveCLI(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/portal/start":
			var req managed.PortalStartRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req.Email != "alice@acme.io" || req.Tenant != "acme" || req.InviteCode != "BETA-42" {
				http.Error(w, `{"error":"bad start payload"}`, http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(managed.PortalStartResponse{
				ChallengeID:      "ch_1",
				Email:            req.Email,
				Tenant:           req.Tenant,
				ExpiresInSeconds: 600,
			})
		case "/v1/portal/verify":
			var req managed.PortalVerifyRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req.ChallengeID != "ch_1" || req.Code != "123456" {
				http.Error(w, `{"error":"invalid verification code"}`, http.StatusForbidden)
				return
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(managed.PortalSignupResponse{
				Tenant:       "acme",
				Email:        "alice@acme.io",
				Token:        "cst_cli_verified_token",
				HeadscaleURL: "https://lupiso.com",
				ControlURL:   "https://lupiso.com/constellation",
				EmailSent:    true,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client, err := managed.NewPublicClient(srv.URL, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	in := strings.NewReader("alice@acme.io\nacme\nBETA-42\n000000\n123456\n")
	var out bytes.Buffer
	if err := runSignup(context.Background(), client, srv.URL, "", "", "", in, &out); err != nil {
		t.Fatalf("runSignup failed: %v", err)
	}
	got := out.String()
	for _, want := range []string{
		"Sent a 6-digit verification code to alice@acme.io",
		"Invalid code (2 attempt(s) remaining).",
		`Tenant "acme" is ready`,
		"cst_cli_verified_token",
		"init --managed https://lupiso.com/constellation",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("output missing %q:\n%s", want, got)
		}
	}
}
