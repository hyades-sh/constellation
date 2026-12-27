package managed

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/kemalcanbora/constellation/internal/headscale"
)

var sixDigits = regexp.MustCompile(`\b([0-9]{6})\b`)

func TestPortalInviteCodeOTPResendAndRateLimit(t *testing.T) {
	// Fake Headscale API.
	var policy string
	var policySet bool
	var users []headscale.User
	hsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/user":
			_ = json.NewEncoder(w).Encode(map[string]any{"users": users})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/user":
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			u := headscale.User{ID: "9", Name: body["name"]}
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
		default:
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer hsSrv.Close()

	// Fake Resend API.
	var sentEmails []map[string]any
	resendSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer re_test_key" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var payload map[string]any
		_ = json.NewDecoder(r.Body).Decode(&payload)
		sentEmails = append(sentEmails, payload)
		_ = json.NewEncoder(w).Encode(map[string]string{"id": "email_1"})
	}))
	defer resendSrv.Close()

	hsClient, err := headscale.New(hsSrv.URL, "hs-key", hsSrv.Client())
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenStore("")
	if err != nil {
		t.Fatal(err)
	}
	mailer := NewResendMailer("re_test_key", "Constellation <noreply@lupiso.com>", resendSrv.URL, resendSrv.Client())
	srv, err := NewServer(Config{
		Headscale:       hsClient,
		Store:           store,
		HeadscalePublic: "https://lupiso.com",
		ControlPublic:   "https://lupiso.com/constellation",
		AdminToken:      "admin-tok",
		InviteCodes:     []string{"BETA-42", "PARTNER-1"},
		Mailer:          mailer,
		NotifyEmail:     "owner@lupiso.com",
	})
	if err != nil {
		t.Fatal(err)
	}
	api := httptest.NewServer(srv)
	defer api.Close()

	// 1. GET / serves the embedded HTML portal page.
	pageResp, err := api.Client().Get(api.URL + "/")
	if err != nil || pageResp.StatusCode != http.StatusOK || !strings.Contains(pageResp.Header.Get("Content-Type"), "text/html") {
		t.Fatalf("GET /: status=%v ct=%q err=%v", pageResp.StatusCode, pageResp.Header.Get("Content-Type"), err)
	}
	pageResp.Body.Close()

	postJSON := func(path, ip string, body any) *http.Response {
		raw, _ := json.Marshal(body)
		req, _ := http.NewRequest(http.MethodPost, api.URL+path, bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Forwarded-For", ip)
		resp, err := api.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// 2. Wrong invite code is rejected with 403 before sending any email.
	r := postJSON("/v1/portal/start", "1.2.3.4", PortalStartRequest{Email: "alice@acme.io", Tenant: "acme", InviteCode: "WRONG"})
	r.Body.Close()
	if r.StatusCode != http.StatusForbidden || len(sentEmails) != 0 {
		t.Fatalf("wrong invite code: status=%d emails=%d", r.StatusCode, len(sentEmails))
	}

	// 3. Valid invite code sends a 6-digit OTP email and does NOT provision tenant yet.
	r = postJSON("/v1/portal/start", "1.2.3.4", PortalStartRequest{Email: "alice@acme.io", Tenant: "acme", InviteCode: "BETA-42"})
	var started PortalStartResponse
	_ = json.NewDecoder(r.Body).Decode(&started)
	r.Body.Close()
	if r.StatusCode != http.StatusOK || started.ChallengeID == "" || len(sentEmails) != 1 || store.HasTenant("acme") {
		t.Fatalf("start: status=%d resp=%+v emails=%d hasTenant=%v", r.StatusCode, started, len(sentEmails), store.HasTenant("acme"))
	}
	m := sixDigits.FindStringSubmatch(sentEmails[0]["subject"].(string))
	if len(m) != 2 {
		t.Fatalf("expected 6-digit OTP in subject, got %q", sentEmails[0]["subject"])
	}
	otp := m[1]

	// 4. Wrong OTP code is rejected with 403 and does NOT provision tenant.
	r = postJSON("/v1/portal/verify", "1.2.3.4", PortalVerifyRequest{ChallengeID: started.ChallengeID, Code: "999999"})
	r.Body.Close()
	if r.StatusCode != http.StatusForbidden || store.HasTenant("acme") {
		t.Fatalf("wrong otp: status=%d hasTenant=%v", r.StatusCode, store.HasTenant("acme"))
	}

	// 5. Correct 6-digit OTP provisions tenant, writes ACL, sends welcome + owner email, never emails token.
	r = postJSON("/v1/portal/verify", "1.2.3.4", PortalVerifyRequest{ChallengeID: started.ChallengeID, Code: otp})
	var created PortalSignupResponse
	_ = json.NewDecoder(r.Body).Decode(&created)
	r.Body.Close()
	if r.StatusCode != http.StatusCreated || !strings.HasPrefix(created.Token, TokenPrefix) || !created.EmailSent || created.Tenant != "acme" {
		t.Fatalf("verify: status=%d resp=%+v", r.StatusCode, created)
	}
	if len(sentEmails) != 3 {
		t.Fatalf("expected 3 Resend emails (otp + welcome + owner notice), got %d", len(sentEmails))
	}
	for _, em := range sentEmails {
		if strings.Contains(em["html"].(string), created.Token) {
			t.Fatal("plaintext CONSTELLATION_TOKEN must never be sent in email!")
		}
	}

	// 6. Replaying the same OTP challenge fails (single-use).
	r = postJSON("/v1/portal/verify", "1.2.3.4", PortalVerifyRequest{ChallengeID: started.ChallengeID, Code: otp})
	r.Body.Close()
	if r.StatusCode != http.StatusBadRequest {
		t.Fatalf("replayed otp status = %d, want 400", r.StatusCode)
	}

	// 7. Duplicate tenant name returns 409 Conflict before sending any email.
	r = postJSON("/v1/portal/start", "5.6.7.8", PortalStartRequest{Email: "eve@evil.io", Tenant: "acme", InviteCode: "PARTNER-1"})
	r.Body.Close()
	if r.StatusCode != http.StatusConflict {
		t.Fatalf("duplicate tenant status = %d, want 409", r.StatusCode)
	}

	// 8. Rate limiter blocks 6th start request from the same IP within window.
	for i := 0; i < 3; i++ {
		resp := postJSON("/v1/portal/start", "1.2.3.4", PortalStartRequest{Email: "x@y.io", Tenant: "other", InviteCode: "BAD"})
		resp.Body.Close()
	}
	r = postJSON("/v1/portal/start", "1.2.3.4", PortalStartRequest{Email: "x@y.io", Tenant: "other", InviteCode: "BETA-42"})
	r.Body.Close()
	if r.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 after 5 attempts from same IP, got %d", r.StatusCode)
	}
}

func TestPortalDisabledWithoutInviteCodes(t *testing.T) {
	hsClient, _ := headscale.New("http://127.0.0.1:1", "k", nil)
	store, _ := OpenStore("")
	srv, err := NewServer(Config{
		Headscale:       hsClient,
		Store:           store,
		HeadscalePublic: "https://lupiso.com",
		AdminToken:      "admin",
		KeyTTL:          time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET / without invite codes = %d, want 404", rec.Code)
	}
	rec2 := httptest.NewRecorder()
	srv.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/v1/portal/start", strings.NewReader(`{}`)))
	if rec2.Code != http.StatusForbidden {
		t.Fatalf("POST /v1/portal/start without invite codes = %d, want 403", rec2.Code)
	}
}
