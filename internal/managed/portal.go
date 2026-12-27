package managed

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	_ "embed"
	"encoding/base64"
	"fmt"
	"log"
	"math/big"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/kemalcanbora/constellation/internal/headscale"
)

//go:embed portal.html
var portalHTML []byte

const (
	otpTTL         = 10 * time.Minute
	otpMaxAttempts = 5
)

// PortalStartRequest initiates email OTP verification after validating the beta invite code.
type PortalStartRequest struct {
	Email      string `json:"email"`
	Tenant     string `json:"tenant"`
	InviteCode string `json:"inviteCode"`
}

// PortalStartResponse returns the challenge ID needed for /v1/portal/verify.
type PortalStartResponse struct {
	ChallengeID      string `json:"challengeId"`
	Email            string `json:"email"`
	Tenant           string `json:"tenant"`
	ExpiresInSeconds int    `json:"expiresInSeconds"`
}

// PortalVerifyRequest submits the 6-digit code sent to the customer's email.
type PortalVerifyRequest struct {
	ChallengeID string `json:"challengeId"`
	Code        string `json:"code"`
}

// PortalSignupResponse returns the one-time customer token and setup details.
type PortalSignupResponse struct {
	Tenant       string `json:"tenant"`
	Email        string `json:"email"`
	Token        string `json:"token"`
	HeadscaleURL string `json:"headscaleUrl"`
	ControlURL   string `json:"controlUrl,omitempty"`
	EmailSent    bool   `json:"emailSent"`
}

type otpChallenge struct {
	email     string
	tenant    string
	codeHash  string
	expiresAt time.Time
	attempts  int
}

type otpStore struct {
	mu    sync.Mutex
	items map[string]*otpChallenge
}

func newOTPStore() *otpStore {
	return &otpStore{items: map[string]*otpChallenge{}}
}

func (o *otpStore) create(email, tenant string) (challengeID, code string, err error) {
	n, err := rand.Int(rand.Reader, big.NewInt(1_000_000))
	if err != nil {
		return "", "", fmt.Errorf("generate otp: %w", err)
	}
	code = fmt.Sprintf("%06d", n.Int64())

	rawID := make([]byte, 18)
	if _, err := rand.Read(rawID); err != nil {
		return "", "", fmt.Errorf("generate challenge id: %w", err)
	}
	challengeID = base64.RawURLEncoding.EncodeToString(rawID)

	now := time.Now()
	o.mu.Lock()
	defer o.mu.Unlock()
	for k, c := range o.items {
		if now.After(c.expiresAt) {
			delete(o.items, k)
		}
	}
	o.items[challengeID] = &otpChallenge{
		email:     email,
		tenant:    tenant,
		codeHash:  hashToken(code),
		expiresAt: now.Add(otpTTL),
	}
	return challengeID, code, nil
}

func (o *otpStore) remove(challengeID string) {
	o.mu.Lock()
	delete(o.items, challengeID)
	o.mu.Unlock()
}

// verify checks code against challengeID in constant time. On success the challenge
// is consumed (single-use) and (email, tenant) are returned.
func (o *otpStore) verify(challengeID, code string) (email, tenant string, status int, errMsg string) {
	now := time.Now()
	wantHash := []byte(hashToken(strings.TrimSpace(code)))
	o.mu.Lock()
	defer o.mu.Unlock()
	ch, ok := o.items[challengeID]
	if !ok {
		return "", "", http.StatusBadRequest, "verification session not found or expired; please start again"
	}
	if now.After(ch.expiresAt) {
		delete(o.items, challengeID)
		return "", "", http.StatusBadRequest, "verification code expired; please request a new code"
	}
	if subtle.ConstantTimeCompare([]byte(ch.codeHash), wantHash) != 1 {
		ch.attempts++
		if ch.attempts >= otpMaxAttempts {
			delete(o.items, challengeID)
			return "", "", http.StatusForbidden, "too many wrong codes; please request a new code"
		}
		return "", "", http.StatusForbidden, "invalid verification code"
	}
	email, tenant = ch.email, ch.tenant
	delete(o.items, challengeID)
	return email, tenant, http.StatusOK, ""
}

func (s *Server) handlePortalPage(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if len(s.inviteCodes) == 0 {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(portalHTML)
}

func (s *Server) handlePortalStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if len(s.inviteCodes) == 0 {
		writeError(w, http.StatusForbidden, "self-serve portal is disabled")
		return
	}
	if s.mailer == nil {
		writeError(w, http.StatusServiceUnavailable, "email verification is unavailable (RESEND_API is not configured)")
		return
	}
	if !s.limiter.allow(clientIP(r)) {
		writeError(w, http.StatusTooManyRequests, "too many signup attempts; please wait a few minutes and try again")
		return
	}
	var req PortalStartRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if !s.validInviteCode(strings.TrimSpace(req.InviteCode)) {
		writeError(w, http.StatusForbidden, "invalid invite code")
		return
	}
	email := strings.TrimSpace(req.Email)
	if err := validateEmail(email); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	tenant := strings.ToLower(strings.TrimSpace(req.Tenant))
	if err := headscale.ValidateTenant(tenant); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if s.store.HasTenant(tenant) {
		writeError(w, http.StatusConflict, fmt.Sprintf("tenant %q is already taken; choose another name", tenant))
		return
	}

	challengeID, code, err := s.otps.create(email, tenant)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("create verification challenge: %v", err))
		return
	}
	mailCtx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	if err := s.mailer.SendVerificationCode(mailCtx, email, tenant, code, otpTTL); err != nil {
		s.otps.remove(challengeID)
		log.Printf("portal verification email to %s failed: %v", email, err)
		writeError(w, http.StatusBadGateway, "could not send verification email; please check the address and try again")
		return
	}

	writeJSON(w, http.StatusOK, PortalStartResponse{
		ChallengeID:      challengeID,
		Email:            email,
		Tenant:           tenant,
		ExpiresInSeconds: int(otpTTL.Seconds()),
	})
}

func (s *Server) handlePortalVerify(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if len(s.inviteCodes) == 0 {
		writeError(w, http.StatusForbidden, "self-serve portal is disabled")
		return
	}
	if !s.verifyLimiter.allow(clientIP(r)) {
		writeError(w, http.StatusTooManyRequests, "too many verification attempts; please wait a few minutes and try again")
		return
	}
	var req PortalVerifyRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	challengeID := strings.TrimSpace(req.ChallengeID)
	code := strings.TrimSpace(req.Code)
	if challengeID == "" || len(code) != 6 {
		writeError(w, http.StatusBadRequest, "enter the 6-digit verification code from your email")
		return
	}
	email, tenant, status, errMsg := s.otps.verify(challengeID, code)
	if errMsg != "" {
		writeError(w, status, errMsg)
		return
	}

	// Serialize tenant uniqueness check + Headscale provisioning + token issue
	// so two concurrent signups cannot claim the same tenant name.
	ctx := r.Context()
	s.policyMu.Lock()
	if s.store.HasTenant(tenant) {
		s.policyMu.Unlock()
		writeError(w, http.StatusConflict, fmt.Sprintf("tenant %q is already taken; choose another name", tenant))
		return
	}
	user, err := s.hs.EnsureUser(ctx, tenant)
	if err != nil {
		s.policyMu.Unlock()
		writeError(w, http.StatusBadGateway, fmt.Sprintf("ensure headscale user: %v", err))
		return
	}
	if _, err := s.hs.EnsureTenantPolicy(ctx, tenant); err != nil {
		s.policyMu.Unlock()
		writeError(w, http.StatusBadGateway, fmt.Sprintf("update headscale ACL: %v", err))
		return
	}
	token, rec, err := s.store.Issue(tenant, user.ID, email)
	s.policyMu.Unlock()
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("issue token: %v", err))
		return
	}

	emailSent := false
	if s.mailer != nil {
		controlURL := s.controlPublic
		if controlURL == "" {
			controlURL = s.headscalePublic + "/constellation"
		}
		mailCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		if err := s.mailer.SendWelcome(mailCtx, email, rec.Tenant, controlURL, s.headscalePublic); err != nil {
			log.Printf("portal welcome email to %s failed: %v", email, err)
		} else {
			emailSent = true
		}
		if s.notifyEmail != "" {
			if err := s.mailer.SendOwnerNotice(mailCtx, s.notifyEmail, email, rec.Tenant); err != nil {
				log.Printf("portal owner notice to %s failed: %v", s.notifyEmail, err)
			}
		}
		cancel()
	}

	writeJSON(w, http.StatusCreated, PortalSignupResponse{
		Tenant:       rec.Tenant,
		Email:        email,
		Token:        token,
		HeadscaleURL: s.headscalePublic,
		ControlURL:   s.controlPublic,
		EmailSent:    emailSent,
	})
}

func (s *Server) validInviteCode(got string) bool {
	if got == "" {
		return false
	}
	matched := 0
	for _, want := range s.inviteCodes {
		if subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1 {
			matched = 1
		}
	}
	return matched == 1
}

func validateEmail(email string) error {
	if len(email) < 5 || len(email) > 254 || strings.ContainsAny(email, " \t\r\n") {
		return fmt.Errorf("invalid email address %q", email)
	}
	local, domain, ok := strings.Cut(email, "@")
	if !ok || local == "" || domain == "" || strings.Contains(domain, "@") || !strings.Contains(domain, ".") ||
		strings.HasPrefix(domain, ".") || strings.HasSuffix(domain, ".") {
		return fmt.Errorf("invalid email address %q", email)
	}
	return nil
}

func clientIP(r *http.Request) string {
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		first, _, _ := strings.Cut(xff, ",")
		if ip := strings.TrimSpace(first); ip != "" {
			return ip
		}
	}
	host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr))
	if err == nil && host != "" {
		return host
	}
	return strings.TrimSpace(r.RemoteAddr)
}

// ipLimiter implements a simple per-IP sliding window rate limiter.
type ipLimiter struct {
	mu     sync.Mutex
	max    int
	window time.Duration
	hits   map[string][]time.Time
}

func newIPLimiter(maxAttempts int, window time.Duration) *ipLimiter {
	if maxAttempts <= 0 {
		maxAttempts = 5
	}
	if window <= 0 {
		window = 10 * time.Minute
	}
	return &ipLimiter{max: maxAttempts, window: window, hits: map[string][]time.Time{}}
}

func (l *ipLimiter) allow(ip string) bool {
	now := time.Now()
	cutoff := now.Add(-l.window)
	l.mu.Lock()
	defer l.mu.Unlock()
	prev := l.hits[ip]
	kept := prev[:0]
	for _, ts := range prev {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	if len(kept) >= l.max {
		l.hits[ip] = kept
		return false
	}
	l.hits[ip] = append(kept, now)
	return true
}
