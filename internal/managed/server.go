package managed

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/kemalcanbora/constellation/internal/headscale"
)

// Server exposes the multi-tenant Managed Headscale control API and optional
// invite-only self-serve onboarding portal.
type Server struct {
	hs              *headscale.Client
	store           *Store
	headscalePublic string
	controlPublic   string
	adminToken      string
	inviteCodes     []string
	mailer          Mailer
	notifyEmail     string
	limiter         *ipLimiter
	verifyLimiter   *ipLimiter
	otps            *otpStore
	keyTTL          time.Duration
	policyMu        sync.Mutex
	mux             *http.ServeMux
}

// Config configures a Managed Server.
type Config struct {
	Headscale       *headscale.Client
	Store           *Store
	HeadscalePublic string        // Public HTTPS URL Tailscale clients connect to, e.g. https://lupiso.com
	ControlPublic   string        // Optional public HTTPS URL of this control plane, e.g. https://lupiso.com/constellation
	AdminToken      string        // Required Bearer token for /v1/admin/* endpoints
	InviteCodes     []string      // Non-empty enables invite-only self-serve portal on GET / and POST /v1/portal/signup
	Mailer          Mailer        // Optional transactional mailer (e.g. ResendMailer)
	NotifyEmail     string        // Optional operator email notified on new beta signups
	KeyTTL          time.Duration // Pre-auth key TTL (default headscale.DefaultKeyTTL)
}

// NewServer constructs a Managed control plane HTTP handler.
func NewServer(cfg Config) (*Server, error) {
	if cfg.Headscale == nil {
		return nil, errors.New("managed server: headscale client is required")
	}
	if cfg.Store == nil {
		return nil, errors.New("managed server: store is required")
	}
	if strings.TrimSpace(cfg.HeadscalePublic) == "" {
		return nil, errors.New("managed server: public headscale URL is required")
	}
	if strings.TrimSpace(cfg.AdminToken) == "" {
		return nil, errors.New("managed server: admin token is required")
	}
	ttl := cfg.KeyTTL
	if ttl <= 0 {
		ttl = headscale.DefaultKeyTTL
	}
	var codes []string
	for _, c := range cfg.InviteCodes {
		if t := strings.TrimSpace(c); t != "" {
			codes = append(codes, t)
		}
	}
	s := &Server{
		hs:              cfg.Headscale,
		store:           cfg.Store,
		headscalePublic: strings.TrimRight(strings.TrimSpace(cfg.HeadscalePublic), "/"),
		controlPublic:   strings.TrimRight(strings.TrimSpace(cfg.ControlPublic), "/"),
		adminToken:      strings.TrimSpace(cfg.AdminToken),
		inviteCodes:     codes,
		mailer:          cfg.Mailer,
		notifyEmail:     strings.TrimSpace(cfg.NotifyEmail),
		limiter:         newIPLimiter(5, 10*time.Minute),
		verifyLimiter:   newIPLimiter(15, 10*time.Minute),
		otps:            newOTPStore(),
		keyTTL:          ttl,
		mux:             http.NewServeMux(),
	}
	s.mux.HandleFunc("/", s.handlePortalPage)
	s.mux.HandleFunc("/healthz", s.handleHealth)
	s.mux.HandleFunc("/v1/portal/start", s.handlePortalStart)
	s.mux.HandleFunc("/v1/portal/verify", s.handlePortalVerify)
	s.mux.HandleFunc("/v1/admin/tenants", s.handleAdminTenants)
	s.mux.HandleFunc("/v1/admin/tenants/", s.handleAdminTenantByName)
	s.mux.HandleFunc("/v1/keys", s.handleMintKey)
	s.mux.HandleFunc("/v1/nodes/cleanup", s.handleCleanupNodes)
	return s, nil
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) requireAdmin(w http.ResponseWriter, r *http.Request) bool {
	tok := bearerToken(r)
	if tok == "" || subtle.ConstantTimeCompare([]byte(tok), []byte(s.adminToken)) != 1 {
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return false
	}
	return true
}

func (s *Server) requireTenant(w http.ResponseWriter, r *http.Request) (TenantRecord, bool) {
	rec, ok := s.store.Lookup(bearerToken(r))
	if !ok {
		writeError(w, http.StatusUnauthorized, "invalid or revoked tenant token")
		return TenantRecord{}, false
	}
	return rec, true
}

// CreateTenantRequest is sent by an admin to onboard a tenant and mint a scoped token.
type CreateTenantRequest struct {
	Tenant string `json:"tenant"`
	Email  string `json:"email,omitempty"`
}

// CreateTenantResponse is returned once when a tenant token is created.
type CreateTenantResponse struct {
	Tenant       string `json:"tenant"`
	UserID       string `json:"userId"`
	Token        string `json:"token"`
	TokenPrefix  string `json:"tokenPrefix"`
	HeadscaleURL string `json:"headscaleUrl"`
	ACLChanged   bool   `json:"aclChanged"`
}

func (s *Server) handleAdminTenants(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]any{"tenants": s.store.List()})
	case http.MethodPost:
		var req CreateTenantRequest
		if err := decodeJSON(r, &req); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		if err := headscale.ValidateTenant(req.Tenant); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		ctx := r.Context()
		user, err := s.hs.EnsureUser(ctx, req.Tenant)
		if err != nil {
			writeError(w, http.StatusBadGateway, fmt.Sprintf("ensure headscale user: %v", err))
			return
		}
		aclChanged, err := s.ensureTenantPolicyLocked(ctx, req.Tenant)
		if err != nil {
			writeError(w, http.StatusBadGateway, fmt.Sprintf("update headscale ACL: %v", err))
			return
		}
		token, rec, err := s.store.Issue(req.Tenant, user.ID, strings.TrimSpace(req.Email))
		if err != nil {
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("issue token: %v", err))
			return
		}
		writeJSON(w, http.StatusCreated, CreateTenantResponse{
			Tenant:       rec.Tenant,
			UserID:       rec.UserID,
			Token:        token,
			TokenPrefix:  rec.TokenPrefix,
			HeadscaleURL: s.headscalePublic,
			ACLChanged:   aclChanged,
		})
	default:
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

// DeleteTenantResponse reports what was removed when revoking a tenant.
type DeleteTenantResponse struct {
	Tenant        string `json:"tenant"`
	TokensRevoked int    `json:"tokensRevoked"`
	NodesDeleted  int    `json:"nodesDeleted"`
	ACLChanged    bool   `json:"aclChanged"`
}

func (s *Server) handleAdminTenantByName(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	if r.Method != http.MethodDelete {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	tenant := strings.TrimPrefix(r.URL.Path, "/v1/admin/tenants/")
	if err := headscale.ValidateTenant(tenant); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	ctx := r.Context()
	// Delete all Headscale nodes owned by this tenant first.
	nodes, err := s.hs.ListNodes(ctx, tenant)
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("list tenant nodes: %v", err))
		return
	}
	deletedNodes := 0
	for _, n := range nodes {
		if err := s.hs.DeleteNode(ctx, n.ID); err != nil {
			writeError(w, http.StatusBadGateway, fmt.Sprintf("delete node %s: %v", n.ID, err))
			return
		}
		deletedNodes++
	}
	// Remove this tenant's ACL grant (keeps "grants": [] fail-closed, preserves all other tenants).
	// Note: we intentionally do NOT delete the Headscale user record because Headscale v0.26-v0.29
	// has a cascade bug where deleting a user flushes all pre-auth keys system-wide.
	aclChanged, err := s.removeTenantPolicyLocked(ctx, tenant)
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("remove tenant ACL: %v", err))
		return
	}
	revoked, err := s.store.RevokeTenant(tenant)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("revoke tokens: %v", err))
		return
	}
	writeJSON(w, http.StatusOK, DeleteTenantResponse{
		Tenant:        tenant,
		TokensRevoked: revoked,
		NodesDeleted:  deletedNodes,
		ACLChanged:    aclChanged,
	})
}

// MintKeyRequest is sent by a customer CLI with its scoped tenant token.
type MintKeyRequest struct {
	EnsureACL bool `json:"ensureAcl"`
}

// MintKeyResponse returns the public Headscale URL and a single-use pre-auth key
// strictly scoped to the caller's tenant.
type MintKeyResponse struct {
	HeadscaleURL string    `json:"headscaleUrl"`
	Tenant       string    `json:"tenant"`
	PreAuthKey   string    `json:"preAuthKey"`
	ExpiresAt    time.Time `json:"expiresAt"`
	ACLChanged   bool      `json:"aclChanged"`
}

func (s *Server) handleMintKey(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	rec, ok := s.requireTenant(w, r)
	if !ok {
		return
	}
	var req MintKeyRequest
	if r.Body != nil {
		if err := decodeOptionalJSON(r, &req); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	ctx := r.Context()
	// Always resolve tenant strictly from rec (never trust caller-supplied tenant names).
	user, err := s.hs.EnsureUser(ctx, rec.Tenant)
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("ensure tenant user: %v", err))
		return
	}
	var aclChanged bool
	if req.EnsureACL {
		aclChanged, err = s.ensureTenantPolicyLocked(ctx, rec.Tenant)
		if err != nil {
			writeError(w, http.StatusBadGateway, fmt.Sprintf("ensure tenant ACL: %v", err))
			return
		}
	}
	preAuth, err := s.hs.CreatePreAuthKey(ctx, user.ID, headscale.PreAuthKeyOptions{
		Reusable:  false,
		Ephemeral: false,
		TTL:       s.keyTTL,
	})
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("create pre-auth key: %v", err))
		return
	}
	writeJSON(w, http.StatusOK, MintKeyResponse{
		HeadscaleURL: s.headscalePublic,
		Tenant:       rec.Tenant,
		PreAuthKey:   preAuth.Key,
		ExpiresAt:    preAuth.Expiration,
		ACLChanged:   aclChanged,
	})
}

// CleanupNodesRequest identifies a leaving cluster's Tailscale IP / hostname inside the caller's tenant.
type CleanupNodesRequest struct {
	IP       string `json:"ip"`
	Hostname string `json:"hostname"`
}

// CleanupNodesResponse reports how many nodes were deleted inside the caller's tenant.
type CleanupNodesResponse struct {
	Tenant  string `json:"tenant"`
	Deleted int    `json:"deleted"`
}

func (s *Server) handleCleanupNodes(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	rec, ok := s.requireTenant(w, r)
	if !ok {
		return
	}
	var req CleanupNodesRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.IP) == "" && strings.TrimSpace(req.Hostname) == "" {
		writeError(w, http.StatusBadRequest, "ip or hostname is required")
		return
	}
	deleted, err := s.hs.DeleteMatchingNodes(r.Context(), rec.Tenant, strings.TrimSpace(req.IP), strings.TrimSpace(req.Hostname))
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("delete tenant nodes: %v", err))
		return
	}
	writeJSON(w, http.StatusOK, CleanupNodesResponse{
		Tenant:  rec.Tenant,
		Deleted: deleted,
	})
}

func (s *Server) ensureTenantPolicyLocked(ctx context.Context, tenant string) (bool, error) {
	s.policyMu.Lock()
	defer s.policyMu.Unlock()
	return s.hs.EnsureTenantPolicy(ctx, tenant)
}

func (s *Server) removeTenantPolicyLocked(ctx context.Context, tenant string) (bool, error) {
	s.policyMu.Lock()
	defer s.policyMu.Unlock()
	return s.hs.RemoveTenantPolicy(ctx, tenant)
}

func bearerToken(r *http.Request) string {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(auth, "Bearer ") {
		return ""
	}
	return strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
}

func decodeJSON(r *http.Request, dst any) error {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
	if err != nil {
		return fmt.Errorf("read request: %w", err)
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("invalid JSON body: %w", err)
	}
	return nil
}

func decodeOptionalJSON(r *http.Request, dst any) error {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
	if err != nil {
		return fmt.Errorf("read request: %w", err)
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("invalid JSON body: %w", err)
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
