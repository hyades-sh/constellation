package managed

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Client calls a Constellation Managed control plane server (for both customer
// tenant operations and operator admin commands).
type Client struct {
	baseURL string
	token   string
	http    *http.Client
}

// NewClient constructs a Managed API client. baseURL may include a path prefix
// (e.g. "https://mesh.hyades.sh" or "https://example.com/constellation").
func NewClient(baseURL, token string, httpClient *http.Client) (*Client, error) {
	u, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return nil, fmt.Errorf("invalid managed control-plane URL %q", baseURL)
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return nil, errors.New("managed control-plane token is empty")
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	return &Client{
		baseURL: strings.TrimRight(u.String(), "/"),
		token:   token,
		http:    httpClient,
	}, nil
}

// NewPublicClient constructs a Managed API client without a Bearer token, used
// during invite-only CLI signup (/v1/portal/start and /v1/portal/verify).
func NewPublicClient(baseURL string, httpClient *http.Client) (*Client, error) {
	u, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return nil, fmt.Errorf("invalid managed control-plane URL %q", baseURL)
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	return &Client{
		baseURL: strings.TrimRight(u.String(), "/"),
		http:    httpClient,
	}, nil
}

// StartSignup validates the invite code and emails a 6-digit OTP verification code.
func (c *Client) StartSignup(ctx context.Context, req PortalStartRequest) (PortalStartResponse, error) {
	var resp PortalStartResponse
	err := c.do(ctx, http.MethodPost, "/v1/portal/start", req, &resp)
	return resp, err
}

// VerifySignup submits the 6-digit email OTP code and returns the one-time customer token.
func (c *Client) VerifySignup(ctx context.Context, challengeID, code string) (PortalSignupResponse, error) {
	var resp PortalSignupResponse
	err := c.do(ctx, http.MethodPost, "/v1/portal/verify", PortalVerifyRequest{ChallengeID: challengeID, Code: code}, &resp)
	return resp, err
}

// MintKey requests a fresh single-use Headscale pre-auth key for the token's tenant.
func (c *Client) MintKey(ctx context.Context, ensureACL bool) (MintKeyResponse, error) {
	var resp MintKeyResponse
	err := c.do(ctx, http.MethodPost, "/v1/keys", MintKeyRequest{EnsureACL: ensureACL}, &resp)
	return resp, err
}

// CleanupNodes deletes nodes matching ip or hostname inside the token's tenant.
func (c *Client) CleanupNodes(ctx context.Context, ip, hostname string) (CleanupNodesResponse, error) {
	var resp CleanupNodesResponse
	err := c.do(ctx, http.MethodPost, "/v1/nodes/cleanup", CleanupNodesRequest{IP: ip, Hostname: hostname}, &resp)
	return resp, err
}

// CreateTenant creates or reuses a tenant on Headscale, ensures its isolated ACL,
// and mints a new scoped customer token (requires admin token).
func (c *Client) CreateTenant(ctx context.Context, tenant string) (CreateTenantResponse, error) {
	var resp CreateTenantResponse
	err := c.do(ctx, http.MethodPost, "/v1/admin/tenants", CreateTenantRequest{Tenant: tenant}, &resp)
	return resp, err
}

// ListTenants lists active managed tenant tokens (requires admin token).
func (c *Client) ListTenants(ctx context.Context) ([]TenantSummary, error) {
	var resp struct {
		Tenants []TenantSummary `json:"tenants"`
	}
	if err := c.do(ctx, http.MethodGet, "/v1/admin/tenants", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Tenants, nil
}

// DeleteTenant deletes a tenant's Headscale nodes, removes its ACL grant, and
// revokes all of its tokens (requires admin token).
func (c *Client) DeleteTenant(ctx context.Context, tenant string) (DeleteTenantResponse, error) {
	var resp DeleteTenantResponse
	err := c.do(ctx, http.MethodDelete, "/v1/admin/tenants/"+url.PathEscape(tenant), nil, &resp)
	return resp, err
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return err
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("managed %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("managed %s %s: read response: %w", method, path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var errBody struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(raw, &errBody) == nil && errBody.Error != "" {
			return fmt.Errorf("managed %s %s: status %d: %s", method, path, resp.StatusCode, errBody.Error)
		}
		return fmt.Errorf("managed %s %s: status %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil && len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("managed %s %s: decode response: %w", method, path, err)
		}
	}
	return nil
}
