// Package headscale is a small stdlib-only client for the Headscale v1 REST API.
// It manages per-tenant users, short-lived single-use pre-auth keys, multi-tenant
// ACL/grant isolation policies, and node cleanup on cluster leave.
package headscale

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

// DefaultKeyTTL is how long an automatically minted single-use pre-auth key stays valid.
const DefaultKeyTTL = 30 * time.Minute

// ErrPolicyFileMode is returned when Headscale rejects API policy updates because
// policy.mode is set to "file" instead of "database".
var ErrPolicyFileMode = errors.New("headscale policy mode is not database")

// Client talks to a Headscale v1 REST API using a bearer API key.
type Client struct {
	baseURL string
	apiKey  string
	http    *http.Client
}

// User is a Headscale user (mapped 1:1 to a Constellation tenant).
type User struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// PreAuthKey is a Headscale pre-authentication key returned by the API.
// User is stored as raw JSON because Headscale v0.28+ returns a User object
// while older versions returned a user string.
type PreAuthKey struct {
	ID         string          `json:"id"`
	User       json.RawMessage `json:"user"`
	Key        string          `json:"key"`
	Reusable   bool            `json:"reusable"`
	Ephemeral  bool            `json:"ephemeral"`
	Used       bool            `json:"used"`
	Expiration time.Time       `json:"expiration"`
}

// PreAuthKeyOptions configures a new pre-auth key.
type PreAuthKeyOptions struct {
	Reusable  bool
	Ephemeral bool
	TTL       time.Duration
	ACLTags   []string
}

// Node is a Headscale registered machine.
type Node struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	GivenName   string   `json:"givenName"`
	IPAddresses []string `json:"ipAddresses"`
	User        User     `json:"user"`
}

// APIError captures a non-2xx response from Headscale.
type APIError struct {
	Status int
	Method string
	Path   string
	Body   string
}

func (e *APIError) Error() string {
	msg := strings.TrimSpace(e.Body)
	if msg == "" {
		msg = http.StatusText(e.Status)
	}
	return fmt.Sprintf("headscale %s %s: status %d: %s", e.Method, e.Path, e.Status, msg)
}

// New creates a Headscale API client for baseURL (e.g. "https://mesh.hyades.sh").
func New(baseURL, apiKey string, httpClient *http.Client) (*Client, error) {
	u, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return nil, fmt.Errorf("invalid headscale URL %q", baseURL)
	}
	apiKey = strings.TrimSpace(apiKey)
	if apiKey == "" {
		return nil, errors.New("headscale API key is empty")
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	return &Client{
		baseURL: strings.TrimRight(u.String(), "/"),
		apiKey:  apiKey,
		http:    httpClient,
	}, nil
}

// ValidateTenant verifies that name is a safe, lowercase Headscale user/tenant name.
func ValidateTenant(name string) error {
	if name == "" || len(name) > 63 {
		return fmt.Errorf("tenant name %q must be 1-63 lowercase letters, digits or hyphens", name)
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		ok := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || (c == '-' && i > 0 && i < len(name)-1)
		if !ok {
			return fmt.Errorf("tenant name %q must be lowercase letters, digits or hyphens", name)
		}
	}
	return nil
}

// ListUsers returns all users on the Headscale server.
func (c *Client) ListUsers(ctx context.Context) ([]User, error) {
	var resp struct {
		Users []User `json:"users"`
	}
	if err := c.do(ctx, http.MethodGet, "/api/v1/user", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Users, nil
}

// EnsureUser returns the Headscale user with the given name, creating it if needed.
func (c *Client) EnsureUser(ctx context.Context, name string) (User, error) {
	if err := ValidateTenant(name); err != nil {
		return User{}, err
	}
	users, err := c.ListUsers(ctx)
	if err != nil {
		return User{}, err
	}
	for _, u := range users {
		if u.Name == name {
			return u, nil
		}
	}
	var resp struct {
		User User `json:"user"`
	}
	if err := c.do(ctx, http.MethodPost, "/api/v1/user", map[string]string{"name": name}, &resp); err != nil {
		return User{}, err
	}
	if resp.User.ID == "" {
		return User{}, fmt.Errorf("headscale created user %q without returning an id", name)
	}
	return resp.User, nil
}

// CreatePreAuthKey mints a pre-auth key for numeric userID (string, e.g. "1").
// Headscale v0.26-v0.29 requires the numeric user ID string in POST /api/v1/preauthkey.
func (c *Client) CreatePreAuthKey(ctx context.Context, userID string, opts PreAuthKeyOptions) (PreAuthKey, error) {
	if strings.TrimSpace(userID) == "" {
		return PreAuthKey{}, errors.New("headscale user ID is empty")
	}
	ttl := opts.TTL
	if ttl <= 0 {
		ttl = DefaultKeyTTL
	}
	body := map[string]any{
		"user":       userID,
		"reusable":   opts.Reusable,
		"ephemeral":  opts.Ephemeral,
		"expiration": time.Now().UTC().Add(ttl).Format(time.RFC3339),
	}
	if len(opts.ACLTags) > 0 {
		body["aclTags"] = opts.ACLTags
	}
	var resp struct {
		PreAuthKey PreAuthKey `json:"preAuthKey"`
	}
	if err := c.do(ctx, http.MethodPost, "/api/v1/preauthkey", body, &resp); err != nil {
		return PreAuthKey{}, err
	}
	if resp.PreAuthKey.Key == "" {
		return PreAuthKey{}, errors.New("headscale returned an empty pre-auth key")
	}
	return resp.PreAuthKey, nil
}

// ListNodes returns nodes on Headscale, optionally filtered to a single user name.
func (c *Client) ListNodes(ctx context.Context, userName string) ([]Node, error) {
	path := "/api/v1/node"
	if userName != "" {
		path += "?user=" + url.QueryEscape(userName)
	}
	var resp struct {
		Nodes []Node `json:"nodes"`
	}
	if err := c.do(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	if userName == "" {
		return resp.Nodes, nil
	}
	filtered := resp.Nodes[:0]
	for _, n := range resp.Nodes {
		if n.User.Name == "" || n.User.Name == userName {
			filtered = append(filtered, n)
		}
	}
	return filtered, nil
}

// DeleteNode deletes a registered node by its numeric ID.
func (c *Client) DeleteNode(ctx context.Context, nodeID string) error {
	if strings.TrimSpace(nodeID) == "" {
		return errors.New("headscale node ID is empty")
	}
	return c.do(ctx, http.MethodDelete, "/api/v1/node/"+url.PathEscape(nodeID), nil, nil)
}

// DeleteMatchingNodes deletes nodes belonging to userName (if set) that match ip
// (preferred) or hostname (fallback when ip is empty). Returns how many were deleted.
func (c *Client) DeleteMatchingNodes(ctx context.Context, userName, ip, hostname string) (int, error) {
	if ip == "" && hostname == "" {
		return 0, nil
	}
	nodes, err := c.ListNodes(ctx, userName)
	if err != nil {
		return 0, err
	}
	deleted := 0
	for _, n := range nodes {
		match := false
		if ip != "" {
			match = slices.Contains(n.IPAddresses, ip)
		} else if hostname != "" {
			match = n.Name == hostname || n.GivenName == hostname
		}
		if !match {
			continue
		}
		if err := c.DeleteNode(ctx, n.ID); err != nil {
			return deleted, err
		}
		deleted++
	}
	return deleted, nil
}

// GetPolicy fetches the active Headscale policy document. Returns "" if no policy
// has been stored yet.
func (c *Client) GetPolicy(ctx context.Context) (string, error) {
	var resp struct {
		Policy string `json:"policy"`
	}
	err := c.do(ctx, http.MethodGet, "/api/v1/policy", nil, &resp)
	if err != nil {
		var apiErr *APIError
		if errors.As(err, &apiErr) {
			if apiErr.Status == http.StatusNotFound || strings.Contains(strings.ToLower(apiErr.Body), "acl policy not found") {
				return "", nil
			}
			if isFilePolicyError(apiErr) {
				return "", fmt.Errorf("%w: %v", ErrPolicyFileMode, apiErr)
			}
		}
		return "", err
	}
	return resp.Policy, nil
}

// SetPolicy replaces the Headscale database policy document.
func (c *Client) SetPolicy(ctx context.Context, policyJSON string) error {
	err := c.do(ctx, http.MethodPut, "/api/v1/policy", map[string]string{"policy": policyJSON}, nil)
	if err != nil {
		var apiErr *APIError
		if errors.As(err, &apiErr) && isFilePolicyError(apiErr) {
			return fmt.Errorf("%w: %v", ErrPolicyFileMode, apiErr)
		}
		return err
	}
	return nil
}

// EnsureTenantPolicy fetches the active Headscale policy, adds an idempotent
// isolation grant for tenant (allowing only Constellation ports 7443 and 7444
// between nodes of the same tenant), and saves it back if changed.
func (c *Client) EnsureTenantPolicy(ctx context.Context, tenant string) (changed bool, err error) {
	if err := ValidateTenant(tenant); err != nil {
		return false, err
	}
	current, err := c.GetPolicy(ctx)
	if err != nil {
		return false, err
	}
	updated, changed, err := MergeTenantGrant(current, tenant)
	if err != nil {
		return false, err
	}
	if !changed {
		return false, nil
	}
	if err := c.SetPolicy(ctx, updated); err != nil {
		return false, err
	}
	return true, nil
}

// RemoveTenantPolicy removes tenant's Constellation grant from the active policy,
// preserving all other rules and keeping the policy fail-closed ("grants": []).
func (c *Client) RemoveTenantPolicy(ctx context.Context, tenant string) (changed bool, err error) {
	if err := ValidateTenant(tenant); err != nil {
		return false, err
	}
	current, err := c.GetPolicy(ctx)
	if err != nil || strings.TrimSpace(current) == "" {
		return false, err
	}
	updated, changed, err := RemoveTenantGrant(current, tenant)
	if err != nil || !changed {
		return false, err
	}
	if err := c.SetPolicy(ctx, updated); err != nil {
		return false, err
	}
	return true, nil
}

func isFilePolicyError(err *APIError) bool {
	low := strings.ToLower(err.Body)
	return strings.Contains(low, "database") ||
		strings.Contains(low, "policy update is disabled") ||
		strings.Contains(low, "not supported in file mode")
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
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("headscale %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return fmt.Errorf("headscale %s %s: read response: %w", method, path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &APIError{Status: resp.StatusCode, Method: method, Path: path, Body: string(raw)}
	}
	if out != nil && len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("headscale %s %s: decode response: %w", method, path, err)
		}
	}
	return nil
}
