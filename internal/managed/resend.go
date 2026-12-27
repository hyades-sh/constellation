package managed

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"net/http"
	"strings"
	"time"
)

const defaultResendEndpoint = "https://api.resend.com/emails"

// Mailer sends transactional onboarding emails (implemented by ResendMailer).
type Mailer interface {
	SendVerificationCode(ctx context.Context, toEmail, tenant, code string, ttl time.Duration) error
	SendWelcome(ctx context.Context, toEmail, tenant, controlURL, headscaleURL string) error
	SendOwnerNotice(ctx context.Context, ownerEmail, customerEmail, tenant string) error
}

// ResendMailer sends emails via the Resend HTTP API using stdlib net/http.
type ResendMailer struct {
	apiKey   string
	from     string
	endpoint string
	http     *http.Client
}

// NewResendMailer creates a Resend API mailer. endpoint defaults to Resend's public API.
func NewResendMailer(apiKey, from, endpoint string, httpClient *http.Client) *ResendMailer {
	if strings.TrimSpace(endpoint) == "" {
		endpoint = defaultResendEndpoint
	}
	if strings.TrimSpace(from) == "" {
		from = "Constellation <onboarding@resend.dev>"
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}
	return &ResendMailer{
		apiKey:   strings.TrimSpace(apiKey),
		from:     strings.TrimSpace(from),
		endpoint: strings.TrimSpace(endpoint),
		http:     httpClient,
	}
}

// SendVerificationCode emails a single-use 6-digit OTP code to confirm email ownership
// before creating a tenant and issuing a CONSTELLATION_TOKEN.
func (m *ResendMailer) SendVerificationCode(ctx context.Context, toEmail, tenant, code string, ttl time.Duration) error {
	mins := int(ttl.Minutes())
	if mins < 1 {
		mins = 10
	}
	subject := fmt.Sprintf("Your Constellation verification code: %s", code)
	body := fmt.Sprintf(`<div style="font-family:system-ui,-apple-system,sans-serif;max-width:520px;margin:0 auto;color:#111827">
  <h2 style="margin-bottom:8px">Verify your email for Constellation</h2>
  <p>Use this 6-digit code to finish provisioning your isolated tenant <strong>%s</strong>:</p>
  <div style="background:#0f172a;color:#38bdf8;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:32px;font-weight:700;letter-spacing:8px;text-align:center;padding:18px;border-radius:10px;margin:20px 0">%s</div>
  <p style="font-size:13px;color:#4b5563">This code expires in %d minutes and can only be used once. If you did not request this, you can safely ignore this email.</p>
</div>`, html.EscapeString(tenant), html.EscapeString(code), mins)
	return m.send(ctx, toEmail, subject, body)
}

// SendWelcome emails setup instructions to a newly onboarded tenant.
// For security, the plaintext CONSTELLATION_TOKEN is never sent over email;
// it is shown once in the browser at signup.
func (m *ResendMailer) SendWelcome(ctx context.Context, toEmail, tenant, controlURL, headscaleURL string) error {
	eTenant := html.EscapeString(tenant)
	eControl := html.EscapeString(controlURL)
	eHS := html.EscapeString(headscaleURL)
	subject := fmt.Sprintf("Constellation tenant %q is ready", tenant)
	body := fmt.Sprintf(`<div style="font-family:system-ui,-apple-system,sans-serif;max-width:600px;margin:0 auto;color:#111827">
  <h2 style="margin-bottom:8px">Welcome to Constellation</h2>
  <p>Your isolated multi-cluster tenant <strong>%s</strong> has been provisioned on <code>%s</code> (ACL locked to <code>tcp:7443</code> and <code>tcp:7444</code> within your tenant).</p>
  <p>For security, your one-time <code>CONSTELLATION_TOKEN</code> was displayed in your terminal and is not included in this email.</p>
  <h3 style="margin-top:20px;margin-bottom:8px">Quickstart</h3>
  <pre style="background:#0f172a;color:#e2e8f0;padding:14px;border-radius:8px;overflow:auto;font-size:13px">export CONSTELLATION_TOKEN="cst_..."

constellation --context cluster-1 init --managed %s
constellation --context cluster-1 token --name cluster-1 --out cluster-1.token
constellation --context cluster-1 token --name cluster-2 --out cluster-2.token

constellation --context cluster-1 join --token-file cluster-1.token --namespace my-app
constellation --context cluster-2 join --token-file cluster-2.token --install-apps
rm cluster-1.token cluster-2.token

constellation --context cluster-1 ui</pre>
  <p style="font-size:13px;color:#4b5563">Need help or a token reset? Reply to this email with your tenant name (<code>%s</code>).</p>
</div>`, eTenant, eHS, eControl, eTenant)
	return m.send(ctx, toEmail, subject, body)
}

// SendOwnerNotice alerts the operator whenever a new beta tenant signs up via the portal.
func (m *ResendMailer) SendOwnerNotice(ctx context.Context, ownerEmail, customerEmail, tenant string) error {
	subject := fmt.Sprintf("[Constellation] New beta signup: %s (%s)", tenant, customerEmail)
	body := fmt.Sprintf(`<p>New self-serve beta tenant created:</p>
<ul>
  <li><strong>Tenant:</strong> <code>%s</code></li>
  <li><strong>Email:</strong> %s</li>
  <li><strong>Time (UTC):</strong> %s</li>
</ul>`, html.EscapeString(tenant), html.EscapeString(customerEmail), time.Now().UTC().Format(time.RFC3339))
	return m.send(ctx, ownerEmail, subject, body)
}

func (m *ResendMailer) send(ctx context.Context, to, subject, htmlBody string) error {
	payload := map[string]any{
		"from":    m.from,
		"to":      []string{to},
		"subject": subject,
		"html":    htmlBody,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, m.endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+m.apiKey)
	req.Header.Set("Content-Type", "application/json")
	resp, err := m.http.Do(req)
	if err != nil {
		return fmt.Errorf("resend send: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("resend status %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return nil
}
