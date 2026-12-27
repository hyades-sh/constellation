package cli

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/kemalcanbora/constellation/deploy"
	"github.com/kemalcanbora/constellation/internal/headscale"
	"github.com/kemalcanbora/constellation/internal/kube"
	"github.com/kemalcanbora/constellation/internal/managed"
)

const (
	hubName, agentName = "constellation-hub", "constellation-agent"
	caSecret           = "constellation-ca"
	hubPort            = "7444"
	networkProxy       = "127.0.0.1:1055"
	keyVariable        = "HEADSCALE_KEY"
	apiKeyVariable     = "HEADSCALE_API_KEY"
	defaultTenant      = "constellation"
	networkImage       = "tailscale/tailscale:stable"
	// setupTime is how long images may take to arrive and programs to start.
	setupTime = 5 * time.Minute
)

// DefaultImage is the official multi-arch Constellation container image used when
// --image is not specified. Release builds stamp the exact tag via -ldflags -X.
var DefaultImage = "ghcr.io/kemalcanbora/constellation:latest"

// setup holds the flags of the commands that change a cluster.
type setup struct {
	*options
	namespace, image, registry string
}

func (s *setup) flags(cmd *cobra.Command, images bool) {
	cmd.Flags().StringVar(&s.namespace, "namespace", "constellation-system", "namespace to use")
	if images {
		cmd.Flags().StringVar(&s.image, "image", DefaultImage, "image of Constellation, built from deploy/Dockerfile")
		cmd.Flags().StringVar(&s.registry, "registry", "", "take all images from this registry (default: as their names say)")
	}
}

func (s *setup) connect() (*kube.Installer, error) {
	c, err := kube.Connect(s.kubeconfig, s.kubeContext)
	if err != nil {
		return nil, err
	}
	return c.Installer(s.namespace)
}

// headscaleKey reads a manual pre-auth key from the environment: arguments are visible to every user of the machine.
func headscaleKey() (string, error) {
	key := strings.TrimSpace(os.Getenv(keyVariable))
	if key == "" {
		return "", fmt.Errorf("set %s (recommended, automatic per-tenant keys and ACLs) or %s (manual pre-auth key)", apiKeyVariable, keyVariable)
	}
	return key, nil
}

func headscaleAPIKey() string {
	return strings.TrimSpace(os.Getenv(apiKeyVariable))
}

func managedToken() string {
	return strings.TrimSpace(os.Getenv(managedTokenVariable))
}

func managedClient(baseURL string) (*managed.Client, error) {
	tok := managedToken()
	if tok == "" {
		return nil, fmt.Errorf("set %s in the environment (customer token from your Constellation Managed control plane)", managedTokenVariable)
	}
	return managed.NewClient(baseURL, tok, nil)
}

func headscaleClient(baseURL string) (*headscale.Client, error) {
	apiKey := headscaleAPIKey()
	if apiKey == "" {
		return nil, nil
	}
	return headscale.New(baseURL, apiKey, nil)
}

// resolveHeadscaleKey obtains a pre-auth key either automatically through the Headscale
// REST API (when HEADSCALE_API_KEY is set) or from the manual HEADSCALE_KEY variable.
func resolveHeadscaleKey(ctx context.Context, baseURL, tenant string, ensureACL bool) (key, resolvedTenant string, aclChanged, usedAPI bool, err error) {
	client, err := headscaleClient(baseURL)
	if err != nil {
		return "", "", false, false, err
	}
	if client == nil {
		k, err := headscaleKey()
		return k, tenant, false, false, err
	}
	if tenant == "" {
		tenant = defaultTenant
	}
	user, err := client.EnsureUser(ctx, tenant)
	if err != nil {
		return "", "", false, true, err
	}
	if ensureACL {
		aclChanged, err = client.EnsureTenantPolicy(ctx, tenant)
		if err != nil {
			if errors.Is(err, headscale.ErrPolicyFileMode) {
				return "", "", false, true, fmt.Errorf("headscale policy mode is not database: add 'policy: { mode: database }' to Headscale config.yaml, or re-run with --no-acl (%w)", err)
			}
			return "", "", false, true, err
		}
	}
	preAuth, err := client.CreatePreAuthKey(ctx, user.ID, headscale.PreAuthKeyOptions{
		Reusable:  false,
		Ephemeral: false,
		TTL:       headscale.DefaultKeyTTL,
	})
	if err != nil {
		return "", "", false, true, err
	}
	return preAuth.Key, tenant, aclChanged, true, nil
}

// networkIP reads the address that the connection next to a program got, "" if there is none yet.
func networkIP(secret map[string][]byte) string {
	var ips []string
	if json.Unmarshal(secret["device_ips"], &ips) != nil {
		return ""
	}
	for _, v := range ips {
		if ip, err := netip.ParseAddr(v); err == nil && ip.Is4() {
			return v
		}
	}
	return ""
}

// manifest reads files of deploy/ and replaces the pairs of texts in them.
func manifest(files []string, replace ...string) ([]*unstructured.Unstructured, error) {
	var out []*unstructured.Unstructured
	for _, f := range files {
		raw, err := deploy.Files.ReadFile(f)
		if err != nil {
			return nil, err
		}
		objects, err := kube.Objects([]byte(strings.NewReplacer(replace...).Replace(string(raw))))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", f, err)
		}
		out = append(out, objects...)
	}
	return out, nil
}

func object(kind, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": kind, "metadata": map[string]any{"name": name}}}
}

func secret(name string, data map[string][]byte) *unstructured.Unstructured {
	o, encoded := object("Secret", name), map[string]any{}
	for k, v := range data {
		encoded[k] = base64.StdEncoding.EncodeToString(v)
	}
	o.Object["data"] = encoded
	return o
}

// connection is what a program needs to talk to the other clusters.
type connection struct {
	Headscale string     `json:"headscale"`         // URL
	Tenant    string     `json:"tenant,omitempty"`  // Headscale user/tenant, if managed via API
	Managed   string     `json:"managed,omitempty"` // Managed control-plane URL, if used
	Key       string     `json:"key"`               // pre-auth key
	CA        []byte     `json:"ca"`                // certificate
	Own       credential `json:"own"`
	host      string     // name in the network
}

func (c connection) secrets(app string) []*unstructured.Unstructured {
	tlsData := map[string][]byte{"ca.crt": c.CA, "tls.crt": c.Own.Cert, "tls.key": c.Own.Key}
	if c.Headscale != "" {
		tlsData["headscale"] = []byte(c.Headscale)
	}
	if c.Tenant != "" {
		tlsData["headscale-user"] = []byte(c.Tenant)
	}
	if c.Managed != "" {
		tlsData["managed"] = []byte(c.Managed)
	}
	return []*unstructured.Unstructured{
		secret(app+"-tls", tlsData),
		secret(app+"-network", map[string][]byte{"authkey": []byte(c.Key)}),
	}
}

// add puts the connection into the pod of the Deployment app: certificates, and a container that joins the network
// without any rights on the node. Its state is in the Secret app-network, so a new pod keeps its address.
func (c connection) add(d *unstructured.Unstructured, app string, env map[string]string) error {
	pod := d.Object["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	main := pod["containers"].([]any)[0].(map[string]any)
	list := func(m map[string]any, key string, more ...any) {
		old, _ := m[key].([]any)
		m[key] = append(old, more...)
	}
	delete(pod, "automountServiceAccountToken") // the network keeps its state in a Secret
	pod["serviceAccountName"] = app
	list(pod, "volumes",
		map[string]any{"name": "tls", "secret": map[string]any{"secretName": app + "-tls"}},
		map[string]any{"name": "network", "emptyDir": map[string]any{}})
	list(main, "volumeMounts", map[string]any{"name": "tls", "mountPath": "/tls", "readOnly": true})
	list(main, "env", variable("TLS_DIR", "/tls"), variable("NETWORK_PROXY", networkProxy))
	for _, k := range sortedKeys(env) {
		list(main, "env", variable(k, env[k]))
	}
	field := func(name, path string) any {
		return map[string]any{"name": name, "valueFrom": map[string]any{"fieldRef": map[string]any{"fieldPath": path}}}
	}
	list(pod, "containers", map[string]any{
		"name": "network", "image": networkImage,
		"env": []any{
			variable("TS_USERSPACE", "true"), variable("TS_AUTH_ONCE", "true"), variable("TS_ACCEPT_DNS", "false"),
			variable("TS_KUBE_SECRET", app+"-network"), variable("TS_HOSTNAME", c.host),
			variable("TS_EXTRA_ARGS", "--login-server="+c.Headscale), variable("TS_OUTBOUND_HTTP_PROXY_LISTEN", networkProxy),
			variable("TS_TAILSCALED_EXTRA_ARGS", "--no-logs-no-support"), variable("HOME", "/tmp"),
			field("POD_NAME", "metadata.name"), field("POD_UID", "metadata.uid"),
		},
		"volumeMounts": []any{map[string]any{"name": "network", "mountPath": "/tmp"}},
		"securityContext": map[string]any{"runAsUser": int64(65532), "runAsGroup": int64(65532), "allowPrivilegeEscalation": false,
			"readOnlyRootFilesystem": true, "capabilities": map[string]any{"drop": []any{"ALL"}}},
		"resources": map[string]any{"requests": map[string]any{"cpu": "50m", "memory": "64Mi"}},
	})
	// New certificates only count after a restart.
	return unstructured.SetNestedField(d.Object, fingerprint(c), "spec", "template", "metadata", "annotations", "constellation.io/connection")
}

// images fills in the image of Constellation and moves all images to the registry, if there is one.
func (s *setup) images(objects []*unstructured.Unstructured) error {
	for _, o := range objects {
		list, found, err := unstructured.NestedSlice(o.Object, "spec", "template", "spec", "containers")
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		for _, v := range list {
			c := v.(map[string]any)
			if c["image"] == "constellation-agent:dev" {
				c["image"] = s.image
			}
			if s.registry != "" {
				c["image"] = kube.InRegistry(c["image"].(string), s.registry)
			}
		}
		if err := unstructured.SetNestedSlice(o.Object, list, "spec", "template", "spec", "containers"); err != nil {
			return err
		}
	}
	return nil
}

func find(objects []*unstructured.Unstructured, kind, name string) *unstructured.Unstructured {
	for _, o := range objects {
		if o.GetKind() == kind && o.GetName() == name {
			return o
		}
	}
	panic("deploy/ has no " + kind + " " + name)
}

// waitIP waits until the program is in the network between the clusters.
func waitIP(ctx context.Context, in *kube.Installer, app string) (string, error) {
	for {
		data, err := in.Secret(ctx, in.Namespace, app+"-network")
		if ip := networkIP(data); ip != "" {
			return ip, nil
		}
		select {
		case <-ctx.Done():
			return "", errors.Join(fmt.Errorf("%s did not get an address from Headscale", app), err)
		case <-time.After(time.Second):
		}
	}
}

func variable(name, value string) any { return map[string]any{"name": name, "value": value} }

func sortedKeys(m map[string]string) []string { return slices.Sorted(maps.Keys(m)) }

// fingerprint changes with everything that the program reads only when it starts.
func fingerprint(c connection) string {
	sum := sha256.Sum256(slices.Concat(c.CA, c.Own.Cert, []byte(c.Headscale)))
	return hex.EncodeToString(sum[:8])
}
