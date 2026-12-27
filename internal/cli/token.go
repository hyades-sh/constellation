package cli

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/kemalcanbora/constellation/internal/headscale"
)

// joinToken holds all that a cluster needs to join. Whoever has it can join under this name.
type joinToken struct {
	Cluster string `json:"cluster"`
	Hub     string `json:"hub"` // host:port in the network
	connection
}

func (t joinToken) String() string {
	raw, _ := json.Marshal(t)
	return base64.StdEncoding.EncodeToString(raw)
}

func readToken(file string) (joinToken, error) {
	var t joinToken
	text, err := os.ReadFile(file)
	if err != nil {
		return t, err
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(text)))
	if err == nil {
		err = json.Unmarshal(raw, &t)
	}
	if err != nil || t.Hub == "" || len(t.CA) == 0 || len(t.Own.Cert) == 0 || len(t.Own.Key) == 0 {
		return t, fmt.Errorf("%s is not a token of constellation token", file)
	}
	return t, validateClusterName(t.Cluster)
}

func newTokenCommand(opts *options) *cobra.Command {
	s := &setup{options: opts}
	var name, out, tenant string
	cmd := &cobra.Command{
		Use:   "token",
		Short: "Write the file with which a cluster can join (run it for the hub's cluster)",
		Long: "Write the file with which a cluster can join. Run it for the hub's cluster. The file is secret: whoever has it " +
			"can join under this name. Set " + apiKeyVariable + " to mint a short-lived single-use pre-auth key automatically, " +
			"or set " + keyVariable + " with a manual pre-auth key.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := validateClusterName(name); err != nil {
				return err
			}
			if tenant != "" {
				if err := headscale.ValidateTenant(tenant); err != nil {
					return err
				}
			}
			in, err := s.connect()
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 30*time.Second)
			defer cancel()
			ca, err := in.Secret(ctx, s.namespace, caSecret)
			if err != nil {
				return err
			}
			network, err := in.Secret(ctx, s.namespace, hubName+"-network")
			if err != nil {
				return err
			}
			ip := networkIP(network)
			if len(ca["ca.key"]) == 0 || ip == "" {
				return fmt.Errorf("no hub in the namespace %s of this cluster: run constellation init first", s.namespace)
			}
			if tenant == "" {
				tenant = string(ca["headscale-user"])
			}
			headscaleURL := string(ca["headscale"])
			managedURL := strings.TrimSpace(string(ca["managed"]))
			var key, resolvedTenant string
			if managedURL != "" {
				mc, err := managedClient(managedURL)
				if err != nil {
					return err
				}
				minted, err := mc.MintKey(ctx, false)
				if err != nil {
					return err
				}
				headscaleURL = minted.HeadscaleURL
				resolvedTenant = minted.Tenant
				key = minted.PreAuthKey
			} else {
				key, resolvedTenant, _, _, err = resolveHeadscaleKey(ctx, headscaleURL, tenant, false)
				if err != nil {
					return err
				}
			}
			own, err := credential{ca["ca.crt"], ca["ca.key"]}.issue(agentRole, name)
			if err != nil {
				return err
			}
			t := joinToken{name, net.JoinHostPort(ip, hubPort), connection{Headscale: headscaleURL, Tenant: resolvedTenant, Managed: managedURL, Key: key, CA: ca["ca.crt"], Own: own}}
			f, err := os.OpenFile(out, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
			if err != nil {
				return err
			}
			if _, err := fmt.Fprintln(f, t); err != nil {
				f.Close()
				return err
			}
			if err := f.Close(); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "%s lets the cluster %s join, keep it secret and delete it afterwards\nnext, in that cluster: constellation join --token-file %s\n", out, name, out)
			return nil
		},
	}
	s.flags(cmd, false)
	cmd.Flags().StringVar(&name, "name", "", "name of the cluster that will join (required)")
	cmd.Flags().StringVar(&out, "out", "", "file to write (required)")
	cmd.Flags().StringVar(&tenant, "tenant", "", "Headscale user/tenant override (default: tenant saved during init)")
	_ = cmd.MarkFlagRequired("name")
	_ = cmd.MarkFlagRequired("out")
	return cmd
}
