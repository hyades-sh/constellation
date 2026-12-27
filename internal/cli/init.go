package cli

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/kemalcanbora/constellation/internal/headscale"
)

func newInitCommand(opts *options) *cobra.Command {
	s := &setup{options: opts}
	var headscaleURL, managedURL, tenant, forecaster string
	var noACL, dryRun bool
	cmd := &cobra.Command{
		Use:   "init",
		Short: "Install the hub in this cluster",
		Long: "Install the hub in this cluster. Connect through either a Managed control plane (--managed + " + managedTokenVariable + ") " +
			"or a self-hosted Headscale server (--headscale + " + apiKeyVariable + " for automatic tenant ACLs and keys, or " + keyVariable + " for a manual pre-auth key).",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if (headscaleURL == "") == (managedURL == "") {
				return fmt.Errorf("specify exactly one of --managed (managed control plane) or --headscale (self-hosted Headscale)")
			}
			if managedURL != "" {
				if err := validateHTTPSURL("managed", managedURL); err != nil {
					return err
				}
				if tenant != "" {
					return fmt.Errorf("--tenant cannot be used with --managed (tenant is fixed by %s)", managedTokenVariable)
				}
			} else {
				if err := validateHTTPSURL("headscale", headscaleURL); err != nil {
					return err
				}
				if tenant != "" {
					if err := headscale.ValidateTenant(tenant); err != nil {
						return err
					}
				}
			}
			if dryRun {
				steps := []string{
					fmt.Sprintf("use the namespace %s in the cluster of %s", s.namespace, opts.target()),
					"create a certificate authority, unless there is one",
				}
				if managedURL != "" {
					steps = append(steps, "request a single-use pre-auth key and isolated tenant ACL from "+managedURL)
					steps = append(steps, "install the hub and connect it to the managed Headscale network")
				} else {
					if headscaleAPIKey() != "" {
						t := tenant
						if t == "" {
							t = defaultTenant
						}
						if noACL {
							steps = append(steps, fmt.Sprintf("ensure Headscale user %q and mint a single-use pre-auth key (ACL skipped)", t))
						} else {
							steps = append(steps, fmt.Sprintf("ensure Headscale user %q, apply isolated tenant ACL (tcp:7443, tcp:7444), and mint a single-use pre-auth key", t))
						}
					}
					steps = append(steps, "install the hub and connect it to "+headscaleURL)
				}
				printPlan(cmd.OutOrStdout(), "init", steps...)
				return showCluster(cmd, opts)
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), setupTime)
			defer cancel()

			var key, resolvedTenant string
			var aclChanged, usedAPI bool
			var err error
			if managedURL != "" {
				mc, err := managedClient(managedURL)
				if err != nil {
					return err
				}
				minted, err := mc.MintKey(ctx, !noACL)
				if err != nil {
					return err
				}
				headscaleURL = minted.HeadscaleURL
				resolvedTenant = minted.Tenant
				key = minted.PreAuthKey
				aclChanged = minted.ACLChanged
				usedAPI = true
			} else {
				key, resolvedTenant, aclChanged, usedAPI, err = resolveHeadscaleKey(ctx, headscaleURL, tenant, !noACL)
				if err != nil {
					return err
				}
			}
			if usedAPI {
				if aclChanged {
					fmt.Fprintf(cmd.OutOrStdout(), "headscale tenant %q ready (isolated ACL updated for tcp:7443, tcp:7444)\n", resolvedTenant)
				} else if !noACL {
					fmt.Fprintf(cmd.OutOrStdout(), "headscale tenant %q ready (isolated ACL already in place)\n", resolvedTenant)
				} else {
					fmt.Fprintf(cmd.OutOrStdout(), "headscale tenant %q ready (ACL update skipped)\n", resolvedTenant)
				}
			}
			in, err := s.connect()
			if err != nil {
				return err
			}

			if err := in.Apply(ctx, object("Namespace", s.namespace)); err != nil {
				return err
			}
			// A second init keeps the authority: the clusters trust it.
			saved, err := in.Secret(ctx, s.namespace, caSecret)
			if err != nil {
				return err
			}
			ca := credential{saved["ca.crt"], saved["ca.key"]}
			if len(ca.Cert) == 0 || len(ca.Key) == 0 {
				if ca, err = newCA(); err != nil {
					return err
				}
			}
			own, err := ca.issue(hubRole, "hub")
			if err != nil {
				return err
			}
			objects, err := s.hubObjects(connection{Headscale: headscaleURL, Tenant: resolvedTenant, Managed: managedURL, Key: key, CA: ca.Cert, Own: own, host: hubName}, forecaster)
			if err != nil {
				return err
			}
			caData := map[string][]byte{"ca.crt": ca.Cert, "ca.key": ca.Key, "headscale": []byte(headscaleURL)}
			if resolvedTenant != "" {
				caData["headscale-user"] = []byte(resolvedTenant)
			}
			if managedURL != "" {
				caData["managed"] = []byte(managedURL)
			}
			if err := in.Apply(ctx, secret(caSecret, caData)); err != nil {
				return err
			}
			if err := in.Apply(ctx, objects...); err != nil {
				return err
			}
			fmt.Fprintln(cmd.OutOrStdout(), "installed, waiting for the hub")
			if err := in.Rolled(ctx, hubName); err != nil {
				return err
			}
			ip, err := waitIP(ctx, in, hubName)
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "the hub is at %s in the network between the clusters\nnext, for each cluster: constellation token --name <cluster> --out <file>\n", ip)
			return nil
		},
	}
	s.flags(cmd, true)
	cmd.Flags().StringVar(&managedURL, "managed", "", "URL of the Constellation Managed control plane (uses "+managedTokenVariable+")")
	cmd.Flags().StringVar(&headscaleURL, "headscale", "", "URL of a self-hosted Headscale server")
	cmd.Flags().StringVar(&tenant, "tenant", "", "Headscale user/tenant for multi-tenant isolation when using --headscale + "+apiKeyVariable+" (default "+defaultTenant+")")
	cmd.Flags().BoolVar(&noACL, "no-acl", false, "skip automatic Headscale ACL policy update (use if Headscale manages ACLs from a file)")
	cmd.Flags().StringVar(&forecaster, "forecaster", "", "image of the forecast service, built from forecaster/ (default: no forecasts)")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "only print what would be done")
	return cmd
}

func (s *setup) hubObjects(c connection, forecaster string) ([]*unstructured.Unstructured, error) {
	objects, err := manifest([]string{"network-role.yaml", "hub.yaml"}, "APP", hubName)
	if err != nil {
		return nil, err
	}
	hub := find(objects, "Deployment", hubName)
	if err := c.add(hub, hubName, nil); err != nil {
		return nil, err
	}
	if forecaster != "" {
		more, err := manifest([]string{"forecaster.yaml"}, "constellation-forecaster:dev", forecaster)
		if err != nil {
			return nil, err
		}
		main := hub.Object["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
		main["args"] = append(main["args"].([]any), "--forecaster=http://constellation-forecaster:8080")
		objects = append(objects, more...)
	}
	return append(c.secrets(hubName), objects...), s.images(objects)
}
