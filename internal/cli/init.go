package cli

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func newInitCommand(opts *options) *cobra.Command {
	s := &setup{options: opts}
	var headscale, forecaster string
	var dryRun bool
	cmd := &cobra.Command{
		Use:   "init",
		Short: "Install the hub in this cluster",
		Long: "Install the hub in this cluster. The clusters find each other through a Headscale server that all of them can " +
			"reach. A pre-auth key of that server must be in the variable " + keyVariable + ".",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := validateHTTPSURL("headscale", headscale); err != nil {
				return err
			}
			if dryRun {
				printPlan(cmd.OutOrStdout(), "init",
					fmt.Sprintf("use the namespace %s in the cluster of %s", s.namespace, opts.target()),
					"create a certificate authority, unless there is one",
					"install the hub and connect it to "+headscale)
				return showCluster(cmd, opts)
			}
			key, err := headscaleKey()
			if err != nil {
				return err
			}
			in, err := s.connect()
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), setupTime)
			defer cancel()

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
			objects, err := s.hubObjects(connection{Headscale: headscale, Key: key, CA: ca.Cert, Own: own, host: hubName}, forecaster)
			if err != nil {
				return err
			}
			if err := in.Apply(ctx, secret(caSecret, map[string][]byte{"ca.crt": ca.Cert, "ca.key": ca.Key, "headscale": []byte(headscale)})); err != nil {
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
	cmd.Flags().StringVar(&headscale, "headscale", "", "URL of the Headscale server (required)")
	cmd.Flags().StringVar(&forecaster, "forecaster", "", "image of the forecast service, built from forecaster/ (default: no forecasts)")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "only print what would be done")
	_ = cmd.MarkFlagRequired("headscale")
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
