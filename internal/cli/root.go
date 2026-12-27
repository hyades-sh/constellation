// Package cli implements the constellation command line.
//
// init, token, join and leave set clusters up. With --dry-run they only print what they would do.
package cli

import (
	"fmt"
	"io"
	"net/url"
	"regexp"

	"github.com/spf13/cobra"
)

// options holds the flags shared by all commands.
type options struct {
	kubeconfig  string // "" = kubectl's default ($KUBECONFIG, then ~/.kube/config)
	kubeContext string // "" = the kubeconfig's current context
}

// target names the cluster a command works on, for the printed plans.
func (o *options) target() string {
	if o.kubeContext != "" {
		return fmt.Sprintf("kubeconfig context %q", o.kubeContext)
	}
	return "the current kubeconfig context"
}

// NewRootCommand returns the constellation command with all subcommands.
func NewRootCommand() *cobra.Command {
	opts := &options{}
	root := &cobra.Command{
		Use:   "constellation",
		Short: "Share queue-consumer capacity across Kubernetes clusters",
		// Usage is printed for unknown flags and commands only, not for every failed run.
		SilenceUsage: true,
	}
	root.PersistentFlags().StringVar(&opts.kubeconfig, "kubeconfig", "",
		"kubeconfig file (default: $KUBECONFIG, then ~/.kube/config)")
	root.PersistentFlags().StringVar(&opts.kubeContext, "context", "",
		"kubeconfig context of the cluster to work on (default: the current context)")
	root.AddCommand(
		newSignupCommand(),
		newInitCommand(opts),
		newTokenCommand(opts),
		newJoinCommand(opts),
		newLeaveCommand(opts),
		newClustersCommand(opts),
		newAppsCommand(opts),
		newUICommand(opts),
		newObserveCommand(opts),
		newAgentCommand(opts),
		newHubCommand(),
		newControlCommand(),
	)
	return root
}

// clusterName is a DNS-1123 label: cluster names end up in Kubernetes object names.
var clusterName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

func validateClusterName(name string) error {
	if len(name) > 63 || !clusterName.MatchString(name) {
		return fmt.Errorf("invalid cluster name %q: use at most 63 lowercase letters, digits and '-', "+
			"starting and ending with a letter or digit", name)
	}
	return nil
}

func validateHTTPSURL(flag, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return fmt.Errorf("--%s must be an https URL such as https://hub.example.com, got %q", flag, raw)
	}
	return nil
}

// printPlan writes what a command would do.
func printPlan(w io.Writer, title string, steps ...string) {
	fmt.Fprintf(w, "%s would:\n", title)
	for i, s := range steps {
		fmt.Fprintf(w, "  %d. %s\n", i+1, s)
	}
	fmt.Fprintln(w)
}
