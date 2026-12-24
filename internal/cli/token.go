package cli

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"

	"github.com/spf13/cobra"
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
	var name, out string
	cmd := &cobra.Command{
		Use:   "token",
		Short: "Write the file with which a cluster can join (run it for the hub's cluster)",
		Long: "Write the file with which a cluster can join. Run it for the hub's cluster. The file is secret: whoever has it " +
			"can join under this name. A pre-auth key of the Headscale server must be in the variable " + keyVariable + ".",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := validateClusterName(name); err != nil {
				return err
			}
			key, err := headscaleKey()
			if err != nil {
				return err
			}
			in, err := s.connect()
			if err != nil {
				return err
			}
			ca, err := in.Secret(cmd.Context(), s.namespace, caSecret)
			if err != nil {
				return err
			}
			network, err := in.Secret(cmd.Context(), s.namespace, hubName+"-network")
			if err != nil {
				return err
			}
			ip := networkIP(network)
			if len(ca["ca.key"]) == 0 || ip == "" {
				return fmt.Errorf("no hub in the namespace %s of this cluster: run constellation init first", s.namespace)
			}
			own, err := credential{ca["ca.crt"], ca["ca.key"]}.issue(agentRole, name)
			if err != nil {
				return err
			}
			t := joinToken{name, net.JoinHostPort(ip, hubPort), connection{Headscale: string(ca["headscale"]), Key: key, CA: ca["ca.crt"], Own: own}}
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
	_ = cmd.MarkFlagRequired("name")
	_ = cmd.MarkFlagRequired("out")
	return cmd
}
