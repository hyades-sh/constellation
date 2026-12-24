package cli

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	hubpb "github.com/kemalcanbora/constellation/internal/hub/hubpb"
)

// Every certificate names a role and, as its common name, a cluster.
const (
	hubRole      = "hub.constellation"
	agentRole    = "agent.constellation"
	certLifetime = 365 * 24 * time.Hour
)

// credential is a certificate with its key, both as PEM.
type credential struct {
	Cert []byte `json:"cert"`
	Key  []byte `json:"key"`
}

// newCA creates the authority that signs the certificates of one hub and its clusters.
func newCA() (credential, error) {
	return sign(credential{}, &x509.Certificate{Subject: pkix.Name{CommonName: "constellation"}, IsCA: true,
		BasicConstraintsValid: true, MaxPathLenZero: true, KeyUsage: x509.KeyUsageCertSign, NotAfter: time.Now().Add(10 * certLifetime)})
}

// issue creates a certificate for the hub or for the agent of a cluster.
func (ca credential) issue(role, cluster string) (credential, error) {
	usage := []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	if role == agentRole {
		usage = append(usage, x509.ExtKeyUsageClientAuth)
	}
	return sign(ca, &x509.Certificate{Subject: pkix.Name{CommonName: cluster}, DNSNames: []string{role},
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: usage, NotAfter: time.Now().Add(certLifetime)})
}

// sign gives the certificate a new key. Without a parent it signs itself.
func sign(parent credential, c *x509.Certificate) (credential, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return credential{}, err
	}
	if c.SerialNumber, err = rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127)); err != nil {
		return credential{}, err
	}
	c.NotBefore = time.Now().Add(-time.Hour) // clocks differ
	signer, signerKey := c, any(key)
	if parent.Cert != nil {
		pair, err := tls.X509KeyPair(parent.Cert, parent.Key)
		if err != nil {
			return credential{}, err
		}
		if signer, err = x509.ParseCertificate(pair.Certificate[0]); err != nil {
			return credential{}, err
		}
		signerKey = pair.PrivateKey
	}
	der, err := x509.CreateCertificate(rand.Reader, c, signer, &key.PublicKey, signerKey)
	if err != nil {
		return credential{}, err
	}
	raw, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return credential{}, err
	}
	return credential{pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: raw})}, nil
}

// wire is how this program reaches the hub and the agents of other clusters. The zero value uses plain
// connections without any proof of identity, for tests inside one private network.
type wire struct {
	cert  *tls.Certificate
	roots *x509.CertPool
	proxy string // host:port of the HTTP proxy into the network between the clusters; "" = directly
}

// newWire reads ca.crt, tls.crt and tls.key from TLS_DIR and the proxy from NETWORK_PROXY.
func newWire() (*wire, error) {
	w := &wire{proxy: os.Getenv("NETWORK_PROXY")}
	dir := os.Getenv("TLS_DIR")
	if dir == "" {
		return w, nil
	}
	pair, err := tls.LoadX509KeyPair(filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"))
	if err != nil {
		return nil, err
	}
	ca, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
	if err != nil {
		return nil, err
	}
	w.cert, w.roots = &pair, x509.NewCertPool()
	if !w.roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("no certificate in ca.crt")
	}
	return w, nil
}

// options are for dialing a server with this role.
func (w *wire) options(role string) []grpc.DialOption {
	creds := insecure.NewCredentials()
	if w.cert != nil {
		creds = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{*w.cert}, RootCAs: w.roots, ServerName: role})
	}
	out := []grpc.DialOption{grpc.WithTransportCredentials(creds)}
	if w.proxy != "" {
		out = append(out, grpc.WithContextDialer(w.connect))
	}
	return out
}

// server only lets agents in that this hub's authority has signed.
func (w *wire) server() []grpc.ServerOption {
	if w.cert == nil {
		return nil
	}
	return []grpc.ServerOption{grpc.Creds(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{*w.cert},
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: w.roots,
		VerifyConnection: func(s tls.ConnectionState) error { return s.PeerCertificates[0].VerifyHostname(agentRole) }}))}
}

// ownReports refuses reports in the name of another cluster.
func ownReports(ctx context.Context, request any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	if p, ok := peer.FromContext(ctx); ok {
		if info, ok := p.AuthInfo.(credentials.TLSInfo); ok {
			name := info.State.PeerCertificates[0].Subject.CommonName
			if r, ok := request.(*hubpb.Report); ok && r.Cluster != name {
				return nil, status.Errorf(codes.PermissionDenied, "this certificate belongs to the cluster %q", name)
			}
		}
	}
	return next(ctx, request)
}

// connect opens a connection through the proxy.
func (w *wire) connect(ctx context.Context, address string) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", w.proxy)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	if _, err := fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", address, address); err != nil {
		conn.Close()
		return nil, err
	}
	r := bufio.NewReader(conn)
	answer, err := http.ReadResponse(r, &http.Request{Method: http.MethodConnect})
	if err != nil {
		conn.Close()
		if ctx.Err() != nil {
			return nil, fmt.Errorf("%s does not answer in the network between the clusters", address)
		}
		return nil, fmt.Errorf("proxy: %w", err)
	}
	if answer.StatusCode != http.StatusOK {
		conn.Close()
		return nil, fmt.Errorf("proxy: %s %s", answer.Status, answer.Header.Get("Tailscale-Connect-Error"))
	}
	return &bufferedConn{conn, r}, nil
}

// bufferedConn first returns what was read together with the answer of the proxy.
type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.r.Read(p) }
