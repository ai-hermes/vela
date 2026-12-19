package actor

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"sync"
)

// RouterTLS is the material for the Substrate router's connect-tls listener:
// this process's Pod identity credential bundle, and the Service DNS trust
// bundle that signs the router's serving certificate.
//
// Both files are projected volumes that Kubernetes rotates, so nothing is read
// once at startup: every handshake re-stats the file and re-parses it only when
// it changed. A static tls.Config would silently keep serving a rotated-out
// certificate until the process restarted.
type RouterTLS struct {
	certPath string
	caPath   string
	cert     fileCache[*tls.Certificate]
	roots    fileCache[*x509.CertPool]
}

// LoadRouterTLS validates both files by parsing them once, so a missing or
// malformed projection fails at startup instead of on the first Actor call.
func LoadRouterTLS(certPath, caPath string) (*RouterTLS, error) {
	if certPath == "" || caPath == "" {
		return nil, errors.New("router TLS material paths are required")
	}
	material := &RouterTLS{certPath: certPath, caPath: caPath}
	material.cert = fileCache[*tls.Certificate]{path: certPath, load: parseCredentialBundle}
	material.roots = fileCache[*x509.CertPool]{path: caPath, load: parseTrustBundle}
	if _, err := material.cert.get(); err != nil {
		return nil, fmt.Errorf("pod identity credential bundle %s: %w", certPath, err)
	}
	if _, err := material.roots.get(); err != nil {
		return nil, fmt.Errorf("router trust bundle %s: %w", caPath, err)
	}
	return material, nil
}

// Config builds the client configuration for one connection. serverName is the
// router or ate-api Service DNS name, which its serving certificate carries as
// a SAN.
func (t *RouterTLS) Config(serverName string) (*tls.Config, error) {
	roots, err := t.roots.get()
	if err != nil {
		return nil, fmt.Errorf("load router trust bundle: %w", err)
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: serverName,
		RootCAs:    roots,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			certificate, err := t.cert.get()
			if err != nil {
				return nil, fmt.Errorf("load pod identity: %w", err)
			}
			return certificate, nil
		},
	}, nil
}

// parseCredentialBundle reads the single-file format Kubernetes Pod
// Certificates write: the first PEM block is the private key, and every
// following block is a certificate, leaf first.
func parseCredentialBundle(data []byte) (*tls.Certificate, error) {
	var keyPEM, certPEM []byte
	rest := data
	for index := 0; ; index++ {
		block, remainder := pem.Decode(rest)
		if block == nil {
			break
		}
		rest = remainder
		switch {
		case index == 0 && block.Type == "PRIVATE KEY":
			keyPEM = pem.EncodeToMemory(block)
		case block.Type == "CERTIFICATE":
			certPEM = append(certPEM, pem.EncodeToMemory(block)...)
		default:
			return nil, fmt.Errorf("unexpected PEM block %q at position %d", block.Type, index)
		}
	}
	if len(keyPEM) == 0 || len(certPEM) == 0 {
		return nil, errors.New("expected a PRIVATE KEY block followed by CERTIFICATE blocks")
	}
	certificate, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, err
	}
	if certificate.Leaf == nil && len(certificate.Certificate) > 0 {
		leaf, err := x509.ParseCertificate(certificate.Certificate[0])
		if err != nil {
			return nil, err
		}
		certificate.Leaf = leaf
	}
	return &certificate, nil
}

func parseTrustBundle(data []byte) (*x509.CertPool, error) {
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		return nil, errors.New("no PEM certificate found")
	}
	return pool, nil
}

// fileCache parses one projected file, re-reading it only when the file
// changed. The kubelet rotates a projected volume by writing a fresh timestamped
// directory and atomically swapping a symlink, so identity, modification time
// and size together cover both a swap and an in-place rewrite.
type fileCache[T any] struct {
	path string
	load func([]byte) (T, error)

	mu    sync.Mutex
	info  os.FileInfo
	value T
	set   bool
}

func (c *fileCache[T]) get() (T, error) {
	var zero T
	info, err := os.Stat(c.path)
	if err != nil {
		return zero, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.set && os.SameFile(c.info, info) && c.info.ModTime().Equal(info.ModTime()) && c.info.Size() == info.Size() {
		return c.value, nil
	}
	data, err := os.ReadFile(c.path)
	if err != nil {
		return zero, err
	}
	value, err := c.load(data)
	if err != nil {
		// Keep the previous parse, but fail this handshake: a half-written
		// rotation must not be served, and the next call retries.
		return zero, err
	}
	c.info, c.value, c.set = info, value, true
	return value, nil
}
