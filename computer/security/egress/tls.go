package egress

import (
	"bufio"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"slices"
	"sync"
	"time"
)

// EndpointFile resides in a private, trusted host directory outside the jail.
// A cold boot creates an exclusive identity. A warm boot must reuse it since
// the guest retains the matching public certificate in its read-only drive.
type EndpointFile struct {
	Path   string
	Create bool
}

func (f EndpointFile) certificate(names []string) (tls.Certificate, []byte, error) {
	if f.Create {
		pair, trust, err := certificate(names)
		if err != nil {
			return tls.Certificate{}, nil, err
		}
		key, err := x509.MarshalPKCS8PrivateKey(pair.PrivateKey)
		if err != nil {
			return tls.Certificate{}, nil, err
		}
		out, err := os.OpenFile(f.Path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return tls.Certificate{}, nil, err
		}
		if _, err = out.Write(trust); err == nil {
			err = pem.Encode(out, &pem.Block{Type: "PRIVATE KEY", Bytes: key})
		}
		if err == nil {
			err = out.Sync()
		}
		return pair, trust, errors.Join(err, out.Close())
	}
	st, err := os.Lstat(f.Path)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	if !st.Mode().IsRegular() || st.Mode().Perm() != 0600 || st.Size() > 128<<10 {
		return tls.Certificate{}, nil, errors.New("invalid private proxy identity file")
	}
	in, err := os.Open(f.Path)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	defer in.Close()
	data, err := io.ReadAll(io.LimitReader(in, (128<<10)+1))
	if err != nil || len(data) > 128<<10 {
		return tls.Certificate{}, nil, errors.New("unreadable private proxy identity")
	}
	pair, err := tls.X509KeyPair(data, data)
	if err != nil || len(pair.Certificate) != 1 {
		return tls.Certificate{}, nil, errors.New("invalid private proxy identity")
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	now := time.Now()
	if err != nil || leaf.IsCA || leaf.KeyUsage != x509.KeyUsageDigitalSignature || !slices.Equal(leaf.DNSNames, names) || !slices.Equal(leaf.ExtKeyUsage, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}) || now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) {
		return tls.Certificate{}, nil, errors.New("proxy identity is expired or belongs to another policy")
	}
	return pair, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf.Raw}), nil
}

func certificate(names []string) (tls.Certificate, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	now := time.Now()
	leaf := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: "lamp sandbox egress"}, DNSNames: names,
		NotBefore: now.Add(-time.Hour), NotAfter: now.AddDate(1, 0, 0), BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, leaf, leaf, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), nil
}

// NewGuardIdentity creates the private server identity for one runsc
// control-volume socket. The root-owned peer file contains only the public
// certificate, independent of the origin certificates trusted by guest jobs.
func NewGuardIdentity() (tls.Certificate, []byte, error) {
	return certificate([]string{"localhost"})
}

type bufferedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *bufferedConn) Read(b []byte) (int, error) { return c.reader.Read(b) }

// Keep the outer handler alive while net/http serves the one TLS connection.
type oneConn struct {
	conn     *closingConn
	accepted bool
}
type closingConn struct {
	net.Conn
	done chan struct{}
	once sync.Once
}

func (c *closingConn) Close() error { c.once.Do(func() { c.Conn.Close(); close(c.done) }); return nil }
func newOneConn(c net.Conn) *oneConn {
	return &oneConn{conn: &closingConn{Conn: c, done: make(chan struct{})}}
}
func (l *oneConn) Accept() (net.Conn, error) {
	if !l.accepted {
		l.accepted = true
		return l.conn, nil
	}
	<-l.conn.done
	return nil, net.ErrClosed
}
func (l *oneConn) Close() error   { return l.conn.Close() }
func (l *oneConn) Addr() net.Addr { return l.conn.LocalAddr() }
