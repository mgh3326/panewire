package panewire

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"
)

// signedServerCert issues a server certificate from ca with the given validity
// and usages, and returns it as a tls.Certificate that serves its own chain.
func signedServerCert(t *testing.T, ca *testCA, commonName string, notBefore, notAfter time.Time, usages ...x509.ExtKeyUsage) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(3), Subject: pkix.Name{CommonName: commonName},
		NotBefore: notBefore, NotAfter: notAfter,
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: usages,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
}

// fakeMySQLGreeting is a protocol 10 initial handshake that offers CLIENT_SSL,
// the one packet the driver reads before it starts TLS.
func fakeMySQLGreeting() []byte {
	var p []byte
	p = append(p, 10)                         // protocol version
	p = append(p, "8.4.0-fake"...)            // server version
	p = append(p, 0)                          // NUL
	p = append(p, 1, 0, 0, 0)                 // connection id
	p = append(p, "abcdefgh"...)              // auth data, part 1
	p = append(p, 0)                          // filler
	p = append(p, 0x00, 0x0A)                 // capabilities, lower: PROTOCOL_41 | SSL
	p = append(p, 0x21)                       // character set
	p = append(p, 0x02, 0x00)                 // status flags
	p = append(p, 0x00, 0x08)                 // capabilities, upper: PLUGIN_AUTH
	p = append(p, 21)                         // auth data length
	p = append(p, make([]byte, 10)...)        // reserved
	p = append(p, "ijklmnopqrst"...)          // auth data, part 2
	p = append(p, 0)                          // NUL
	p = append(p, "caching_sha2_password"...) // plugin
	p = append(p, 0)                          // NUL
	n := len(p)
	return append([]byte{byte(n), byte(n >> 8), byte(n >> 16), 0}, p...) // packet header, sequence 0
}

// serveFakeMySQLTLS speaks just enough of the server side for the driver to
// reach its TLS handshake, then offers cert. A client that refuses the chain
// ends the handshake here.
func serveFakeMySQLTLS(conn net.Conn, cert tls.Certificate) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := conn.Write(fakeMySQLGreeting()); err != nil {
		return
	}
	header := make([]byte, 4)
	if _, err := io.ReadFull(conn, header); err != nil {
		return
	}
	request := make([]byte, int(header[0])|int(header[1])<<8|int(header[2])<<16)
	if _, err := io.ReadFull(conn, request); err != nil {
		return
	}
	_ = tls.Server(conn, &tls.Config{Certificates: []tls.Certificate{cert}}).Handshake()
}

// startFakeMySQLTLS listens on loopback and serves each connection with cert.
func startFakeMySQLTLS(t *testing.T, cert tls.Certificate) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serveFakeMySQLTLS(conn, cert)
		}
	}()
	return ln.Addr().String()
}

// The certificate the pinned CA does not sign, with the issuer CN that the
// instance presented during the outage of hk 8177, reaches the log through the
// MySQL driver's own handshake. The line names no host, port, user or database.
func TestHubMySQLChainFailureReachesTheLogThroughTheDriver(t *testing.T) {
	pinned := writeTestCA(t, t.TempDir())
	presented := newTestCA(t, "MySQL_Endpoint_CA")
	now := time.Now()
	cert := signedServerCert(t, presented, "MySQL_Endpoint_Server", now.Add(-time.Hour), now.Add(time.Hour), x509.ExtKeyUsageServerAuth)
	addr := startFakeMySQLTLS(t, cert)
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}

	dsn := "mysql://hubtestuser:hubtestsecret@" + addr + "/hubtestschema?tls-ca=" + pinned.path
	config, err := hubMySQLConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	_, err = openHubMySQL(t.Context(), config)
	if err == nil {
		t.Fatal("a certificate the pinned CA does not sign was accepted")
	}
	want := "hub database connect failed: certificate not signed by the pinned CA (presented: issuer CN=MySQL_Endpoint_CA, notBefore " +
		cert.Leaf.NotBefore.UTC().Format(time.RFC3339) + ", sha256 " + hubMySQLFingerprint(cert.Leaf.Raw) + ")"
	if got := err.Error(); got != want {
		t.Fatalf("error = %q\nwant    %q", got, want)
	}
	for _, secret := range []string{addr, host, "hubtestuser", "hubtestsecret", "hubtestschema"} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("error %q names %q", err.Error(), secret)
		}
	}
}

// Each failure class of the presented chain has its own reduced reason, and
// the reduction of an error the database layer does not know still names only
// its type.
func TestHubMySQLChainErrorClasses(t *testing.T) {
	pinned := writeTestCA(t, t.TempDir())
	roots := x509.NewCertPool()
	roots.AddCert(pinned.cert)
	verify := hubMySQLVerifyChain(roots, time.Now)
	now := time.Now()
	server := x509.ExtKeyUsageServerAuth
	for _, tc := range []struct {
		name   string
		cert   tls.Certificate
		reason string
	}{
		{"signed by the pinned CA", signedServerCert(t, pinned, "s", now.Add(-time.Hour), now.Add(time.Hour), server), ""},
		{"another CA", signedServerCert(t, newTestCA(t, "MySQL_Endpoint_CA"), "s", now.Add(-time.Hour), now.Add(time.Hour), server), "not signed by the pinned CA"},
		{"expired", signedServerCert(t, pinned, "s", now.Add(-2*time.Hour), now.Add(-time.Hour), server), "expired"},
		{"not yet valid", signedServerCert(t, pinned, "s", now.Add(time.Hour), now.Add(2*time.Hour), server), "not yet valid"},
		{"wrong usage", signedServerCert(t, pinned, "s", now.Add(-time.Hour), now.Add(time.Hour), x509.ExtKeyUsageClientAuth), "not verified"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := verify(tls.ConnectionState{PeerCertificates: []*x509.Certificate{tc.cert.Leaf}})
			if tc.reason == "" {
				if err != nil {
					t.Fatalf("a certificate the pinned CA signs was refused: %v", err)
				}
				return
			}
			var certErr *hubMySQLCertError
			if !errors.As(err, &certErr) || certErr.reason != tc.reason {
				t.Fatalf("error = %v, want reason %q", err, tc.reason)
			}
		})
	}

	none := verify(tls.ConnectionState{})
	var certErr *hubMySQLCertError
	if !errors.As(none, &certErr) || certErr.presented {
		t.Fatalf("no certificate: error = %v, want a typed error that presents nothing", none)
	}
	if got := hubDatabaseError("connect", none).Error(); got != "hub database connect failed: certificate not verified" {
		t.Fatalf("no certificate reduced to %q", got)
	}
	if got := hubDatabaseError("connect", errors.New("dial tcp 10.0.0.5:3306: refused")).Error(); got != "hub database connect failed (*errors.errorString)" {
		t.Fatalf("unknown error reduced to %q, want its type only", got)
	}
}
