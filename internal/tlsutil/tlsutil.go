// Package tlsutil — самоподписанный сертификат для стендов и тестов МАИФ
// (127.0.0.1, localhost), ECDSA P-256, в памяти.
package tlsutil

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"time"
)

// Pair — серверный и клиентский TLS-конфиги, доверяющие одному сертификату.
type Pair struct {
	Server *tls.Config
	Client *tls.Config
}

// SelfSigned создаёт сертификат на 127.0.0.1/localhost (TLS ≥ 1.2).
func SelfSigned() (*Pair, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: "maif-test", Organization: []string{"MAIF"}},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IsCA:         true, BasicConstraintsValid: true,
		DNSNames:    []string{"localhost"},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &Pair{
		Server: &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key, Leaf: cert}}, MinVersion: tls.VersionTLS12, NextProtos: []string{"h2", "http/1.1"}},
		Client: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
	}, nil
}

// MutualSet — стенд mTLS (v0.3.3): общий УЦ, сервер требует и проверяет
// клиентский сертификат; Clients — конфиг клиента по имени (Subject CN).
type MutualSet struct {
	Server  *tls.Config
	Clients map[string]*tls.Config
	// NoCert — клиент, доверяющий серверу, но без своего сертификата.
	NoCert *tls.Config
}

// Mutual создаёт УЦ, серверный сертификат (127.0.0.1/localhost) и по
// клиентскому сертификату на каждое имя.
func Mutual(clientNames ...string) (*MutualSet, error) {
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	caTpl := &x509.Certificate{SerialNumber: big.NewInt(now.UnixNano()), Subject: pkix.Name{CommonName: "maif-test-ca"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, IsCA: true, BasicConstraintsValid: true}
	caDER, err := x509.CreateCertificate(rand.Reader, caTpl, caTpl, &caKey.PublicKey, caKey)
	if err != nil {
		return nil, err
	}
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	issue := func(serial int64, cn string, usage x509.ExtKeyUsage, server bool) (tls.Certificate, error) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			return tls.Certificate{}, err
		}
		tpl := &x509.Certificate{SerialNumber: big.NewInt(now.UnixNano() + serial), Subject: pkix.Name{CommonName: cn},
			NotBefore: now.Add(-time.Hour), NotAfter: now.Add(24 * time.Hour),
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage}}
		if server {
			tpl.DNSNames, tpl.IPAddresses = []string{"localhost"}, []net.IP{net.ParseIP("127.0.0.1")}
		}
		der, err := x509.CreateCertificate(rand.Reader, tpl, ca, &key.PublicKey, caKey)
		if err != nil {
			return tls.Certificate{}, err
		}
		leaf, err := x509.ParseCertificate(der)
		if err != nil {
			return tls.Certificate{}, err
		}
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, nil
	}
	srv, err := issue(1, "maif-test-server", x509.ExtKeyUsageServerAuth, true)
	if err != nil {
		return nil, err
	}
	out := &MutualSet{
		Server: &tls.Config{Certificates: []tls.Certificate{srv}, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert,
			MinVersion: tls.VersionTLS12, NextProtos: []string{"h2", "http/1.1"}},
		Clients: map[string]*tls.Config{},
		NoCert:  &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
	}
	for i, cn := range clientNames {
		c, err := issue(int64(i+2), cn, x509.ExtKeyUsageClientAuth, false)
		if err != nil {
			return nil, err
		}
		out.Clients[cn] = &tls.Config{RootCAs: pool, Certificates: []tls.Certificate{c}, MinVersion: tls.VersionTLS12}
	}
	return out, nil
}
