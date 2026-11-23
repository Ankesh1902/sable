package main

import (
	"crypto/x509"
	"fmt"
	"os"
)

// x509CertPool is the CA pool type the TLS config wants. It is aliased so main.go
// does not need to import crypto/x509 only for the signature.
type x509CertPool = x509.CertPool

// loadCertPool reads a PEM bundle of trusted client CAs.
func loadCertPool(path string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read client CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("client CA %s contains no certificates", path)
	}
	return pool, nil
}
