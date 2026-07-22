package security

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"math/big"
	"sort"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// CertificateManager
// ──────────────────────────────────────────────

// CertificateManager manages the lifecycle of X.509 certificates
// including issuance, renewal, validation, expiration, revocation,
// and trust anchors.
type CertificateManager struct {
	mu       sync.RWMutex
	ca       *x509.Certificate
	caKey    crypto.Signer
	certs    map[string]*x509.Certificate
	revoked  map[string]time.Time // serial number -> revocation time
	anchors  *x509.CertPool
	serial   *big.Int
}

// NewCertificateManager creates a certificate manager.
func NewCertificateManager() *CertificateManager {
	return &CertificateManager{
		certs:   make(map[string]*x509.Certificate),
		revoked: make(map[string]time.Time),
		anchors: x509.NewCertPool(),
		serial:  big.NewInt(1),
	}
}

// InitCA initialises a self-signed CA certificate and key.
// Returns the CA certificate and key entry. The key is also stored in the manager.
func (cm *CertificateManager) InitCA(km *KeyManager, org string, ttl time.Duration) (*x509.Certificate, error) {
	if ttl <= 0 {
		ttl = 10 * 365 * 24 * time.Hour // 10 year default for CA
	}

	// Generate CA key
	keyEntry, err := km.Generate(KeyAlgorithmECDSA384, KeyPurposeCA)
	if err != nil {
		return nil, fmt.Errorf("generate CA key: %w", err)
	}

	caKey, ok := keyEntry.Material.(crypto.Signer)
	if !ok {
		return nil, fmt.Errorf("CA key is not a signer")
	}

	serial := cm.nextSerial()
	now := time.Now()

	template := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			Organization: []string{org},
			CommonName:   org + " Root CA",
		},
		NotBefore:             now,
		NotAfter:              now.Add(ttl),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            2,
	}

	certDER, err := x509.CreateCertificate(rand.Reader, template, template, caKey.Public(), caKey)
	if err != nil {
		return nil, fmt.Errorf("create CA certificate: %w", err)
	}

	cert, err := x509.ParseCertificate(certDER)
	if err != nil {
		return nil, fmt.Errorf("parse CA certificate: %w", err)
	}

	cm.mu.Lock()
	cm.ca = cert
	cm.caKey = caKey
	cm.certs[cert.SerialNumber.String()] = cert
	cm.anchors.AddCert(cert)
	cm.mu.Unlock()

	return cert, nil
}

// IssueCert creates a certificate signed by the CA.
func (cm *CertificateManager) IssueCert(commonName string, org string, pub crypto.PublicKey, ttl time.Duration, keyUsage x509.KeyUsage) (*x509.Certificate, error) {
	cm.mu.RLock()
	ca := cm.ca
	caKey := cm.caKey
	cm.mu.RUnlock()

	if ca == nil || caKey == nil {
		return nil, fmt.Errorf("CA not initialised, call InitCA first")
	}
	if pub == nil {
		return nil, fmt.Errorf("public key is required")
	}
	if ttl <= 0 {
		ttl = 365 * 24 * time.Hour // 1 year default
	}

	serial := cm.nextSerial()
	now := time.Now()

	template := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			Organization: []string{org},
			CommonName:   commonName,
		},
		NotBefore:   now,
		NotAfter:    now.Add(ttl),
		KeyUsage:    keyUsage,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
	}

	certDER, err := x509.CreateCertificate(rand.Reader, template, ca, pub, caKey)
	if err != nil {
		return nil, fmt.Errorf("create certificate: %w", err)
	}

	cert, err := x509.ParseCertificate(certDER)
	if err != nil {
		return nil, fmt.Errorf("parse certificate: %w", err)
	}

	cm.mu.Lock()
	cm.certs[cert.SerialNumber.String()] = cert
	cm.mu.Unlock()

	return cert, nil
}

// Renew re-issues a certificate with a new expiration, keeping the same public key.
func (cm *CertificateManager) Renew(serial string, ttl time.Duration) (*x509.Certificate, error) {
	cm.mu.RLock()
	oldCert, exists := cm.certs[serial]
	cm.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("certificate %s not found", serial)
	}
	if ttl <= 0 {
		ttl = 365 * 24 * time.Hour
	}

	return cm.IssueCert(oldCert.Subject.CommonName, oldCert.Subject.Organization[0], oldCert.PublicKey, ttl, oldCert.KeyUsage)
}

// Revoke marks a certificate as revoked.
func (cm *CertificateManager) Revoke(serial string) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if _, exists := cm.certs[serial]; !exists {
		return fmt.Errorf("certificate %s not found", serial)
	}
	cm.revoked[serial] = time.Now()
	return nil
}

// IsRevoked checks if a certificate has been revoked.
func (cm *CertificateManager) IsRevoked(serial string) bool {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	_, revoked := cm.revoked[serial]
	return revoked
}

// CRL returns a certificate revocation list.
func (cm *CertificateManager) CRL() []CertificateRevocation {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	crl := make([]CertificateRevocation, 0, len(cm.revoked))
	for serial, revokedAt := range cm.revoked {
		crl = append(crl, CertificateRevocation{
			Serial:    serial,
			RevokedAt: revokedAt,
		})
	}
	sort.Slice(crl, func(i, j int) bool { return crl[i].Serial < crl[j].Serial })
	return crl
}

// TrustAnchors returns the certificate pool of trusted CAs.
func (cm *CertificateManager) TrustAnchors() *x509.CertPool {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return cm.anchors
}

// Validate checks whether a certificate is valid (signed by CA, not revoked, not expired).
func (cm *CertificateManager) Validate(cert *x509.Certificate) error {
	if cert == nil {
		return fmt.Errorf("nil certificate")
	}

	cm.mu.RLock()
	ca := cm.ca
	anchors := cm.anchors
	cm.mu.RUnlock()

	if ca == nil {
		return fmt.Errorf("no CA configured")
	}

	// Check revocation
	if cm.IsRevoked(cert.SerialNumber.String()) {
		return fmt.Errorf("certificate %s has been revoked", cert.SerialNumber)
	}

	// Verify certificate chain
	opts := x509.VerifyOptions{
		Roots: anchors,
	}
	if _, err := cert.Verify(opts); err != nil {
		return fmt.Errorf("certificate verification failed: %w", err)
	}

	return nil
}

// CA returns the CA certificate.
func (cm *CertificateManager) CA() *x509.Certificate {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return cm.ca
}

// nextSerial generates the next serial number.
func (cm *CertificateManager) nextSerial() *big.Int {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	serial := new(big.Int).Set(cm.serial)
	cm.serial.Add(cm.serial, big.NewInt(1))
	return serial
}

// CertificateRevocation is a record of a revoked certificate.
type CertificateRevocation struct {
	Serial    string    `json:"serial"`
	RevokedAt time.Time `json:"revoked_at"`
}

// GenerateKeyPair creates a key pair suitable for use with IssueCert.
// Returns the private key (as crypto.Signer) and public key.
func GenerateKeyPair(alg KeyAlgorithm) (crypto.Signer, error) {
	switch alg {
	case KeyAlgorithmECDSA256:
		return ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	case KeyAlgorithmECDSA384:
		return ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	case KeyAlgorithmECDSA521:
		return ecdsa.GenerateKey(elliptic.P521(), rand.Reader)
	default:
		return ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	}
}
