// Command pki creates an ephemeral, private test PKI for fabric-lab network runs.
// Build explicitly: go build -o /tmp/fabric-reality-pki tools/reality/pki.go
package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/big"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

type host struct {
	ID          string   `json:"id"`
	DNSNames    []string `json:"dns_names"`
	IPAddresses []string `json:"ip_addresses"`
	ClientAuth  bool     `json:"client_auth,omitempty"`
}
type request struct {
	Version      int    `json:"version"`
	ValidSeconds int    `json:"valid_for_seconds"`
	Hosts        []host `json:"hosts"`
}
type issued struct {
	ID                string   `json:"id"`
	Certificate       string   `json:"certificate"`
	KeyFile           string   `json:"key_file"`
	CertificateSHA256 string   `json:"certificate_der_sha256"`
	DNSNames          []string `json:"dns_names"`
	IPAddresses       []string `json:"ip_addresses"`
}

var safeID = regexp.MustCompile("^[a-z][a-z0-9_-]{0,63}$")
var tail4 = netip.MustParsePrefix("100.64.0.0/10")
var tail6 = netip.MustParsePrefix("fd7a:115c:a1e0::/48")

func serial() (*big.Int, error) {
	n, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, err
	}
	if n.Sign() == 0 {
		n.SetInt64(1)
	}
	return n, nil
}
func privateWrite(dir, name string, b []byte) error {
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err = f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
func generate() error {
	out := flag.String("out", "", "new private output directory (must not already exist)")
	flag.Parse()
	if *out == "" || flag.NArg() != 0 {
		return errors.New("--out is required; JSON request is read from stdin")
	}
	b, err := io.ReadAll(io.LimitReader(os.Stdin, (1<<20)+1))
	if err != nil {
		return err
	}
	if len(b) > 1<<20 {
		return errors.New("PKI request exceeds 1 MiB")
	}
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	var req request
	if err = dec.Decode(&req); err != nil {
		return err
	}
	if dec.Decode(new(any)) != io.EOF {
		return errors.New("trailing request data")
	}
	if req.Version != 1 || req.ValidSeconds < 300 || req.ValidSeconds > 86400 || len(req.Hosts) < 1 || len(req.Hosts) > 64 {
		return errors.New("invalid PKI version, lifetime or host count")
	}
	seen := map[string]bool{}
	for _, h := range req.Hosts {
		if !safeID.MatchString(h.ID) || seen[h.ID] || len(h.IPAddresses) == 0 || len(h.IPAddresses) > 16 || len(h.DNSNames) > 32 {
			return errors.New("invalid or duplicate PKI host")
		}
		seen[h.ID] = true
		for _, name := range h.DNSNames {
			if name == "" || len(name) > 253 || strings.ContainsAny(name, "*/\\\x00\r\n\t @:") {
				return errors.New("invalid DNS SAN")
			}
		}
		for _, value := range h.IPAddresses {
			ip, e := netip.ParseAddr(value)
			if e != nil || !(tail4.Contains(ip) || tail6.Contains(ip)) {
				return errors.New("certificate IP SAN must be a Tailscale address")
			}
		}
	}
	dir, err := filepath.Abs(*out)
	if err != nil {
		return err
	}
	if err = os.Mkdir(dir, 0700); err != nil {
		return err
	}
	now := time.Now().UTC()
	expires := now.Add(time.Duration(req.ValidSeconds) * time.Second)
	caPub, caKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	sn, err := serial()
	if err != nil {
		return err
	}
	ca := &x509.Certificate{SerialNumber: sn, Subject: pkix.Name{CommonName: "fabric-reality-ephemeral-ca"}, NotBefore: now.Add(-2 * time.Minute), NotAfter: expires, IsCA: true, BasicConstraintsValid: true, MaxPathLenZero: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, caPub, caKey)
	if err != nil {
		return err
	}
	ca, err = x509.ParseCertificate(caDER)
	if err != nil {
		return err
	}
	if err = privateWrite(dir, "ca.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})); err != nil {
		return err
	}
	secret := make([]byte, 32)
	if _, err = io.ReadFull(rand.Reader, secret); err != nil {
		return err
	}
	if err = privateWrite(dir, "secret", []byte(hex.EncodeToString(secret))); err != nil {
		return err
	}
	result := []issued{}
	for _, h := range req.Hosts {
		pub, key, e := ed25519.GenerateKey(rand.Reader)
		if e != nil {
			return e
		}
		sn, e := serial()
		if e != nil {
			return e
		}
		leaf := &x509.Certificate{SerialNumber: sn, Subject: pkix.Name{CommonName: "fabric-reality-" + h.ID}, NotBefore: now.Add(-2 * time.Minute), NotAfter: expires, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, DNSNames: h.DNSNames}
		if h.ClientAuth {
			leaf.ExtKeyUsage = append(leaf.ExtKeyUsage, x509.ExtKeyUsageClientAuth)
		}
		for _, value := range h.IPAddresses {
			ip, _ := netip.ParseAddr(value)
			leaf.IPAddresses = append(leaf.IPAddresses, ip.AsSlice())
		}
		der, e := x509.CreateCertificate(rand.Reader, leaf, ca, pub, caKey)
		if e != nil {
			return e
		}
		pk, e := x509.MarshalPKCS8PrivateKey(key)
		if e != nil {
			return e
		}
		certName, keyName := "server-"+h.ID+".pem", "server-"+h.ID+".key"
		if e = privateWrite(dir, certName, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})); e != nil {
			return e
		}
		if e = privateWrite(dir, keyName, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pk})); e != nil {
			return e
		}
		sum := sha256.Sum256(der)
		result = append(result, issued{h.ID, certName, keyName, hex.EncodeToString(sum[:]), h.DNSNames, h.IPAddresses})
	}
	caSum := sha256.Sum256(caDER)
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"version": 1, "created_at": now, "expires_at": expires, "ca_certificate": "ca.pem", "ca_certificate_der_sha256": hex.EncodeToString(caSum[:]), "secret_file": "secret", "secret_mode": "0600", "ca_private_key_persisted": false, "hosts": result})
}
func main() {
	if err := generate(); err != nil {
		fmt.Fprintln(os.Stderr, "fabric-reality PKI:", err)
		os.Exit(1)
	}
}
