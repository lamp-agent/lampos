// Command identity generates one private Ed25519 seed per service and the
// corresponding public JWKS. Run it on the operator's trusted provisioning host.
package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/lamp-agent/lampos/pkg/identity"
)

func main() {
	if len(os.Args) > 1 && (os.Args[1] == "drill-keygen" || os.Args[1] == "drill-token") {
		if err := drillCommand(os.Args[1:], os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	dst := flag.String("out", "", "new private output directory")
	flag.Parse()
	if err := generate(*dst); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func generate(dst string) error {
	if dst == "" || flag.NArg() != 0 {
		return errors.New("usage: go run ./deploy/identity -out NEW_DIRECTORY")
	}
	if err := os.Mkdir(dst, 0700); err != nil {
		return fmt.Errorf("create private key directory: %w", err)
	}
	var keys []map[string]string
	for _, role := range []string{identity.Gateway, identity.Runtime, identity.Computerd, identity.Realtime, identity.Scheduler, identity.Evolved} {
		public, private, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return err
		}
		digest := sha256.Sum256(public)
		kid := fmt.Sprintf("%s-%x", role, digest[:8])
		keys = append(keys, map[string]string{
			"kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig",
			"kid": kid, "iss": "spiffe://lamp/svc/" + role, "x": base64.RawURLEncoding.EncodeToString(public),
		})
		prefix := "LAMP_" + strings.ToUpper(role)
		env := fmt.Sprintf("%s_KEY_ID=%s\n%s_ED25519_SEED=%s\n", prefix, kid, prefix, base64.RawURLEncoding.EncodeToString(private.Seed()))
		if err := os.WriteFile(filepath.Join(dst, role+".env"), []byte(env), 0600); err != nil {
			return err
		}
		// Project one file per role so replicas can rotate without ever
		// receiving another service's signing material.
		signer, err := json.Marshal(map[string]string{"kid": kid, "seed": base64.RawURLEncoding.EncodeToString(private.Seed())})
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dst, role+".json"), append(signer, '\n'), 0600); err != nil {
			return err
		}
	}
	public, err := json.MarshalIndent(map[string]any{"keys": keys}, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dst, "jwks.json"), append(public, '\n'), 0644)
}
