package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/identity"
)

const drillSeedPEM = "LAMP DRILL ED25519 SEED"

func drillCommand(args []string, log io.Writer) error {
	f := flag.NewFlagSet(args[0], flag.ContinueOnError)
	f.SetOutput(log)
	if args[0] == "drill-keygen" {
		dir := f.String("out", "", "new dedicated key directory on the provisioning host")
		if err := f.Parse(args[1:]); err != nil {
			return err
		}
		if *dir == "" || f.NArg() != 0 {
			return errors.New("drill-keygen requires --out NEW_DIRECTORY")
		}
		return generateDrillKey(*dir)
	}
	seed := f.String("key", "", "path to drill.seed.pem")
	tenant := f.String("tenant", "", "exact synthetic tenant, e.g. app.drill_orders")
	user := f.String("user", "", "exact synthetic drill_* user")
	rules := f.String("faults", "", "comma-separated fixed fault names (empty for isolation only)")
	ttl := f.Duration("ttl", time.Minute, "lifetime (1s..2m)")
	out := f.String("out", "", "new token file inside an owner-only directory")
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	if *out == "" || *out == "-" || *seed == "" || f.NArg() != 0 {
		return errors.New("drill-token requires --key, --tenant, --user and --out NEW_FILE")
	}
	owner, err := traffic.ForOwner(*tenant, *user)
	if err != nil || owner.Class != traffic.DrillShadow {
		return traffic.ErrChaosOnRealUserForbidden
	}
	if err := drillPrivateDir(filepath.Dir(*out)); err != nil {
		return err
	}
	private, err := readDrillSeed(*seed)
	if err != nil {
		return err
	}
	signer, _, err := identity.NewChaosSigner(drillKID(private), private)
	if err != nil {
		return err
	}
	var names []string
	if *rules != "" {
		names = strings.Split(*rules, ",")
	}
	token, err := signer.MintChaosToken(identity.ChaosGrant{Compartment: owner, FaultRules: names}, *ttl)
	if err != nil {
		return errors.New("invalid drill scope, fault grant or TTL")
	}
	return writeDrillFile(*out, []byte(token+"\n"), 0600)
}

func drillKID(key ed25519.PrivateKey) string {
	digest := sha256.Sum256(key.Public().(ed25519.PublicKey))
	return fmt.Sprintf("drill-%x", digest[:16])
}

func drillPrivateDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode().Perm() != 0700 {
		return errors.New("use a private 0700 directory on the Linux provisioning host")
	}
	return nil
}

func generateDrillKey(dir string) error {
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	if err := drillPrivateDir(dir); err != nil {
		_ = os.Remove(dir)
		return err
	}
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	_, public, err := identity.NewChaosSigner(drillKID(key), key)
	if err != nil {
		return err
	}
	seed := pem.EncodeToMemory(&pem.Block{Type: drillSeedPEM, Bytes: key.Seed()})
	path := filepath.Join(dir, "drill.seed.pem")
	if err := writeDrillFile(path, seed, 0600); err != nil {
		return err
	}
	if err := writeDrillFile(filepath.Join(dir, "drill.jwks.json"), append(public, '\n'), 0644); err != nil {
		return errors.Join(err, os.Remove(path))
	}
	return nil
}

func writeDrillFile(path string, data []byte, mode os.FileMode) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	_, werr := f.Write(data)
	if werr == nil {
		werr = f.Sync()
	}
	if err := errors.Join(werr, f.Close()); err != nil {
		return errors.Join(err, os.Remove(path))
	}
	return nil
}

func readDrillSeed(path string) (ed25519.PrivateKey, error) {
	if err := drillPrivateDir(filepath.Dir(path)); err != nil {
		return nil, err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || info.Size() > 1024 {
		return nil, errors.New("drill key must be a regular 0600 private seed file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	actual, err := f.Stat()
	if err != nil || !os.SameFile(actual, info) {
		return nil, errors.New("drill key changed")
	}
	data, err := io.ReadAll(io.LimitReader(f, 1025))
	if err != nil {
		return nil, err
	}
	block, tail := pem.Decode(data)
	if len(data) > 1024 || block == nil || block.Type != drillSeedPEM || len(block.Headers) != 0 || len(bytes.TrimSpace(tail)) != 0 || len(block.Bytes) != ed25519.SeedSize {
		return nil, errors.New("invalid dedicated drill key")
	}
	return ed25519.NewKeyFromSeed(block.Bytes), nil
}
