package compliance

import (
	"crypto/tls"
	"testing"

	"github.com/lamp-agent/lampos/api/s3"
	"github.com/redis/go-redis/v9"
)

func TestStorageBindingCanonicalIdentity(t *testing.T) {
	cfg := s3.Config{Endpoint: "https://OBJECTS.example:443/Path/", Bucket: "storage", AccessKey: "old", SecretKey: "secret"}
	cache := redis.Options{Addr: "CACHE.example:6379", DB: 2, Password: "old"}
	expected, err := NewStorageBinding(cfg, &cache)
	if err != nil {
		t.Fatal(err)
	}
	uploads, err := ObjectFingerprint(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Endpoint = "https://objects.example/Path"
	cfg.Region = "us-east-1"
	cfg.AccessKey, cfg.SecretKey, cfg.SessionToken = "fresh", "rotated", "new"
	cache.Addr, cache.Network, cache.Username, cache.Password = "cache.example:6379", "tcp", "rotated", "new"
	if same, err := NewStorageBinding(cfg, &cache); err != nil || same != expected {
		t.Fatal("normalization or credential rotation changed the storage identity", err)
	}
	if same, err := ObjectFingerprint(cfg); err != nil || same != uploads {
		t.Fatal("credential rotation changed the upload location", err)
	}
	for name, edit := range map[string]func(*s3.Config, *redis.Options){
		"host":   func(c *s3.Config, _ *redis.Options) { c.Endpoint = "https://other.example/Path" },
		"prefix": func(c *s3.Config, _ *redis.Options) { c.Endpoint = "https://objects.example/path" },
		"region": func(c *s3.Config, _ *redis.Options) { c.Region = "eu-west-1" },
		"bucket": func(c *s3.Config, _ *redis.Options) { c.Bucket = "other" },
		"cache":  func(_ *s3.Config, o *redis.Options) { o.Addr = "other.example:6379" },
		"db":     func(_ *s3.Config, o *redis.Options) { o.DB++ },
		"tls":    func(_ *s3.Config, o *redis.Options) { o.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12} },
	} {
		c, o := cfg, cache
		edit(&c, &o)
		if got, err := NewStorageBinding(c, &o); err != nil || got == expected {
			t.Errorf("%s did not identify a different cell: %v", name, err)
		}
		if got, err := ObjectFingerprint(c); err != nil || (got == uploads) != (c == cfg) {
			t.Errorf("%s did not isolate the object plane: %v", name, err)
		}
	}
}
