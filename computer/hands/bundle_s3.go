package hands

import (
	"context"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/computer/skillcache"
	"io"
)

// NewS3BundleSource opens the same immutable objects as a cluster NodeAgent.
func NewS3BundleSource(endpoint, bucket, region, access, secret, token string) (BundleSource, error) {
	c, err := s3.New(s3.Config{Endpoint: endpoint, Bucket: bucket, Region: region, AccessKey: access, SecretKey: secret, SessionToken: token})
	if err != nil {
		return nil, err
	}
	return skillcache.S3Source{Client: c}, nil
}

func NewDirectoryBundleSource(path string) (BundleSource, error) {
	return skillbundle.NewDirectory(path)
}

type BundleCache struct{ cache *skillcache.Cache }

// NewBundleCache shares a verified download across standalone containers.
// The controller must hold the Docker host lock until Close returns.
func NewBundleCache(dir string, capacity int64, source BundleSource) (*BundleCache, error) {
	cache, err := skillcache.New(dir, capacity, source)
	if err != nil {
		return nil, err
	}
	return &BundleCache{cache: cache}, nil
}

func (s *BundleCache) OpenBundle(ctx context.Context, digest string) (io.ReadCloser, error) {
	return s.cache.Open(ctx, digest)
}

func (s *BundleCache) Close() { s.cache.Close() }
