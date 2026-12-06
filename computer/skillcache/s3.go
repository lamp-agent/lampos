package skillcache

import (
	"context"
	"io"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/s3"
	"github.com/lamp-agent/lampos/api/skillbundle"
)

type S3Source struct{ Client *s3.Client }

func (s S3Source) OpenBundle(ctx context.Context, digest string) (io.ReadCloser, error) {
	key, err := skillbundle.ObjectKey(digest)
	if err != nil || s.Client == nil {
		return nil, api.ErrInvalid
	}
	return s.Client.OpenBoundedStream(ctx, key, skillbundle.MaxCompressed)
}
