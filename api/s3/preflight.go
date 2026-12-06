package s3

import (
	"context"
	"net/http"
)

// HeadBucket checks the configured bucket and signing credentials without
// listing object names or allocating a tenant object.
func (c *Client) HeadBucket(ctx context.Context) error {
	target := c.endpoint.JoinPath(c.config.Bucket)
	response, err := c.request(ctx, c.http, http.MethodHead, target, "", "", http.NoBody, 0, shaHex(nil))
	if err != nil {
		return err
	}
	return response.Body.Close()
}
