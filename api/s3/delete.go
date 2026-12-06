package s3

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"strings"
)

const versionsPerPage = 100

type objectVersion struct {
	Key string
	ID  string `xml:"VersionId"`
}

type versionPage struct {
	XMLName     xml.Name `xml:"ListVersionsResult"`
	Name        string
	Prefix      string
	IsTruncated *bool
	Versions    []objectVersion              `xml:"Version"`
	Markers     []objectVersion              `xml:"DeleteMarker"`
	Other       []struct{ XMLName xml.Name } `xml:",any"`
}

var errVersionList = errors.New("invalid S3 object version listing")

// DeletePrefix permanently removes the frozen contents of a directory prefix,
// including null versions and delete markers. A writer must use a distinct
// prefix for the next disk generation before this operation starts.
func (c *Client) DeletePrefix(ctx context.Context, prefix string) error {
	parent, ok := strings.CutSuffix(prefix, "/")
	if !ok {
		return errors.New("S3 deletion requires a directory prefix")
	}
	if _, err := c.objectURL(parent); err != nil {
		return err
	}
	bucket := *c.endpoint
	bucket.Path = strings.TrimRight(bucket.Path, "/") + "/" + c.config.Bucket
	bucket.RawPath = uriEncode(bucket.Path, true)
	bucket.RawQuery = "max-keys=100&prefix=" + uriEncode(prefix, false) + "&versions="
	var previous map[objectVersion]bool
	for {
		// Start from the first page after each deletion. Continuation markers
		// could themselves designate a deleted version. Relisting also verifies
		// absence after a lost response or concurrent cleanup attempt.
		resp, err := c.request(ctx, c.http, http.MethodGet, &bucket, "", "", nil, 0, shaHex(nil))
		if err != nil {
			return err
		}
		data, err := readBounded(resp.Body, 1<<20)
		resp.Body.Close()
		if err != nil {
			return err
		}
		items, err := c.decodeVersions(data, prefix)
		if err != nil {
			return err
		}
		if len(items) == 0 {
			return nil
		}
		seen := make(map[objectVersion]bool, len(items))
		for _, v := range items {
			if previous[v] || seen[v] {
				return errors.New("S3 version purge made no progress")
			}
			seen[v] = true
		}
		for _, v := range items {
			u, _ := c.objectURL(v.Key) // validated the entire page before deleting
			u.RawQuery = "versionId=" + uriEncode(v.ID, false)
			resp, err := c.request(ctx, c.http, http.MethodDelete, u, "", "", nil, 0, shaHex(nil))
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			if err := resp.Body.Close(); err != nil {
				return err
			}
		}
		previous = seen
	}
}

func (c *Client) decodeVersions(data []byte, prefix string) ([]objectVersion, error) {
	var page versionPage
	d := xml.NewDecoder(bytes.NewReader(data))
	if err := d.Decode(&page); err != nil || page.Name != c.config.Bucket || page.Prefix != prefix || page.IsTruncated == nil {
		return nil, errVersionList
	}
	for {
		token, err := d.Token()
		if err == io.EOF {
			break
		}
		text, ok := token.(xml.CharData)
		if err != nil || !ok || len(bytes.TrimSpace(text)) != 0 {
			return nil, errVersionList
		}
	}
	for _, extra := range page.Other {
		switch extra.XMLName.Local {
		case "KeyMarker", "VersionIdMarker", "NextKeyMarker", "NextVersionIdMarker", "MaxKeys", "Delimiter":
		default:
			return nil, errVersionList
		}
	}
	items := append(page.Versions, page.Markers...)
	if len(items) > versionsPerPage || (len(items) == 0 && *page.IsTruncated) {
		return nil, errVersionList
	}
	for _, v := range items {
		if !strings.HasPrefix(v.Key, prefix) || v.ID == "" || len(v.ID) > 1024 || strings.ContainsAny(v.ID, "\r\n\x00") {
			return nil, errVersionList
		}
		if _, err := c.objectURL(v.Key); err != nil {
			return nil, errVersionList
		}
	}
	return items, nil
}
