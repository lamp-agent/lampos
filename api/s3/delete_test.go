package s3

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const testPrefix = "tenants/alice/"

func versionListing(items string, more bool) string {
	return fmt.Sprintf("<ListVersionsResult><Name>examplebucket</Name><Prefix>%s</Prefix><IsTruncated>%t</IsTruncated>%s</ListVersionsResult>", testPrefix, more, items)
}

func TestDeletePrefixRemovesVersionsAndRetriesUncertainDeletion(t *testing.T) {
	versions := []string{"first/v+ =", "null", "history", "marker"}
	kind := []string{"Version", "Version", "Version", "DeleteMarker"}
	lists := 0
	loseReply := true
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Authorization"), algorithm+" ") {
			t.Error("missing SigV4")
		}
		switch r.Method {
		case http.MethodGet:
			lists++
			if r.URL.Path != "/base/examplebucket" || r.URL.Query().Get("prefix") != testPrefix || !r.URL.Query().Has("versions") || r.URL.Query().Get("max-keys") != "100" {
				t.Error("invalid version listing")
			}
			items := ""
			for i, v := range versions[:min(len(versions), 2)] {
				items += fmt.Sprintf("<%s><Key>%sobject</Key><VersionId>%s</VersionId></%s>", kind[i], testPrefix, v, kind[i])
			}
			io.WriteString(w, versionListing(items, len(versions) > 2))
		case http.MethodDelete:
			if len(versions) == 0 || r.URL.Path != "/base/examplebucket/"+testPrefix+"object" || r.URL.Query().Get("versionId") != versions[0] || strings.Contains(r.URL.RawQuery, "+") {
				t.Error("unexpected version-specific deletion")
				w.WriteHeader(400)
				return
			}
			versions, kind = versions[1:], kind[1:]
			if loseReply {
				loseReply = false
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer server.Close()
	c := fixture(t, server.URL+"/base")
	if err := c.DeletePrefix(t.Context(), testPrefix); err == nil {
		t.Fatal("ignored unacknowledged deletion")
	}
	if err := c.DeletePrefix(t.Context(), testPrefix); err != nil {
		t.Fatal(err)
	}
	if err := c.DeletePrefix(t.Context(), testPrefix); err != nil || len(versions) != 0 || lists != 5 {
		t.Fatal("repeat purge", err, versions, lists)
	}
}

func TestDeletePrefixRejectsMalformedOrForeignListingBeforeDeletion(t *testing.T) {
	good := "<Version><Key>" + testPrefix + "ok</Key><VersionId>null</VersionId></Version>"
	for _, xml := range []string{
		versionListing(good+"<DeleteMarker><Key>tenants/alice-other/x</Key><VersionId>v</VersionId></DeleteMarker>", false),
		versionListing(good+"<Version><Key>"+testPrefix+"x</Key></Version>", false),
		versionListing(good+good, false), versionListing("", true),
		versionListing("<Contents><Key>bad</Key></Contents>", false),
		versionListing("", false) + "<another/>", strings.Repeat(" ", (1<<20)+1),
		"<ListVersionsResult/>", "<ListBucketResult/>",
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				t.Error("issued deletion for invalid listing")
			}
			io.WriteString(w, xml)
		}))
		c := fixture(t, server.URL)
		if err := c.DeletePrefix(t.Context(), testPrefix); err == nil {
			t.Error("accepted invalid version listing")
		}
		server.Close()
	}
	for _, p := range []string{"", "/", "tenants/alice", "../bad/", "tenants//alice/"} {
		if err := fixture(t, "http://example.invalid").DeletePrefix(t.Context(), p); err == nil {
			t.Error("accepted prefix", p)
		}
	}
}
