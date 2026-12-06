package preview

import "testing"

func TestPreviewOriginConfiguration(t *testing.T) {
	for _, s := range []string{"https://preview.site.test", "http://preview.localhost:8123", "https://preview.site.test:443"} {
		u, e := ParseBase(s)
		if e != nil {
			t.Fatal(s, e)
		}
		if u.Port() == "443" {
			t.Fatal("default port must match browser origin")
		}
	}
	for _, s := range []string{"https://site.test", "http://preview.site.test", "https://user@preview.site.test", "https://*.preview.site.test", "https://preview.site.test/path", "http://preview.localhost:00080", "https://preview.site.test?q=1", "https://preview.site.test#fragment", "https://preview.site.test."} {
		if _, e := ParseBase(s); e == nil {
			t.Errorf("accepted invalid preview base %q", s)
		}
	}
}
