//go:build component

package storage

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestDeliveryFixtureOriginGuard(t *testing.T) {
	t.Parallel()
	const endpoint = "http://127.0.0.1:9000"
	for _, target := range []string{
		"http://127.0.0.1:9000/media/preview.webp",
		"http://127.0.0.1:9000/media/object?X-Amz-Expires=10",
	} {
		if checked, err := checkedDeliveryURL(endpoint, target); err != nil || checked != target {
			t.Error("selected origin rejected", err)
		}
	}
	for _, target := range []string{
		"http://169.254.169.254/latest/meta-data/",
		"http://127.0.0.1:9001/media/object",
		"https://127.0.0.1:9000/media/object",
		"http://user@127.0.0.1:9000/media/object",
		"http://127.0.0.1:9000/media/object#fragment",
		"/media/object", "//127.0.0.1:9000/media/object", "file:///etc/passwd", "%",
	} {
		if _, err := checkedDeliveryURL(endpoint, target); err == nil {
			t.Error("unsafe fixture URL accepted")
		}
	}
	if _, err := checkedDeliveryURL("http://user@127.0.0.1:9000", endpoint); err == nil {
		t.Error("endpoint user info accepted")
	}
}

func TestDeliveryFixtureDoesNotFollowRedirect(t *testing.T) {
	t.Parallel()
	var contacted atomic.Bool
	outside := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		contacted.Store(true)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer outside.Close()
	selected := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, outside.URL, http.StatusFound)
	}))
	defer selected.Close()
	status, _ := deliveryGet(t, selected.URL, selected.URL+"/media/object")
	if status != http.StatusFound || contacted.Load() {
		t.Error("fixture followed a redirect outside its selected origin", status)
	}
}
