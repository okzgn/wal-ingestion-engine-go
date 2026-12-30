package sink

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Many destinations take their token in the path or in the query string. Delivery errors are
// logged on every retry and stored in failed/*.bad, so they must not carry it.
func TestHTTP_ErrorsDoNotLeakTheURL(t *testing.T) {
	const secret = "s3cr3t-token"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "https://user:"+secret+"@elsewhere.example"+r.URL.RequestURI())
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	live := srv.URL
	defer srv.Close()
	gone := httptest.NewServer(http.NotFoundHandler())
	dead := gone.URL
	gone.Close()

	for name, base := range map[string]string{"redirect": live, "network error": dead} {
		h := NewHTTP(HTTPConfig{URL: base + "/hook/" + secret + "?token=" + secret, ProbeURL: base + "/up/" + secret, Timeout: 5 * time.Second})
		for op, err := range map[string]error{
			"deliver": h.Deliver(context.Background(), "f:1", []byte(`{}`)),
			"probe":   h.Probe(context.Background()),
		} {
			if err == nil {
				t.Fatalf("%s/%s: want an error", name, op)
			}
			if strings.Contains(err.Error(), secret) {
				t.Errorf("%s/%s leaks the secret: %v", name, op, err)
			}
		}
	}
}
