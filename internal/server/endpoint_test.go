package server

import (
	"net/http"
	"strings"
	"testing"
)

// ENDPOINT is a route of the router: "*" and ":name" are wildcards, and a path
// that needs encoding is written the way it travels.
func TestEndpoint_Patterns(t *testing.T) {
	for _, tc := range []struct {
		endpoint, path string
		want           int
	}{
		{"/webhook", "/webhook", 200},
		{"/webhook", "/webhook/", 200},
		{"/webhook", "/webhook?source=a", 200},
		{"/webhook", "/webhook/more", 404},
		{"/hooks/*", "/hooks/github", 200},
		{"/hooks/*", "/hooks/a/b", 200},
		{"/hooks/*", "/other", 404},
		{"/hooks/:source", "/hooks/github", 200},
		{"/hooks/:source", "/hooks/a/b", 404},
		{"/se%C3%B1al", "/se%C3%B1al", 200},
	} {
		s := newServer(t, &fakeAppender{}, func(c *Config) { c.Endpoint = tc.endpoint })
		req, err := http.NewRequest(http.MethodPost, "http://ingest.test"+tc.path, strings.NewReader("{}"))
		if err != nil {
			t.Fatal(err)
		}
		if resp := request(t, s, req); resp.StatusCode != tc.want {
			t.Errorf("ENDPOINT=%s, POST %s: %d, want %d", tc.endpoint, tc.path, resp.StatusCode, tc.want)
		}
	}
}
