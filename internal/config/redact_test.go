package config

import (
	"strings"
	"testing"
)

// A configuration error is printed on stderr and ends up in the service log.
func TestLoad_InvalidSinkURLIsNotEchoed(t *testing.T) {
	for _, v := range []string{
		"ftp://user:s3cr3t@backend/in",
		"user:s3cr3t@backend/in",
		"http://backend:port/in?token=s3cr3t",
	} {
		_, err := Load(nil, env(map[string]string{"SINK_URL": v}))
		if err == nil || !strings.Contains(err.Error(), "SINK_URL") {
			t.Fatalf("%s: want an error naming SINK_URL, got %v", v, err)
		}
		if strings.Contains(err.Error(), "s3cr3t") {
			t.Errorf("the error leaks the credential: %v", err)
		}
	}
}

// A header name with a typo never matches a request: every webhook would get
// 401, or the rate limit would key on the proxy, with nothing in the log.
func TestLoad_InvalidHeaderNamesAreRefused(t *testing.T) {
	for _, name := range []string{"WEBHOOK_SIGNATURE_HEADER", "WEBHOOK_TIMESTAMP_HEADER", "PROXY_HEADER"} {
		_, err := Load(nil, env(map[string]string{
			"WEBHOOK_SECRET": "x", "TRUSTED_PROXIES": "10.0.0.1", name: "X-Name: ",
		}))
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: want an error naming it, got %v", name, err)
		}
	}
}
