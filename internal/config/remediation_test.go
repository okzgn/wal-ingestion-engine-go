package config

import (
	"net/http"
	"strings"
	"testing"
)

func TestValidate_RemediationContracts(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
		want string
	}{
		{"batch must fit the terminator", map[string]string{"MAX_BATCH_BYTES": "1048576"}, "MAX_MESSAGE_SIZE+1"},
		{"batch ceiling", map[string]string{"MAX_BATCH_BYTES": "65MiB"}, "must not exceed"},
		{"body memory covers both buffers", map[string]string{"MAX_BODY_MEMORY": "2MiB"}, "2*MAX_MESSAGE_SIZE+1"},
		{"host is reserved", map[string]string{"SINK_URL": "https://sink.example/e", "SINK_HEADERS": "Host: evil"}, "Host"},
		{"control byte in value", map[string]string{"SINK_URL": "https://sink.example/e", "SINK_HEADERS": "X-Test: a\x7fb"}, "SINK_HEADERS"},
		{"control byte in authorization", map[string]string{"SINK_URL": "https://sink.example/e", "SINK_AUTHORIZATION": "Bearer a\rb"}, "SINK_AUTHORIZATION"},
		{"probe needs a sink", map[string]string{"SINK_PROBE_URL": "http://sink.example/health"}, "requires SINK_URL"},
		{"probe must share origin", map[string]string{"SINK_URL": "https://sink.example/e", "SINK_PROBE_URL": "https://other.example/health"}, "same scheme"},
		{"probe default ports match", map[string]string{"SINK_URL": "https://sink.example/e", "SINK_PROBE_URL": "https://sink.example:443/health"}, ""},
	}
	for _, tc := range cases {
		_, err := Load(nil, env(tc.env))
		if tc.want == "" {
			if err != nil {
				t.Errorf("%s: unexpected error %v", tc.name, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error %v should mention %q", tc.name, err, tc.want)
		}
	}
}

func TestValidate_ProgrammaticHeaders(t *testing.T) {
	c := &Config{
		ListenAddr: ":8080", DataDir: "data", Endpoint: "/webhook",
		MaxMessageSize: 1024, MaxFileSize: 1024, RotationInterval: 1,
		MaxBatchSize: 1, MaxBatchBytes: 1025, QueueSize: 1,
		MaxInflightBytes: 2048, MaxBacklogBytes: 0, MaxBodyMemory: 0,
		Workers: 1, SinkConcurrency: 1, CheckpointInterval: 1,
		SinkTimeout: 1, SinkMaxAttempts: 1, SinkBackoffBase: 1, SinkBackoffMax: 1,
		FileRetryBase: 1, FileRetryMax: 1,
		WebhookTolerance: 1, AckTimeout: 1, WriteTimeout: 2,
		ReadTimeout: 1, IdleTimeout: 1, MaxConnections: 1, ShutdownTimeout: 1,
		LogLevel: "info", LogFormat: "text",
		SinkHeaders: http.Header{"X-Test": {"a\nb"}},
	}
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "SINK_HEADERS") {
		t.Fatalf("directly built headers must be validated, got %v", err)
	}
	c.SinkHeaders = http.Header{"Idempotency-Key": {"x"}}
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "Idempotency-Key") {
		t.Fatalf("reserved header must be rejected, got %v", err)
	}
	c.SinkHeaders = nil
	c.SinkAuthorization = "Bearer a\nb"
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "SINK_AUTHORIZATION") {
		t.Fatalf("an invalid authorization value must be rejected, got %v", err)
	}
	if strings.Contains(errString(c.Validate()), "a\nb") {
		t.Fatal("the error must not expose the authorization value")
	}
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
