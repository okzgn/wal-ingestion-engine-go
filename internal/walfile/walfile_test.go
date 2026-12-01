package walfile

import (
	"testing"
	"time"
)

func TestParse_V1AndV2(t *testing.T) {
	when := time.Unix(1_700_000_000, 123)
	v2 := NewName(when, 7, 4242)
	info, ok := Parse(v2)
	if !ok || info.Version != 2 || !info.Time.Equal(when) || info.Seq != 7 || info.PID != 4242 {
		t.Fatalf("v2 %s = %+v, %v", v2, info, ok)
	}
	v1 := "ingest_4242_1700000000000000123.list"
	info, ok = Parse(v1)
	if !ok || info.Version != 1 || !info.Time.Equal(when) || info.PID != 4242 {
		t.Fatalf("v1 %s = %+v, %v", v1, info, ok)
	}
	for _, name := range []string{"", "notes.txt", "ingest_", "ingest_a_b_c.list", "ingest_1_2_3_4.list", "ingest_1_9999999999999999999999.list"} {
		if _, ok := Parse(name); ok {
			t.Errorf("%q should not parse", name)
		}
	}
	if GCName("ingest_1_2_3.list") != "ingest_1_2_3.list.gc" {
		t.Fatal("cleanup name")
	}
}
