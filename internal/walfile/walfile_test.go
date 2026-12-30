package walfile

import (
	"testing"
	"time"
)

func TestTimeOf(t *testing.T) {
	when := time.Unix(1_700_000_000, 123)
	for _, name := range []string{
		NewName(when, 7, 4242),
		"ingest_4242_1700000000000000123.list", // v1
	} {
		if got, ok := TimeOf(name); !ok || !got.Equal(when) {
			t.Errorf("TimeOf(%q) = %v, %v; want %v", name, got, ok, when)
		}
	}
	for _, name := range []string{
		"", "notes.txt", "ingest_", "ingest_.list", "v1-file.list", "ingest_1.list", "ingest_1_2",
		"ingest_a_b_c.list", "ingest_abc_1_1.list", "ingest_1_2_x.list", "ingest_1__3.list", "ingest_1_2_3_4.list",
		"ingest_1_+2.list", "ingest_-1_2_3.list", "ingest_1_9999999999999999999999.list", "ingest_9223372036854775808_1_1.list",
	} {
		if got, ok := TimeOf(name); ok {
			t.Errorf("TimeOf(%q) = %v, but it is not the name of a WAL file", name, got)
		}
	}
}

func TestNewName_SortsByDate(t *testing.T) {
	early, late := NewName(time.Unix(10, 0), 1, 99999), NewName(time.Unix(1000, 0), 1, 1)
	if early >= late {
		t.Fatalf("%q should sort before %q", early, late)
	}
}

func TestGCName(t *testing.T) {
	if got := GCName("ingest_1_2_3.list"); got != "ingest_1_2_3.list.gc" {
		t.Fatal(got)
	}
}
