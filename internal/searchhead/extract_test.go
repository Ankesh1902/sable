package searchhead

import (
	"strings"
	"testing"

	"github.com/sable-oss/sable/internal/spl"
)

func TestReferencedFieldsSkipsMetadata(t *testing.T) {
	plan, err := spl.Compile(`index=main status>=500 user=alice | stats sum(duration_ms) by host | sort - host`)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	want := referencedFields(plan)
	for _, f := range []string{"status", "user", "duration_ms"} {
		if !want[f] {
			t.Fatalf("field %q was not collected: %v", f, want)
		}
	}
	for _, m := range []string{"host", "_raw", "bucket_id"} {
		if want[m] {
			t.Fatalf("metadata field %q was collected; it never needs extraction", m)
		}
	}
}

func TestExtractFieldsOnlyPullsRequestedNames(t *testing.T) {
	raw := `GET /api/orders status=500 duration_ms=317 user=alice bytes_sent=812`
	fields := map[string]string{"_raw": raw}
	want := map[string]bool{"status": true, "user": true, "duration_ms": true}
	extractFields(raw, want, fields)

	if fields["status"] != "500" {
		t.Fatalf("status = %q, want 500", fields["status"])
	}
	if fields["user"] != "alice" {
		t.Fatalf("user = %q, want alice", fields["user"])
	}
	if fields["duration_ms"] != "317" {
		t.Fatalf("duration_ms = %q, want 317", fields["duration_ms"])
	}
	// A field nobody asked for stays out of the row.
	if _, ok := fields["bytes_sent"]; ok {
		t.Fatal("extracted a field the query did not reference")
	}
}

func TestExtractFieldsHandlesQuotedAndAdjacentValues(t *testing.T) {
	raw := `msg="connection reset by peer" status=503`
	fields := map[string]string{}
	extractFields(raw, map[string]bool{"msg": true, "status": true}, fields)
	if fields["msg"] != "connection reset by peer" {
		t.Fatalf("msg = %q, want the quoted value intact", fields["msg"])
	}
	if fields["status"] != "503" {
		t.Fatalf("status = %q, want 503", fields["status"])
	}
}

func TestExtractFieldsStopsAtCommaAndBrace(t *testing.T) {
	raw := `{"level":"error","code":42,"user":"bob"}`
	fields := map[string]string{}
	extractFields(raw, map[string]bool{"code": true, "user": true, "level": true}, fields)
	if fields["code"] != "42" {
		t.Fatalf("code = %q, want 42", fields["code"])
	}
	if fields["user"] != "bob" {
		t.Fatalf("user = %q, want bob", fields["user"])
	}
	if fields["level"] != "error" {
		t.Fatalf("level = %q, want error", fields["level"])
	}
}

func TestExtractFieldsIgnoresEmptyRequest(t *testing.T) {
	fields := map[string]string{}
	extractFields("a=1", nil, fields)
	if len(fields) != 0 {
		t.Fatalf("extracted fields with no request: %v", fields)
	}
}

func TestExtractAllFindsEveryFieldForDiscovery(t *testing.T) {
	got := ExtractAll(`GET /item status=500 duration_ms=317 user=alice msg="connection reset"`)
	want := map[string]string{
		"status": "500", "duration_ms": "317", "user": "alice", "msg": "connection reset",
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("%s = %q, want %q (all: %v)", k, got[k], v, got)
		}
	}
}

func TestExtractAllHandlesJSON(t *testing.T) {
	got := ExtractAll(`{"level":"error","code":42,"user":"bob","nested":{"a":1},"ok":true}`)
	if got["level"] != "error" || got["code"] != "42" || got["user"] != "bob" {
		t.Fatalf("json extraction missed a field: %v", got)
	}
	if _, exists := got["a"]; exists {
		t.Fatalf("nested keys should not be flattened: %v", got)
	}
	if got["ok"] != "true" {
		t.Fatalf("bare scalar = %q, want true", got["ok"])
	}
}

func TestExtractAllIsBoundedOnAwkwardInput(t *testing.T) {
	for _, s := range []string{"", "=", "{", `{"a`, `{"a":`, "\"\"", strings.Repeat("a=b ", 2000)} {
		_ = ExtractAll(s)
	}
}
