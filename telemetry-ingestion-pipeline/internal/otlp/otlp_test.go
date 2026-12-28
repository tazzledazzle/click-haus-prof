package otlp

import (
	"reflect"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
)

func TestRoundTrip(t *testing.T) {
	queue := uint32(7)
	a := event.Event{
		TS: time.Date(2026, 1, 1, 10, 0, 0, 5000, time.UTC), Tenant: "acme",
		InvocationID: "3f2b8c1e-9d4a-4f6b-8a2e-1c5d7e9f0a1b", RequestID: 1, Instance: "ci", Repo: "mono",
		Mnemonic: "Javac", Method: event.MethodExecute, Outcome: event.OutcomeExecuted,
		BlobSize: 4096, LatencyMS: 12, QueueMS: &queue,
	}
	b := a
	b.RequestID, b.QueueMS = 2, nil // same resource, unreported queue time
	c := a
	c.Tenant, c.RequestID = "globex", 3 // different resource

	in := []event.Event{a, b, c}
	data, err := Encode(in)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(data)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, in) {
		t.Fatalf("got  %+v\nwant %+v", got, in)
	}
}

func TestDecodeRejectsPayloadsWithoutLogRecords(t *testing.T) {
	empty, err := (&plog.ProtoMarshaler{}).MarshalLogs(plog.NewLogs())
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{"junk": []byte("junk"), "nil": nil, "no records": empty} {
		if _, err := Decode(data); err == nil {
			t.Errorf("%s: decoded without error", name)
		}
	}
}
