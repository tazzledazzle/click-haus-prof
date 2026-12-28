// Package otlp maps events to and from OTLP logs, the wire and Kafka format.
package otlp

import (
	"errors"
	"math"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/event"
)

const (
	keyTenant     = "tenant.id"
	keyInvocation = "bazel.invocation_id"
	keyInstance   = "bazel.instance"
	keyRepo       = "vcs.repo"
	keyRequest    = "request_id"
	keyMnemonic   = "mnemonic"
	keyMethod     = "method"
	keyOutcome    = "outcome"
	keyBlobSize   = "blob_size"
	keyLatency    = "latency_ms"
	keyQueue      = "queue_ms"
)

// Logs groups events by resource, preserving order within each group.
func Logs(events []event.Event) plog.Logs {
	type resource struct{ tenant, invocation, instance, repo string }
	logs := plog.NewLogs()
	groups := map[resource]plog.LogRecordSlice{}
	for _, e := range events {
		k := resource{e.Tenant, e.InvocationID, e.Instance, e.Repo}
		records, ok := groups[k]
		if !ok {
			rl := logs.ResourceLogs().AppendEmpty()
			a := rl.Resource().Attributes()
			a.PutStr(keyTenant, e.Tenant)
			a.PutStr(keyInvocation, e.InvocationID)
			a.PutStr(keyInstance, e.Instance)
			a.PutStr(keyRepo, e.Repo)
			records = rl.ScopeLogs().AppendEmpty().LogRecords()
			groups[k] = records
		}
		r := records.AppendEmpty()
		r.SetTimestamp(pcommon.NewTimestampFromTime(e.TS))
		a := r.Attributes()
		a.PutInt(keyRequest, int64(e.RequestID))
		a.PutStr(keyMnemonic, e.Mnemonic)
		a.PutStr(keyMethod, e.Method)
		a.PutStr(keyOutcome, e.Outcome)
		a.PutInt(keyBlobSize, int64(e.BlobSize))
		a.PutInt(keyLatency, int64(e.LatencyMS))
		if e.QueueMS != nil {
			a.PutInt(keyQueue, int64(*e.QueueMS))
		}
	}
	return logs
}

// Encode produces an ExportLogsServiceRequest, the Collector's otlp_proto encoding.
func Encode(events []event.Event) ([]byte, error) {
	return (&plog.ProtoMarshaler{}).MarshalLogs(Logs(events))
}

// Decode reads an otlp_proto payload. A payload with no log records is an
// error, because arbitrary bytes can parse as an empty message.
func Decode(data []byte) ([]event.Event, error) {
	logs, err := (&plog.ProtoUnmarshaler{}).UnmarshalLogs(data)
	if err != nil {
		return nil, err
	}
	if logs.LogRecordCount() == 0 {
		return nil, errors.New("payload has no log records")
	}
	out := make([]event.Event, 0, logs.LogRecordCount())
	for _, rl := range logs.ResourceLogs().All() {
		res := rl.Resource().Attributes()
		for _, sl := range rl.ScopeLogs().All() {
			for _, r := range sl.LogRecords().All() {
				a := r.Attributes()
				e := event.Event{
					Tenant: str(res, keyTenant), InvocationID: str(res, keyInvocation),
					Instance: str(res, keyInstance), Repo: str(res, keyRepo),
					RequestID: uint64(num(a, keyRequest, math.MaxInt64)), Mnemonic: str(a, keyMnemonic),
					Method: str(a, keyMethod), Outcome: str(a, keyOutcome),
					BlobSize:  uint64(num(a, keyBlobSize, math.MaxInt64)),
					LatencyMS: uint32(num(a, keyLatency, math.MaxUint32)),
				}
				if r.Timestamp() != 0 {
					e.TS = time.Unix(0, int64(r.Timestamp())).UTC()
				}
				if _, ok := a.Get(keyQueue); ok {
					q := uint32(num(a, keyQueue, math.MaxUint32))
					e.QueueMS = &q
				}
				out = append(out, e)
			}
		}
	}
	return out, nil
}

func str(m pcommon.Map, key string) string {
	v, ok := m.Get(key)
	if !ok {
		return ""
	}
	return v.Str()
}

// num returns an integer attribute limited to [0, limit].
func num(m pcommon.Map, key string, limit int64) int64 {
	v, ok := m.Get(key)
	if !ok {
		return 0
	}
	return max(0, min(v.Int(), limit))
}
