package chwriter

import (
	"errors"
	"strings"

	"github.com/ClickHouse/clickhouse-go/v2"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/flush"
)

// ClickHouse error codes that depend on the rows being inserted.
const (
	codeValueOutOfRange    = 321
	codeViolatedConstraint = 469
	codeTooManyParts       = 252 // also used for too many partitions in one block
)

// classify marks errors that retrying the same rows cannot fix. It is an allow
// list: an unrecognized error stalls the partition, which loses nothing, while a
// wrong rejection could move the whole topic to the dead-letter topic.
func classify(err error) error {
	var e *clickhouse.Exception
	if !errors.As(err, &e) {
		return err
	}
	switch {
	case e.Code == codeValueOutOfRange,
		e.Code == codeViolatedConstraint,
		e.Code == codeTooManyParts && strings.Contains(e.Message, "Too many partitions"):
		return flush.Rejected(err)
	}
	return err
}
