# Alert runbooks

Commands assume `kubectl -n gbj`.

## GbjBatchRejected

ClickHouse refused rows. The batch is in `cache.events.dlq` and expires after its retention.

1. Find the cause: `kubectl logs deploy/ingester | grep rejected`.
2. Fix it (schema constraint, bad producer).
3. Dry run the replay: set `replay.enabled=true` on the ingester chart, then read `kubectl logs job/dlq-replay-1`.
4. If the output is right, set `replay.apply=true` and a new `replay.runId`.

Before applying: if the ingester restarted around the time of the rejection, the batch may have been inserted afterwards. Check counts for that period, or they can double.

## GbjFlushFailing

Inserts or commits are retrying, so data is safe in Kafka until retention expires. Read the error in the ingester log. A missing table means the migration Job did not run. An error caused by particular rows that is not yet on the rejection list stalls one partition: see `internal/chwriter/classify.go`.

## GbjConsumerLagHigh

Check flush errors and duration first. If inserts are healthy, add ingester replicas, up to the 12 partitions.

## GbjIngesterDown

`kubectl get pods -l app.kubernetes.io/name=ingester`, then `kubectl describe` and `logs --previous`.

## GbjCollectorDroppingData

Events are being lost now. Check that Kafka is ready (`kubectl get kafka,kafkatopic`) and whether the queue volume is full (`kubectl logs sts/otel-collector`).

## GbjCollectorQueueFilling

Kafka is not accepting writes fast enough. Check `kubectl get kafka,kafkatopic` and broker disk. Once the queue is full, events are refused and lost.

## GbjDeadLetterSpike

`SELECT reason, count() FROM telemetry.dead_letter_events WHERE received > now() - INTERVAL 1 HOUR GROUP BY reason`

## GbjErrorBudgetFastBurn

Loss is from rejections or the Collector. Follow whichever of the two alerts above is firing.

## GbjErrorBudgetSlowBurn

As above, at a lower rate. Look for a recurring cause on the SLO dashboard.
