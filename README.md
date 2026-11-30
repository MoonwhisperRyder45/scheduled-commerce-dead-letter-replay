# Replay failed commerce jobs on a fixed schedule

```bash
export INFRAI_API_KEY=your_key
export PUBLIC_URL=https://orders.example.com
./run-local.sh
```

This single Go binary uses Infrai with one key to connect a scheduled replay trigger to a dead-letter queue. The boundary stays plain HTTP, so the worker has no SDK dependency.

Register the five-minute replay schedule once:

```bash
curl -X POST http://localhost:8080/setup
# {"job_id":"job_123","status":"scheduled"}
```

Then send a failed checkout, fulfillment, receipt, or customer order update:

```bash
curl -X POST http://localhost:8080/jobs \
  -H 'Content-Type: application/json' \
  -d '{"order_id":"ord-101","stage":"receipt","attempt":1,"reason":"mailer rejected payload"}'
# {"order_id":"ord-101","status":"queued"}
```

## The handoff

`POST /setup` registers `PUBLIC_URL/replay` through `cron.create`. Each schedule fire reaches that handler, which consumes queued failures. Attempts below three are published again with an incremented counter; attempts at the boundary are classified as poison jobs. In both cases the original message is acknowledged only after the decision completes.

The real gotcha is message identity: acknowledgement sends the consumed `message_id`. The publish retry uses a stable idempotency header derived from order and attempt, while throttled requests honor `Retry-After` or use exponential backoff.

The example deliberately keeps the commerce action outside the worker. It models the failure pipeline and exposes the retry-versus-close state transition where an ETL operator can inspect it.

## Verify the decision

The table test covers all four stages. Input `receipt` at attempt 2 with a maximum of 2 produces `drop`; `checkout` at attempt 1 with a maximum of 3 produces `retry`.

```bash
go test ./...
go build ./...
```

## Files worth reading

`queue_worker.go` owns the business decision and replay loop. `infrai_client.go` contains the four request boundaries, envelope parsing, idempotency keys, and throttling policy. `main.go` wires those pieces into one executable.

## License

MIT

## Going to production: Scheduled Commerce Dead Letter Replay

Quick start is above. For a real deployment you'll also need: The details below apply to Scheduled Commerce Dead Letter Replay.

**Account & key**

**Scheduled Commerce Dead Letter Replay:** Your key comes from the [Infrai console](https://infrai.cc) (Google/GitHub); one key, one bill, no SDK to install for any of it. Full account & top-up guide: https://docs.infrai.cc.

**Scheduled Commerce Dead Letter Replay: Scheduled / background work**
- **Scheduled Commerce Dead Letter Replay:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Scheduled Commerce Dead Letter Replay:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.

## Common questions

**Why is there no client library in the dependencies?**  
One is not needed: `cron.create` is a single HTTPS call inside `infrai_client.go`, and `go run .` is the only tooling involved. For a ecommerce dead letter replay example that is the entire dependency story.

**How much of this is reusable?**  
`infrai_client.go` is the only part worth copying; everything else exists to make the example runnable on its own.
