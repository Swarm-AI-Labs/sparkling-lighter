# WebSocket and recovery

Run commands from the skill root. Never share Builder credentials.

## 1. Identify the constrained operation

Check the network and host. The values below are examples for **Lighter mainnet**. Before quoting current values, check the Lighter tab in [Rate limits](https://docs.lighter.xyz/developers/reference/rate-limits), [Account types](https://docs.lighter.xyz/developers/reference/account-types) and [Volume quota](https://docs.lighter.xyz/developers/reference/volume-quota). If unavailable, label the estimates unverified. Explorer and other networks have different rules.

- Collect redacted UTC timestamps, method, route without query, HTTP status, exchange error code, auth mode, tier, shared IP/L1 scope, call counts per rolling minute, retries, pagination, worker count and reconnects. Separate observations from hypotheses. Check the HTTP verb and host for 405. Lighter can also use 405 and 429 for throttling. Look for code 23000, cooldowns and clustered requests. Turnover alone cannot identify the exhausted bucket.
- Group reads by actual caller. Authenticated requests draw on the corresponding L1 budget. Check shared egress for unauthenticated traffic. A Builder identifier on an order does not confer Builder read limits on a client.
- For weighted REST reads, sum calls × endpoint weight over the busiest rolling 60 seconds, including retries. Example weights are 200 for trades and an estimated 300 each for account and aggregatedTrades under the default rule. Polling all three once per second costs 48,000 units/minute per worker. Compare with 24,000 on Plus or 240,000 on an authenticated Builder. These are shared weight budgets. Account for other traffic and leave recovery capacity. For Standard use its request-count rules and endpoint caps.
- Separate transaction submissions, cancellations, read calls and WS client messages. On Plus, sendTx and sendTxBatch share a submission budget across REST and WS. Only individual L2CancelOrder transactions in a cancel-only request use the separate cancellation budget. Mixed batches and L2CancelAllOrders use the submission budget. Check remaining_send_tx, remaining_cancel_tx, volume quota and any pre-verification errors. For ambiguous timeouts, reconcile identifiers and execution status before considering a retry.
- Respect server cooldowns. Bound read retries with exponential backoff and jitter. Avoid simultaneous reconnects across workers. Opening /stream itself consumes REST capacity. Preserve healthy sockets. A tier change needs independent justification if the read budgets match.

## 2. Replace repeated reads

Use the [WebSocket reference](https://docs.lighter.xyz/api/websocket) to map fields actually consumed. Subscribe only to required channels. For example, send `{"type":"subscribe","channel":"account_all/1"}` to `wss://mainnet.zklighter.elliot.ai/stream`. Match the response type and channel, such as `subscribed/account_all` with `account_all:1`.

| Need | Channel suffix uses the account index | Handling |
| --- | --- | --- |
| Positions and assets | `account_all/{id}` | Start from the snapshot. Merge changes by key. A null assets update can mean unchanged. Keep REST for missing configuration fields. |
| Changing statistics | `user_stats/{id}` | Verify each required field. Some account_all statistics appear only in the initial snapshot. |
| Individual fills | `account_all_trades/{id}` | Deduplicate by network, account, market and trade ID. Preserve large IDs as strings and amounts as decimals. |
| Grouped fills | `account_aggregated_trades/{id}` | Expect an empty initial trades array. Fetch [history](https://docs.lighter.xyz/api/orders/aggregatedtrades) separately. Replace cumulative records by order_id, type and role within the account and network. |

Keep raw fills and aggregate totals as separate views. Never sum them together. For private order or transaction events, check channel-specific authentication and use the user's local authorization.

### Read-only connectivity check

When a public mainnet index is available and a network check is appropriate, use Node.js 22.4+ from this skill directory. Replace the example index with the requested public index. The endpoint sees the IP and index.

```sh
SPARKLING_NETWORK=mainnet node scripts/probe.mjs 1
```

This opens one public connection, subscribes to four channels on Mainnet or three on Testnet (no live grouped fills), responds to ping and closes on success or after a 12-second deadline. It reports acknowledgement times since start and missing channels. Exit codes are 0 for all acknowledgements, 1 for incomplete or failed connection and 2 for invalid usage or setup. Never infer fill delivery, trading latency, account ownership, tier, uptime or available quota from this probe.

## 3. Recover without losing or duplicating fills

1. Subscribe and buffer events in a bounded queue. Obtain snapshots and page through REST history back to an overlapping durable checkpoint. Keep the reader responsive during backfill.
2. Merge the buffered events idempotently. For aggregates compare last_trade_id as a lossless integer where applicable. Reject older totals and reconcile conflicting versions. Example: two updates for one group with fill_count 2 then 3 yield 3. A delayed copy of 2 must leave 3 intact.
3. Persist reconciled state and its checkpoint together. On gaps, queue overflow or disconnect, mark the view stale. Gate new risk-increasing decisions using that data until reconciliation succeeds. Keep the cancellation path available.
4. Handle ping/pong, shutdown and close code 1012. Stagger resubscriptions with jitter. Deduplicate overlapping streams during a handover. On a gap repeat snapshot and history recovery. Distinguish an idle market from a broken connection using heartbeats.

## 4. Check the market data source

On Mainnet, `connect(markets=[market])` requests public depth from Sparkling. The server authenticates its upstream WebSocket upgrade with its read-only Builder token. Check `client.stream.book_sources[market]` for `sparkling` or `direct`. Until the service is available the client falls back to Lighter. On stale, disconnected or discontinuous data, discard the book and wait for a fresh direct snapshot. Never replay a trading command. See [integration](integration.md) for mode selection and recovery. Account data, history recovery and orders always use the client's direct Lighter connection.

## 5. Verify the change

Compare a shadow stream with a bounded REST sample over the same time range. Check partial fills, duplicate events, reordered aggregates, empty snapshots, reconnect during a fill and failed backfills. Track missing or duplicate fills, position discrepancies, freshness, reconnects, rolling weights and 405/429 by route. Report the evidence, budget arithmetic, migration steps, remaining uncertainties and rollback criteria. On discrepancies keep data marked stale and use a rate-limited reconciliation path. Quote no SLA or incident rate without measurements.
