# T-Bank adapter capability matrix

This matrix describes `tbank-nt-community` v0.7.0 with NautilusTrader
`v2.0.0rc11`.

## Instruments and data

| Capability | Status | Notes |
| --- | --- | --- |
| MOEX TQBR equities | Supported | Canonical ID: `{ticker}_{class_code}.MOEX` |
| SPB equities | Supported | Canonical ID: `{ticker}_{class_code}.SPBE`; includes `SPBKZ` shares settled in `KZT` |
| MOEX futures | Supported | Canonical ID: `{ticker}_{class_code}.MOEX`; Nautilus `FuturesContract`, points pricing, expiry and contract multiplier |
| MOEX CETS | Market data only | Explicit `{ticker}_CETS.MOEX` IDs support streaming data and historical bars without a Nautilus instrument definition or order routing |
| Instrument discovery | Supported | Supported shares and futures are loaded during `DataClient::connect`; standard instrument filters can narrow requests |
| Live quotes and trades | Supported | T-Bank market-data streams; quote subscriptions are chunked to 300 instruments per stream and prices use canonical instrument precision |
| Order book snapshots | Supported | `SubscribeBookDepth`; supports T-Bank depths 1, 10, 20, 30, 40, and 50 levels; defaults to 10; native venue deltas are unavailable |
| External bars | Supported | Sparse streamed candles; pre-ACK data is buffered, an acknowledged stream opens before startup, reconnect and once-per-minute `GetCandles` checks for uncovered minutes, and all recovery shares one request limiter |
| Historical bars | Supported | One `BarType` per `RequestBars`; use `request_group` to track multiple requests |
| Historical trades | Limited | `RequestTrades` supports instrument lists within the last hour; `limit` requires one instrument |
| History catalog write-back | Limited | `update_catalog=true` supports verified external LAST bars through the Nautilus `DataEngine` with `streaming`. Parquet rc11 records empty coverage adjacent to an existing file. Trade history cannot certify complete coverage. |
| Archive/catalog downloader | Not provided | Archive ingestion and catalog policy belong in consumers |
| OTC, dealer, ETF, bonds, currency trading | Not supported | These instrument families remain outside the adapter scope |

Non-tradable indicative instruments are opt-in: a consumer supplies each definition through
`TbankDataClientConfig::indicative_instruments` when it needs the instrument for market data or
historical requests. The adapter has no built-in market-context symbol.

T-Bank live `Trade` messages do not include a venue match ID. The adapter therefore emits a
bounded synthetic `TradeId` derived from the immutable trade fields and the adapter-wide stream
message sequence. The sequence disambiguates distinct ticks with identical timestamps and
payloads; it is not a broker identifier.

## Execution

| Nautilus order type | Status | Notes |
| --- | --- | --- |
| Market | Supported | Broker-native submission and reconciliation |
| Limit | Supported | Broker-native submission and cancellation |
| StopMarket | Supported | Mapped to T-Bank stop-loss market behavior |
| MarketIfTouched | Supported | Mapped to T-Bank take-profit market behavior |
| TrailingStopMarket | Supported | Price and basis-point trailing offsets |
| TrailingStopLimit | Supported | Requires `limit_offset` |
| Native order book deltas | Not supported | T-Bank does not provide authoritative delta semantics |
| `OrderFillVoided` | Not supported | Broker correction data is insufficient to construct the event safely |

Trailing offsets in ticks or price tiers and trigger sources other than `Default`/`LastPrice` are
rejected locally. Live order submission requires both `enable_trading = true` and
`allow_live_trading = true`; sandbox and live credentials are never interchangeable.

### Execution command surface

| Nautilus command | Status | Behavior |
| --- | --- | --- |
| `SubmitOrder` | Supported | Local validation emits `OrderDenied`; `OrderSubmitted` is emitted only after preflight succeeds |
| `SubmitOrderList` | Limited | Independent orders only; every leg is preflighted before any leg is submitted |
| Contingent OCO/OTO/OUO lists | Not supported | The complete list is denied locally; no leg is sent to T-Bank |
| `ModifyOrder` | Not supported | Emits modify-rejected; cancel and submit a replacement |
| `CancelOrder` | Supported | Resolves the canonical broker route before cancellation |
| `CancelAllOrders` / `BatchCancelOrders` | Supported | `CancelAllOrders` is scoped to its instrument and optional side across regular and stop orders |
| Order/fill/position reports | Supported | Query-backed reports and reconnect reconciliation |

### Reconciliation and startup

The execution client waits for the startup portfolio event ID in the Nautilus account history.
A cached account from an earlier connection cannot satisfy this check. A newer stream event may
already follow the startup snapshot when the client checks the cache.

Targeted order status and bulk position coverage follow the execution families above, even on a
cold start. An absent instrument outside those families cannot establish a flat position.
A partial position snapshot preserves missing positions. The current-day UTC limit on terminal
order history is separate from the current position snapshot.

LiveNode can collect single and bulk order, fill and position reports through `ExecutionReportTask`.
The node thread finalizes position snapshots and fill commission provenance. A report from an
expired session cannot finalize after reconnect. Debug logs include the report kind, worker
elapsed time in milliseconds and collection success. Runner callback and drain metrics belong
to the host node.

Account-wide fill snapshots use `OperationsByCursor` for operation trade data and the broker order index for
`venue_order_id`. If an operation trade is missing from that index, the adapter looks up its
operation ID with `GetOrderState` and uses the returned broker order ID. Operation IDs are only
transient lookup keys because T-Bank says they can change between history reads. If the lookup
cannot establish an order identity, including when `GetOrderState` no longer retains that order,
the snapshot stays incomplete and does not publish partial fill reports.

A fill query with an explicit regular `venue_order_id` queries that order through `GetOrderState`
and reconstructs its exact stages: broker trade IDs, execution timestamps, prices and lot-adjusted
quantities. A nonempty stage list must cover `lots_executed`; missing prices, timestamps,
identities or a partial stage list fail the query. Commission is allocated over all stages before
applying the requested time/instrument filters. Repeated snapshots do not consume the stream's
execution-deduplication ledger. A missing order is an error, not evidence of zero historical fills.
If a final filled/canceled order omits stages entirely, a whole-order query can return the
existing cumulative reconciliation snapshot: a stable synthetic `reconciled` trade identity,
broker-confirmed executed quantity, execution average and commission. Its timestamp is the
broker order time, not an asserted execution time. This summary requires the query start to
precede order creation and the query end to include the observation (or be omitted); narrower
execution-time windows fail closed. Active orders with executed quantity but without complete
stages are rejected.
Known stop-order identities keep their activated-child/account-history reconciliation route.

Sandbox cursor operations can expose synthetic operation/trade IDs which `GetSandboxOrderState`
cannot resolve, while `GetSandboxOrders` omits the terminal orders. Scoped order-state snapshots
support reconciliation of explicitly identified regular orders in this situation. Account-wide
unresolved identities still fail closed; no operation is assigned by matching price, size or time.
The market-fill acceptance checks both filled orders through their explicit venue IDs and restores
the pre-test position baseline. It does not claim complete account-wide sandbox fill history.

Futures quantities are contracts in Nautilus and whole broker lots at the transport boundary.
Regular and stop futures orders use point prices and send `PriceType::Point`; stop-order reports
and order-trade fields are also consumed as points. `OperationItemTrade` prices from cursor
operations are already point-valued and are passed through without tick conversion. Explicitly
currency-valued execution averages and the legacy `GetOperations`/`GetSandboxOperations` paths
are converted through the current tick amount.
FOK is rejected locally for futures until the broker provides equivalent semantics.

### Fill commission provenance

| Nautilus surface | Status | Notes |
| --- | --- | --- |
| `FillReport.commission` | Limited | Not optional in Nautilus, so a fill whose venue commission is unknown carries a zero RUB placeholder — a placeholder, never a measurement |
| `TbankExecutionEvent::FillCommission` | Supported | Typed custom data carrying `status` (`reported`, `allocated`, or `unknown`), the exact decimal amount and currency when known, the fill identity, and the adapter path that produced the fill |
| Commission in the order-state / trades streams | Not supported | `OrderStateStreamResponse.OrderState` and `OrderTrade` carry no commission field; only `OrderState.executed_commission` and `OperationItem.commission` do |

Consumers must take commission provenance from `TbankExecutionEvent::FillCommission` and must not
infer it from `FillReport.commission`. An unknown commission is also logged at `WARN` with the
broker order ID, trade ID and source path. Register the custom data with
`register_tbank_custom_data()` before replaying persisted data;
`register_tbank_market_data_custom_data()` and `register_tbank_execution_custom_data()` register the
two halves individually.

`reported` means the venue supplied the fee for that fill. `allocated` means the venue supplied an
operation-level fee and the adapter distributed it across multiple fills using operation notional
or matched execution quantity as weights; the total is venue-reported, but the per-fill shares are
calculated.

### T-Invest API 1.55 contracts

The vendored contracts are pinned to T-Invest API 1.55, revision
`93200781bdc857273feaae95d7be78043bee712d` (2026-12-09). Generated clients expose
`CancelOrders` and `CancelSandboxOrders`, order `client_info`, `GetOrderStateRequest.order_date`,
stop-order `keep_on_position_close`, and the new bond, rating and DFA fields.
The execution client leaves these optional request fields unset and retains its existing
per-order cancellation and reconciliation path. DFA trading is available at the contract
layer only; the Nautilus instrument provider and execution client still support shares and futures.
RPC capacities continue to come from `GetUserTariff`. When the broker omits
`CancelSandboxOrders`, its membership is inferred only for groups covering the entire preceding
SandboxService; all minute/second capacities and additional explicit RPC limits still apply.
This sandbox compatibility rule does not authorize the separate live `CancelOrders` RPC.

The crate root exports
`TBANK_ADAPTER_CRATE_VERSION` (captured from `Cargo.toml` at compile time) and
`TBANK_ADAPTER_GIT_REVISION` (the adapter repository's `HEAD` captured by `build.rs`). Consumers
must bind run artifacts to the adapter revision through `TBANK_ADAPTER_GIT_REVISION` and must not
read the adapter's manifests or lockfile. Uncommitted working-tree changes are intentionally not
encoded in the revision; they remain buildable and report the checked-out `HEAD`. If Git metadata
or the `git` executable is unavailable, the revision is reported as `unknown` and the build emits
a warning.
Generated responses expose the broker's
`price_currency` fields, bond `ratings`, market-value interest statistics, and the additional
account types from the contract. Portfolio account-state events copy `total_var_margin` and
`total_var_margin_settled` into `AccountState.info` as exact decimal strings under
`TBANK_TOTAL_VAR_MARGIN_INFO_KEY` and `TBANK_TOTAL_VAR_MARGIN_SETTLED_INFO_KEY`.

`GetStopOrders` has no cursor. When an unbounded history response returns broker error `30261`,
the adapter retries in bounded windows over the last 30 days; explicitly bounded reconciliation
requests are split into daily windows and then subdivided when necessary. Broker error `80007`
means that the instrument's stop-order limit was reached and is surfaced as a terminal venue
rejection, rather than as a retryable transport rate limit.

### 0.2.x routing migration

Register one T-Bank data client and one T-Bank execution client with the same routing configuration:

```rust
let routing = RoutingConfig::builder()
    .default(true)
    .venues(vec!["MOEX".to_string(), "SPBE".to_string()])
    .build();
node = node
    .add_data_client_with_routing(None, Box::new(TbankDataClientFactory::new()),
        Box::new(data_config), routing.clone())?
    .add_exec_client_with_routing(None, Box::new(TbankExecutionClientFactory::new()),
        Box::new(execution_config), routing)?;
```

The broker-only transport enum value `REAL_EXCHANGE_RTS` is mapped once at the transport boundary
to public `SPBE`; it is never part of a Nautilus instrument ID, route, event, cache key, or error.
`KZT` is registered by the adapter as ISO 4217 code 398 before SPBKZ instruments or persisted
Nautilus cache entries are decoded. Consumers which deserialize T-Bank state before constructing
an adapter client must call `register_tbank_currencies()` first.

## Distribution boundary

The adapter is distributed only from immutable signed Git tags. It is not published to crates.io.
There are no Python bindings, downloader crate, catalog CLI, strategy, portfolio, or live-runner
components in this repository.

## Explicit submit methods and independent book sources

See [the execution, book-routing and recording contract](dual_execution_and_books.md) for per-command submission methods, custom book subscriptions, quotas and replay examples.
