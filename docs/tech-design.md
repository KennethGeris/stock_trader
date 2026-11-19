# stock_trader — Technical Design Plan

**Status:** ACTIVE — Phase 1 in progress. Slices 1a–1b complete as of 2026-11-19.

## Repository state

- Local: `C:\Users\Kenneth\Code\stock_trader`
- Remote: `https://github.com/KennethGeris/stock_trader` (private, default branch `main`)
- Baseline commit: `228bfae` (`.gitignore`, `README.md`)
- Implemented: FastAPI scaffold, full schema + Alembic migration, append-only hash-chained event ledger, transactional outbox, `/api/v1/health` and `/api/v1/audit/verify`, 7 passing tests
- `uv` and Python 3.12 are installed via winget/uv; `uv` lives at `%LOCALAPPDATA%\Microsoft\WinGet\Packages\astral-sh.uv_Microsoft.Winget.Source_8wekyb3d8bbwe\uv.exe` until the shell PATH is refreshed

---

## 1. Goals and non-goals

### Goals

1. Scan for potential small/mid-cap stocks.
2. Buy and sell through a third-party broker API, with **explicit user authorization before every order**.
3. Maintain a tamper-evident, append-only audit trail of every transaction.

### Non-goals (Phase 1)

- No fully automated trading — the user approves every order.
- No shorting, options, futures, crypto, or Canadian-exchange products.
- No intraday high-frequency scanning (free data can't support it honestly).
- Kafka is a learning track, not a runtime requirement.

---

## 2. Decision log

| # | Decision | Rationale |
|---|---|---|
| D1 | Repo named `stock_trader` (snake_case) | User preference; avoids path-quoting pain |
| D2 | GitHub repo private | User preference |
| D3 | Python 3.12 + FastAPI backend | Best market-data ecosystem (`pandas`, `numpy`, `ib_async`) |
| D4 | SQLite (WAL) + Alembic | Single-user local app; schema quality matters more than engine |
| D5 | React + Vite + TypeScript + Plotly | User choice; good scanner/approval UX |
| D6 | Local Windows, bound to `127.0.0.1` | User choice; no server exposure |
| D7 | Password login (Argon2id) + session cookie + CSRF | User choice over localhost-only |
| D8 | Market + limit + **stop** + stop-limit orders | User choice; validation is capability-driven |
| D9 | Whole + fractional shares / notional | User choice |
| D10 | **Alpaca rejected** | User is in Canada; Alpaca is US-only |
| D11 | **Simulator first, then IBKR** | User choice; removes account-approval dependency |
| D12 | **US-listed markets only** (NYSE/NASDAQ) | IBKR Canada cannot programmatically trade Canadian-exchange products (CIRO DMR 3200 A.1.(b)(i)) |
| D13 | yfinance as default free data adapter | User choice; fastest start, unofficial, swappable |
| D14 | Provider abstraction from day one | User wants data source configurable from the dashboard |
| D15 | Transactional outbox in Phase 1 | Enables event decoupling; makes Kafka a later sink swap |
| D16 | Hash-chained SQLite ledger is the audit source of truth | Kafka retention/compaction cannot satisfy immutable audit |
| D17 | Kafka included as an explicit **learning track** (Phase 4) | User stated a desire to learn Kafka |

### Broker research findings (verified 2026-11-19)

- **Questrade:** personal API apps get read-only account + market data. Order placement is **partner developers only**. Has a practice server at `practicelogin.questrade.com`.
- **IBKR Canada:** Web API / TWS API available; paper accounts supported; **US-listed products only** via client-built apps. Canadian-exchange products prohibited by CIRO rule.
- **Wealthsimple:** no public API; unofficial access violates ToS.
- **Tradier / Alpaca / Webull US:** US residents only.
- **SnapTrade:** aggregator alternative; requires onboarding/approval. Not chosen.

---

## 3. Architecture

```mermaid
flowchart LR
  subgraph Client["Browser"]
    UI["React + Vite + TS<br/>Login · Approvals · Positions · Audit · Settings"]
  end

  subgraph Server["FastAPI — bound to 127.0.0.1"]
    API["API layer<br/>/api/v1"]
    AUTH["Auth<br/>Argon2 · session · CSRF · HMAC"]
    DOM["domain/<br/>intent state machine · risk · kill switch"]
    SCAN["scanner/<br/>Phase 2"]
    JOBS["jobs/<br/>order poll · reconcile"]
    AUD["audit/<br/>hash-chained ledger"]
    BROKER["broker/<br/>BrokerAdapter"]
    DATA["providers/<br/>MarketDataProvider"]
  end

  DB[("SQLite (WAL)")]
  SIM["SimulatedBroker"]
  IBKR["IBKR<br/>Gateway / ib_async"]
  YF["yfinance"]

  UI -->|HTTPS + cookie| API
  API --> AUTH
  API --> DOM
  API --> SCAN
  SCAN --> DATA
  DOM --> BROKER
  JOBS --> BROKER
  AUD --> DB
  DOM --> AUD
  JOBS --> DB
  BROKER -.->|Phase 1| SIM
  BROKER -.->|Phase 3| IBKR
  DATA -.-> YF
```

### Broker adapter contract

```python
class BrokerAdapter(Protocol):
    def capabilities(self) -> Capabilities: ...
    def account(self) -> Account: ...
    def quote(self, symbols) -> list[Quote]: ...
    def submit(self, order: OrderRequest) -> BrokerOrder: ...  # client_order_id required
    def cancel(self, broker_order_id) -> None: ...
    def orders(self) -> list[BrokerOrder]: ...
    def positions(self) -> list[Position]: ...
```

`Capabilities` declares fractional support, stop support, shorting, supported markets and order types. Validation reads capabilities instead of hardcoding rules.

### Market data provider contract

```python
class MarketDataProvider(Protocol):
    name: str
    def daily_bars(self, symbols, start, end) -> pd.DataFrame: ...
    def intraday_bars(self, symbol, interval, lookback) -> pd.DataFrame: ...
    def snapshot(self, symbols) -> list[Quote]: ...
    def universe(self) -> pd.DataFrame: ...
```

Adapters: `yfinance` (default), `questrade` (read-only, if account available), `finnhub`, `polygon` (paid, later). Provider selection lives in the `settings` table and is editable from the dashboard; secrets stay in `.env` / keyring.

### Free-data caveat

yfinance is unofficial, sometimes delayed, and ToS-restricted. The scanner must use **self-relative baselines** (ticker vs. its own 20-day average from the same feed) and **ranking rather than absolute thresholds**. Each signal carries a data-source and confidence badge.

---

## 4. Order lifecycle

```mermaid
stateDiagram-v2
  [*] --> pending_approval: create intent
  pending_approval --> approved: approve (session + HMAC + quote_hash)
  pending_approval --> rejected: user rejects
  pending_approval --> expired: TTL 60s elapsed
  pending_approval --> blocked: risk engine veto
  approved --> pending_approval: quote drift > 50 bps
  approved --> submitted: broker ack (client_order_id)
  approved --> failed: broker error
  submitted --> partially_filled: partial fill
  submitted --> filled: fill
  submitted --> cancelled: cancel
  submitted --> broker_rejected: broker rejects
  partially_filled --> filled
  partially_filled --> cancelled
  filled --> [*]
  cancelled --> [*]
  broker_rejected --> [*]
  failed --> [*]
  expired --> [*]
  rejected --> [*]
  blocked --> [*]
```

```mermaid
sequenceDiagram
  actor U as User
  participant UI
  participant API
  participant B as BrokerAdapter
  participant R as RiskEngine
  participant L as Ledger

  U->>UI: Propose BUY 10 AAPL @ limit
  UI->>API: POST /intents
  API->>B: quote snapshot
  API->>L: intent.created
  API-->>UI: intent + quote_hash + expires_at
  U->>UI: Click Approve
  UI->>API: POST /intents/{id}/approve (HMAC, quote_hash)
  API->>API: verify session · HMAC · TTL
  API->>B: re-quote
  alt drift <= 50 bps
    API->>R: validate limits
    R-->>API: pass
    API->>B: submit(client_order_id = intent UUID)
    API->>L: order.submitted
    API-->>UI: submitted
  else drift > 50 bps
    API-->>UI: 409 — new quote, re-prompt
  end
```

**Approval token:** HMAC-SHA256 over `intent_id + quote_hash + expires_at`. `quote_hash` is the exact quote shown in the modal, so approving stale numbers is impossible. HMAC is required *in addition to* the authenticated session.

**Idempotency:** `client_order_id = intent UUID`; broker-enforced deduplication makes retries incapable of double submission.

### Order validation matrix (capability-checked)

| Type | Whole qty | Fractional | Notional | Requires |
|---|:--:|:--:|:--:|---|
| `market` | ✅ | ✅ | ✅ | — |
| `limit` | ✅ | ✅ | ❌ | `limit_price` |
| `stop` | ✅ | ❌ | ❌ | `stop_price` |
| `stop_limit` | ✅ | ❌ | ❌ | `stop_price` + `limit_price` |

Fractional/notional are DAY-only, regular hours. IBKR uses contract IDs (`conid`), so a symbol→conid resolver with cache is needed. IBKR's `cOID` field maps to `client_order_id`.

---

## 5. Transactional outbox

```mermaid
flowchart LR
  A["Request handler<br/>approve order"] --> T["SQLite transaction"]
  T --> S["update order_intents.status"]
  T --> O["insert outbox_event<br/>(published_at = NULL)"]
  T --> C["COMMIT — atomic"]
  C --> D["Dispatcher polls unpublished rows"]
  D --> E1["Audit ledger writer"]
  D --> E2["UI notifier / WS"]
  D --> E3["Future: Kafka producer"]
  D --> O2["mark published_at"]
```

State change and event insertion are atomic — no window where the DB says "submitted" but nobody was notified. Kafka later becomes another dispatcher sink.

---

## 6. Audit trail

```mermaid
flowchart LR
  G["genesis<br/>prev_hash = 000…0"] --> E1["event #1<br/>hash = SHA256(prev + canonical_json)"]
  E1 --> E2["event #2"]
  E2 --> E3["event #3"]
  E3 --> AN["nightly anchor<br/>last_hash + timestamp"]
  E1 -.->|tamper any payload| X["verify fails at first break"]
```

Canonical JSON = sorted keys, no whitespace, UTC `...Z`. Event types: `intent.created`, `intent.approved`, `intent.rejected`, `intent.expired`, `risk.blocked`, `order.submitted`, `order.ack`, `order.filled`, `order.cancelled`, `order.rejected`, `killswitch.engaged`, `settings.changed`, `reconcile.completed`, `external.order_detected`.

DB protection: no `UPDATE`/`DELETE` grants; triggers reject both. `/api/v1/audit/verify` walks the chain. Nightly anchor file lives outside the DB. Raw broker request/response payloads are stored verbatim (secrets redacted).

---

## 7. Reconciliation

```mermaid
flowchart TD
  A["Daily job"] --> B["Fetch broker orders + positions"]
  B --> C{"Match by client_order_id"}
  C -->|local only| D["flag ORPHAN"]
  C -->|broker only| E["import as external.order_detected"]
  C -->|both| F{"filled qty & avg price equal?"}
  F -->|no| G["flag DRIFT"]
  F -->|yes| H["ok"]
  B --> I["Diff position snapshot vs ledger"]
  I --> J["Surface in Audit tab + event"]
```

Broker is source of truth for fills; ledger is the explanation. Zero tolerance on qty and price.

---

## 8. Data model

```mermaid
erDiagram
  USERS ||--o{ SESSIONS : "has"
  ASSETS ||--o{ BARS_DAILY : "has"
  ASSETS ||--o{ SCAN_RESULTS : "ranked in"
  SCAN_RUNS ||--o{ SCAN_RESULTS : "produces"
  ORDER_INTENTS ||--o| ORDERS : "becomes"
  ORDERS ||--o{ FILLS : "has"
  ORDER_INTENTS ||--o{ EVENTS : "audited by"
  SETTINGS }o--|| USERS : "owned by"

  ORDER_INTENTS {
    uuid id PK
    string symbol
    string side
    decimal qty
    decimal notional
    string order_type
    decimal limit_price
    decimal stop_price
    string status
    datetime created_at
    datetime expires_at
    datetime approved_at
    string quote_hash
    string broker_order_id
    json rationale
  }
  EVENTS {
    int seq PK
    datetime occurred_at
    string actor
    string type
    uuid intent_id FK
    json payload
    string prev_hash
    string hash
  }
```

Additional tables: `outbox_events`, `kill_switch`, `reconcile_reports`, `symbol_conid_cache`.

---

## 9. Auth and security

| Concern | Implementation |
|---|---|
| Password | Argon2id, single `users` row, first-run setup screen (no default password) |
| Session | Signed `HttpOnly`, `SameSite=Strict`, `Secure`-when-HTTPS cookie; 12h idle expiry |
| CSRF | Double-submit token on all mutating endpoints |
| Login abuse | 5 attempts/min per IP, exponential lockout |
| Approval | HMAC token required in addition to session |
| Binding | `127.0.0.1` only |
| Secrets | `.env` (gitignored); keyring as optional later upgrade. No key in DB or logs |

---

## 10. Risk rules (configurable in Settings)

`max_position_pct 5%` · `max_positions 10` · `max_order_notional $1,000` · `max_daily_loss_pct 2%` · `max_daily_orders 20` · `max_day_trades 3` (self-imposed, **not** a PDT compliance rule for a Canadian account) · market-hours-only · long-only · kill switch halts all submissions.

---

## 11. API surface (v1)

```
POST /api/v1/intents                  create proposal (qty or notional)
GET  /api/v1/intents?status=          list
GET  /api/v1/intents/{id}             detail + quote snapshot
POST /api/v1/intents/{id}/approve     { quote_hash, token }
POST /api/v1/intents/{id}/reject
GET  /api/v1/orders
GET  /api/v1/positions
GET  /api/v1/audit?from=&to=&type=
GET  /api/v1/audit/verify
GET  /api/v1/account
GET  /api/v1/settings  |  PUT         provider, risk limits (never secrets)
POST /api/v1/kill-switch              { engage | release }
GET  /api/v1/reconcile/latest
```

---

## 12. Scanner design (Phase 2)

- **Universe:** price > $1, avg dollar volume > $1M, market cap $50M–$2B, NYSE/NASDAQ only, exclude OTC/pink sheets and IPOs < 30 days.
- **Features:** relative volume (self-relative), gap %, distance from 20/50-day MA, 52-week-high proximity, ATR%, RSI, float rotation, short interest.
- **Output:** ranked watchlist + "why it scored" per ticker; signals tagged with source and confidence.
- **Validation:** backtest harness on historical bars before trusting any rule.
- **Calendar:** `exchange_calendars` (XNYS) locally, avoiding holiday/half-day bugs.
- **Scheduling:** EOD/pre-market scan first; intraday only after upgrading the data feed.

---

## 13. Tooling and testing

- `uv` for environments/deps, Alembic for migrations, Ruff + mypy, pytest + respx.
- Unit: state machine transitions, capability validation, risk rules, hash chain.
- Integration: respx-mocked broker, full intent → approve → fill.
- Contract: optional paper-account run (Phase 3).
- Tamper test: mutate an event row, assert `/audit/verify` fails.
- Structured JSON logs with `request_id` and `intent_id`; never log secrets.
- Nightly SQLite `.backup` into `backups/`, keep 30.
- Polling: 2s while an order is open, idle otherwise.

---

## 14. Phased delivery plan

| Phase | Scope |
|---|---|
| **1a** | Scaffold: `uv`, `pyproject.toml`, Ruff/mypy, `.env.example`, uvicorn boot |
| **1b** | DB schema + Alembic + event ledger + hash chain + `/audit/verify` + outbox table/dispatcher |
| **1c** | Auth: setup screen, login, sessions, CSRF |
| **1d** | SimulatedBroker adapter (quote, submit, poll) — read-only first |
| **1e** | Intent state machine, capability-driven validation, risk engine, kill switch |
| **1f** | React UI: login, propose → approve (countdown) → status, audit viewer |
| **1g** | Reconciliation job + full pytest suite |
| **2** | EOD scanner, backtest harness, watchlist UI |
| **3** | IBKR adapter: IB Gateway + `ib_async`, conid resolver, paper → live with tiny size |
| **4** | Optional Kafka learning track (Track B) |

### Phase 1 acceptance criteria

1. A hand-entered trade becomes an `order_intent` with a 60s TTL.
2. Approval is HMAC-signed and re-validates the quote server-side; stale approvals rejected, not executed.
3. Approve → submits to SimulatedBroker with `client_order_id` = intent UUID; retries cannot duplicate.
4. Position-size and daily-loss guardrails block orders; kill switch halts submissions.
5. Every step lands in the hash-chained `events` table; tampering breaks verification (tested).
6. Daily reconciliation reports drift.
7. `pytest` green; app runs with `uvicorn` + `npm run dev`.

---

## 15. Track B — Kafka learning track (Phase 4, optional)

**Setup:** Redpanda in Docker Desktop (Kafka-API compatible, no JVM), `confluent-kafka` Python client, `KAFKA_ENABLED=false` by default. The app must be fully functional with Kafka off.

```mermaid
flowchart LR
  OUT["SQLite outbox<br/>dispatcher"] -->|produce| RP["Redpanda (local)"]
  RP --> T1["intents.v1<br/>key: intent_id"]
  RP --> T2["orders.v1<br/>key: intent_id"]
  RP --> T3["audit.events.v1<br/>key: intent_id"]

  T1 --> C1["notification consumer"]
  T2 --> C2["positions projector<br/>read-model rebuild"]
  T3 --> C3["audit exporter<br/>→ immutable archive"]

  OUT -->|KAFKA_ENABLED=false| LOCAL["in-process subscribers<br/>(Phase 1 path)"]
  C2 --> REPLAY["Replay from earliest<br/>+ reconcile vs SQLite"]
```

**Topics:** 3 partitions, replication factor 1, `cleanup.policy=delete`, 7-day retention, no compaction. Versioned JSON envelope validated with Pydantic. Stable `event_id` for consumer dedupe.

**Exercises:**

1. Produce/consume a JSON envelope; validate with Pydantic.
2. Key by `intent_id` → observe per-order ordering within a partition.
3. Add second and third consumer-group members → observe partition assignment and rebalancing.
4. Auto-commit vs. manual offset commits → at-least-once vs. at-most-once.
5. Kill a consumer mid-batch, replay, dedupe via `event_id`.
6. Poison an event → dead-letter topic → fix → replay.
7. Replay day: rebuild positions read model from `audit.events.v1` into a scratch DB; diff against live ledger.
8. Contrast Kafka log semantics with the hash-chained ledger — why both exist.

**Guardrails:** Kafka never in the execution path; no consumer writes to `order_intents` or submits orders; the ledger remains authoritative.

---

## 16. Known limitations

- yfinance data is unofficial/delayed; signals are indicative, not authoritative.
- IBKR Canada cannot API-trade TSX/TSXV products — no auto-execution for Canadian listings.
- IBKR retail Web API requires the local Client Portal Gateway or TWS/Gateway, with periodic re-authentication; one brokerage session per username.
- Free data cannot support credible intraday small-cap scanning; upgrade to Polygon/Tiingo first.
- This is a personal tool, not financial advice.

---

## 17. Implementation checklist

- [x] Promote this document into the repo (`docs/tech-design.md`)
- [x] Slice 1a — scaffold (`uv`, Python 3.12, Ruff/mypy, `.env.example`, FastAPI boot)
- [x] Slice 1b — schema, Alembic migration, append-only ledger, outbox, audit verification, tests
- [ ] Slice 1c — auth: setup screen, login, sessions, CSRF
- [ ] Slice 1d — `SimulatedBroker` adapter (quote, submit, poll)
- [ ] Slice 1e — intent state machine, capability-driven validation, risk engine, kill switch
- [ ] Slice 1f — React UI: propose → approve → status, audit viewer
- [ ] Slice 1g — reconciliation job + broker contract tests
- [ ] Phase 2 — EOD scanner and backtest harness
- [ ] Phase 3 — IBKR adapter (paper first)
- [ ] Phase 4 — optional Kafka learning track

Broker accounts are not needed until Phase 3. If Kafka interest fades, Track B can be dropped without affecting any other design decision.
