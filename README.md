# yvdb (an intro Energy-based vector DB)
# yvdb is a vdb with **LeCun-inspired energy** ranking (`mode: "energy"`)

[![Rust](https://img.shields.io/badge/Rust-1.70%2B-blue.svg)](https://www.rust-lang.org)
[![CI](https://github.com/thegreatbey/yvdb/actions/workflows/ci.yml/badge.svg)](https://github.com/thegreatbey/yvdb/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/yvdb.svg)](https://crates.io/crates/yvdb)
[![Docs.rs](https://docs.rs/yvdb/badge.svg)](https://docs.rs/yvdb)
[![License: MIT/Apache-2.0](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)](https://github.com/thegreatbey/yvdb/blob/main/LICENSE)



Small, educational vector database: single-node, **in-memory store** with **disk durability**, **IVF bucket search**, and a **TOON** query response format for LLM-friendly output. yvdb is a similarity-first vector DB by default. Energy ranking is optional per query.

## What is in this version

| Piece | What it does |
|-------|----------------|
| **In-memory store** | Fast reads/writes while the server is running (`Store` in RAM). |
| **WAL** (`data/wal.log`) | Append-only log of inserts; replayed on startup so inserts survive restarts. |
| **Binary snapshots** (`data/snapshots/snapshot-*.bin`) | Periodic full saves using **bincode** + a 4-byte **`TOON`** magic header for file integrity. |
| **IVF index** | K-means centroids + buckets in `src/store/mod.rs` (`IVF_NUM_BUCKETS`, currently **4**); large collections search 1..N nearest buckets per query via `probe_buckets`. |
| **REST API (Axum)** | Three flat POST routes (see below). |
| **TOON export** | `POST /vectors/query` returns plain text using a TOON-style layout (see below). |
| **Energy ranking** | Optional `"mode":"energy"` re-ranks by lowest hand-built energy (`energy_sim` + metadata penalties). |

## What is TOON (Token-Oriented Object Notation)?

**TOON** stands for **Token-Oriented Object Notation**. It is a text format meant to carry the same kind of data as JSON, but with **fewer repeated words** so LLM prompts stay smaller and easier to read.

### Global spec (verified)

There is an official, public spec (not invented only for yvdb):

- **Specification:** [github.com/toon-format/spec](https://github.com/toon-format/spec/blob/main/SPEC.md) (Working Draft v3.0, 2025-11-24)
- **Reference tooling:** [github.com/toon-format/toon](https://github.com/toon-format/toon) (TypeScript encode/decode)
- **Docs / overview:** [toonformat.dev](https://toonformat.dev/)

That spec defines a full grammar: line-oriented layout, array headers with lengths and field lists, delimiters, indentation for objects, and rules for quoting. It targets **uniform tables** (many rows, same columns) and **LLM-facing** payloads.

### What yvdb implements (query results only)

yvdb uses the **same idea** (declare column names once, then row values only) but a **small, fixed layout** for vector search results — not the full spec parser.

| | Official TOON spec | yvdb query response |
|--|-------------------|-------------------|
| **Used where** | General JSON ↔ TOON conversion | Only `POST /vectors/query` **response body** |
| **Header style** | Normative headers like `key[N]{field1,field2}:` | Project banner + `fields: id, score, metadata` + `---` |
| **Row style** | Spec delimiter rules (comma/tab/pipe) | Comma-separated values per line |
| **Requests** | Typically JSON in | **JSON in** (unchanged) |

Example **yvdb** query output (this is what the server returns):

```text
[yvdb_query_results]
fields: id, score, metadata
---
item_abc, 1.000, {"category":"sports"}
```

Same information as JSON, different packaging:

```json
{"results":[{"id":"item_abc","score":1.0,"metadata":{"category":"sports"}}]}
```

If you need strict compatibility with [toon-format/spec](https://github.com/toon-format/spec), use their encoder on JSON; yvdb does not run that encoder today.

### Benefits (why bother?)

1. **Fewer tokens for LLMs** — Column names (`id`, `score`, `metadata`) appear once in `fields:`, not on every row. That can reduce cost and noise when you paste search hits into a chat model.
2. **Readable tables** — Humans see a clear header and one line per hit, similar to CSV with a declared schema.
3. **Still structured** — Rows stay ordered; scores and metadata remain machine-parseable (metadata is still JSON text on each line).
4. **JSON where it fits** — Create, insert, errors, and health routes stay JSON because tools and clients already expect that shape.

### Not the same as snapshot `TOON` bytes

Binary files under `data/snapshots/` start with the four ASCII bytes `TOON` as a **file magic** marker (like a signature). That is only for **detecting valid snapshot files** on disk. It is **not** the text format above and is **not** human-readable.

## Run

Use **two terminals** while learning: one runs the server (blocking), the other sends HTTP requests.

**Terminal 1 — server**

```powershell
cd C:\path\here
cargo run
```

Wait for: `listening on 127.0.0.1:8080`

`RUST_LOG` is optional; the server defaults to `info` if unset.

```powershell
# optional: change bind address
$env:YVDB_BIND_ADDR="127.0.0.1:8080"
cargo run
```

**Terminal 2 — client (PowerShell)**

Prefer `ConvertTo-Json` + `Invoke-RestMethod` / `Invoke-WebRequest` on Windows (avoids `curl.exe` quoting issues).

---

## Quick start: full workflow

Each step shows **JSON** (what the server expects) and **PowerShell** (recommended on Windows).

### 1) Create collection

Registers namespace `demo2`, dimension `4`, metric `cosine`.

JSON:

```json
{"name":"demo2","dimension":4,"metric":"cosine"}
```

PowerShell:

```powershell
$body = @{ name = "demo2"; dimension = 4; metric = "cosine" } | ConvertTo-Json -Compress
Invoke-RestMethod -Uri "http://localhost:8080/collection/create" -Method POST -ContentType "application/json" -Body $body
```

Response: `{"created":"demo2"}` or `{"exists":"demo2"}` if the name is already loaded from disk.

### 2) Insert vectors (+ WAL)

Each insert is appended to `data/wal.log` then applied to memory.

JSON:

```json
{
  "collection": "demo2",
  "records": [
    {"id":"item_abc","vector":[0.15,0.22,0.34,0.89],"metadata":{"category":"sports"}}
  ]
}
```

PowerShell:

```powershell
$body = @{
  collection = "demo2"
  records = @(
    @{
      id = "item_abc"
      vector = @(0.15, 0.22, 0.34, 0.89)
      metadata = @{ category = "sports" }
    }
  )
} | ConvertTo-Json -Depth 5 -Compress

Invoke-RestMethod -Uri "http://localhost:8080/vectors/insert" -Method POST -ContentType "application/json" -Body $body
```

Response: `{"inserted":1}`

Batch must have **1 to `YVDB_MAX_BATCH` records** (default 1024); empty or oversized batches return `invalid batch size`.

Vector length must match the collection dimension (4 here) or the server returns `vector dimension mismatch`.

### 3) Query → TOON

For **`probe_buckets`** (IVF search width) and **`mode":"energy"`**, see [POST `/vectors/query`](#post-vectorsquery) below.

JSON:

```json
{"collection":"demo2","vector":[0.15,0.22,0.34,0.89],"k":3}
```

PowerShell:

```powershell
$body = @{ collection = "demo2"; vector = @(0.15, 0.22, 0.34, 0.89); k = 3 } | ConvertTo-Json -Compress
(Invoke-WebRequest -Uri "http://localhost:8080/vectors/query" -Method POST -ContentType "application/json" -Body $body -UseBasicParsing).Content
```

Example response (`text/plain`):

```text
[yvdb_query_results]
fields: id, score, metadata
---
item_abc, 1.000, {"category":"sports"}
```

Use `-UseBasicParsing` on `Invoke-WebRequest` to skip PowerShell’s HTML parsing warning.

### 4) View (discovery, health, version)

Read-only GET routes; no body required.

| Path | Purpose |
|------|---------|
| `GET /` | Lists endpoint paths |
| `GET /healthz` | Liveness, uptime, and per-collection stats (`collections` array) |
| `GET /version` | Crate name and version |

PowerShell:

```powershell
Invoke-RestMethod -Uri "http://localhost:8080/" -Method GET
Invoke-RestMethod -Uri "http://localhost:8080/healthz" -Method GET
Invoke-RestMethod -Uri "http://localhost:8080/version" -Method GET
```

### 5) Restart → query without insert (persistence test)

1. **Terminal 1:** `Ctrl+C` to stop the server, then `cargo run` again.
2. **Terminal 2:** Run only the **query** PowerShell block from step 3 (no create/insert).

If you still see `item_abc`, WAL and/or snapshots restored your data from `data/`.

---

## HTTP API (active routes)

| Method | Path | Purpose |
|--------|------|---------|
| POST | `/collection/create` | Create a collection (name, dimension, metric). |
| POST | `/vectors/insert` | Insert or update records (WAL + memory). |
| POST | `/vectors/query` | Top-k search; response body is **TOON** text. |
| GET | `/` | Discovery JSON (lists endpoints). |
| GET | `/healthz` | Health check (JSON: `status`, `uptime_secs`, `collections`). |
| HEAD | `/healthz` | Same liveness as GET, no response body. |
| GET | `/version` | Package name and version. |

### POST `/collection/create`

JSON:

```json
{"name":"demo2","dimension":4,"metric":"cosine"}
```

PowerShell:

```powershell
$body = @{ name = "demo2"; dimension = 4; metric = "cosine" } | ConvertTo-Json -Compress
Invoke-RestMethod -Uri "http://localhost:8080/collection/create" -Method POST -ContentType "application/json" -Body $body
```

Response: `{"created":"demo2"}` or `{"exists":"demo2"}`.

Metrics: `cosine`, `l2` (or `euclidean`).

### POST `/vectors/insert`

JSON:

```json
{
  "collection": "demo2",
  "records": [
    {"id":"item_abc","vector":[0.15,0.22,0.34,0.89],"metadata":{"category":"sports"}}
  ]
}
```

PowerShell:

```powershell
$body = @{
  collection = "demo2"
  records = @(
    @{
      id = "item_abc"
      vector = @(0.15, 0.22, 0.34, 0.89)
      metadata = @{ category = "sports" }
    }
  )
} | ConvertTo-Json -Depth 5 -Compress

Invoke-RestMethod -Uri "http://localhost:8080/vectors/insert" -Method POST -ContentType "application/json" -Body $body
```

Response: `{"inserted":1}`

Batch must have **1 to `YVDB_MAX_BATCH` records** (default 1024); empty or oversized batches return `invalid batch size`.

Do not send a single top-level `id` / `vector` without `collection` and `records` (that is not this API).

### POST `/vectors/query`

Default query (omit `probe_buckets` — same as `"probe_buckets": 1`):

```json
{"collection":"demo2","vector":[0.15,0.22,0.34,0.89],"k":3}
```

#### `probe_buckets` (IVF search width)

When a collection has **more than 32 vectors**, yvdb builds IVF with **`IVF_NUM_BUCKETS`** centroids (constant in `src/store/mod.rs`, currently **4**). Each query may open **1 through that many** nearest buckets:

| `probe_buckets` | Behavior |
|-----------------|----------|
| `1` (default) | Fastest; search one nearest bucket. |
| `2` … `4` | Wider recall; more vectors scored per query. |
| `4` | Opens every IVF bucket (most work in IVF mode). |

Wider search example:

```json
{"collection":"demo2","vector":[0.15,0.22,0.34,0.89],"k":3,"probe_buckets":2}
```

The allowed max **`probe_buckets`** matches **`IVF_NUM_BUCKETS`** in code (both **4** today). That limit is **not** an env variable — change `IVF_NUM_BUCKETS` in `src/store/mod.rs` (e.g. to `8`) and rebuild to get 8 buckets and a max `probe_buckets` of `8`.

PowerShell (default):

```powershell
$body = @{ collection = "demo2"; vector = @(0.15, 0.22, 0.34, 0.89); k = 3 } | ConvertTo-Json -Compress
(Invoke-WebRequest -Uri "http://localhost:8080/vectors/query" -Method POST -ContentType "application/json" -Body $body -UseBasicParsing).Content
```

PowerShell (two buckets):

```powershell
$body = @{ collection = "demo2"; vector = @(0.15, 0.22, 0.34, 0.89); k = 3; probe_buckets = 2 } | ConvertTo-Json -Compress
(Invoke-WebRequest -Uri "http://localhost:8080/vectors/query" -Method POST -ContentType "application/json" -Body $body -UseBasicParsing).Content
```

Response (`text/plain`, default / one bucket):

```text
[yvdb_query_results]
fields: id, score, metadata
---
item_abc, 1.000, {"category":"sports"}
```

When `probe_buckets` is greater than `1` **and** IVF search ran, the body includes `probes: N` before `fields:`:

```text
[yvdb_query_results]
probes: 2
fields: id, score, metadata
---
item_abc, 1.000, {"category":"sports"}
```

#### Energy mode (hand-built based on Yann LeCun ideas)

Default ranking stays **similarity** (omit `mode` or `"mode":"similarity"`). For **energy** ranking (**lower total energy is better**), send the same **`POST /vectors/query`** JSON body as a normal query, plus **`"mode":"energy"`** and optional **`energy_rules`**.

`energy_rules` compare against each record's **`metadata`** object from **`POST /vectors/insert`** (keys such as `category` must exist on stored rows for require/avoid/coherence to bite). Omit `energy_rules` entirely and the server still runs energy mode with default penalties and greedy set search on **`energy_sim`** only.

Energy mode builds a **set of k results** as a configuration (LeCun-style: low energy = good). Implementation lives in `src/energy/mod.rs` (`pair_energy`, `greedy_energy_select`, `full_energy_select`).

##### Greedy set selection vs full set optimization

| | **Greedy (default, v0.2.0+)** | **Full (`"set_search":"full"`, v0.2.0)** |
|--|-------------------------------|------------------------------------------|
| **Idea** | Pick results **one at a time**; each step adds the row with lowest **marginal** energy given what is already picked | Score **every k-subset** and return the bundle with lowest **total** set energy |
| **Speed** | Fast — about **k** passes over the shortlist | Slow — combinations grow quickly as pool size and `k` increase |
| **Optimality** | Heuristic; a great first pick can block a cheaper bundle later | Best bundle for the defined set energy, when the pool is small enough to enumerate |
| **Teaching fit** | Default for this educational crate | Opt-in on small pools |

**Greedy flow (k = 2 example):**

```text
pool scored with energy_sim + energy_meta
step 1 → pick lowest pair energy alone                    → row A
step 2 → pick lowest (pair energy + coherence vs {A})     → row C (skip B if same category as A and coherence is costly)
return {A, C}
```

**Full optimization** compares whole bundles such as `{A,B}` vs `{A,C}` vs `{B,C}` and takes the minimum **set** energy. Send `"set_search":"full"` on `energy_rules`. Omit it, or send `"greedy"`, and the server keeps the step-by-step picker.

Full search runs only when the number of k-subsets is at most **10,000** (`FULL_SET_SEARCH_MAX_COMBINATIONS` in `src/energy/mod.rs`). A larger shortlist uses **greedy** for that query so the request stays short. Returned full-search rows are ordered by pair energy (`energy_sim + energy_meta`), then `id`. Coherence is charged in that same order.

**How to use** — minimal energy (no `energy_rules`):

```json
{"collection":"demo2","vector":[0.15,0.22,0.34,0.89],"k":3,"mode":"energy"}
```

**How to use** — IVF width plus energy (large collections only; `probe_buckets` is ignored when ≤ 32 vectors):

```json
{"collection":"demo2","vector":[0.15,0.22,0.34,0.89],"k":3,"probe_buckets":2,"mode":"energy"}
```

**How to use** — full `energy_rules` (contrast, set coherence, explicit set search):

```json
{
  "collection": "demo2",
  "vector": [0.15, 0.22, 0.34, 0.89],
  "k": 3,
  "mode": "energy",
  "energy_rules": {
    "set_search": "greedy",
    "require_metadata": { "category": "sports" },
    "avoid_metadata": { "status": "archived" },
    "unique_metadata_keys": ["category"],
    "penalty_per_violation": 5.0,
    "penalty_per_coherence_violation": 10.0
  }
}
```

To try exhaustive k-subset picking on a small shortlist, set **`"set_search":"full"`** inside `energy_rules` (same object as above).

| Field | Role |
|-------|------|
| `require_metadata` | Pair term: penalty when a required key is missing or unequal |
| `avoid_metadata` | Contrast term: penalty when a key equals a value you want to avoid |
| `unique_metadata_keys` | Set term: penalty when two picked rows share the same value for that key |
| `penalty_per_violation` | Weight for each require/avoid hit on a row |
| `penalty_per_coherence_violation` | Weight for each duplicate metadata value in the result set |
| `set_search` | `"greedy"` (default) or `"full"` (every k-subset, up to 10,000 combinations) |

PowerShell:

```powershell
$body = @{
  collection = "demo2"
  vector = @(0.15, 0.22, 0.34, 0.89)
  k = 3
  mode = "energy"
  energy_rules = @{
    set_search = "greedy"
    require_metadata = @{ category = "sports" }
    avoid_metadata = @{ status = "archived" }
    unique_metadata_keys = @("category")
    penalty_per_violation = 5.0
    penalty_per_coherence_violation = 10.0
  }
} | ConvertTo-Json -Compress -Depth 5
(Invoke-WebRequest -Uri "http://localhost:8080/vectors/query" -Method POST -ContentType "application/json" -Body $body -UseBasicParsing).Content
```

PowerShell (`set_search` full on a tiny pool):

```powershell
$body = @{
  collection = "demo2"
  vector = @(0.15, 0.22, 0.34, 0.89)
  k = 3
  mode = "energy"
  energy_rules = @{ set_search = "full" }
} | ConvertTo-Json -Compress -Depth 5
(Invoke-WebRequest -Uri "http://localhost:8080/vectors/query" -Method POST -ContentType "application/json" -Body $body -UseBasicParsing).Content
```

**How to use** — response TOON (`text/plain`). Header includes `mode: energy` and columns: `id`, `energy`, `energy_sim`, `energy_meta`, `energy_coherence`, `score`, `metadata`:

```text
[yvdb_query_results]
mode: energy
fields: id, energy, energy_sim, energy_meta, energy_coherence, score, metadata
---
item_abc, 0.120, 0.120, 0.000, 0.000, 0.880, {"category":"sports","status":"live"}
item_xyz, 0.550, 0.250, 0.000, 0.000, 0.750, {"category":"news","status":"live"}
```

(Example numeric values above are illustrative; your server fills them from real vectors and metadata.)

When IVF uses `probe_buckets` greater than `1`, an energy response may also include `probes: N` before `fields:` (same as similarity mode).

Total energy per picked row:

```text
energy = energy_sim + energy_meta + energy_coherence
```

- **energy_sim** — from the collection metric (cosine: `1 - similarity`; L2: distance).
- **energy_meta** — `penalty_per_violation` × (`require_metadata` misses + `avoid_metadata` hits).
- **energy_coherence** — `penalty_per_coherence_violation` × duplicate values for `unique_metadata_keys` already present in the picked set.

IVF / `probe_buckets` choose **which vectors get scored**; greedy set selection chooses **which k form a low-energy configuration**. The `score` column remains the similarity readout (larger is better) for debugging.


#### Behavior notes

- **≤ 32 vectors:** flat full scan; `probe_buckets` is ignored and no `probes:` line appears.
- **Invalid `probe_buckets`:** `0` or greater than `IVF_NUM_BUCKETS` returns `400` with `invalid probe_buckets`.
- **Duplicates:** the same `id` in two buckets is scored once.
- **Ties (similarity):** equal `score` values sort by `id` ascending.
- **Energy set search:** omitted `set_search` is greedy. `"full"` enumerates k-subsets up to 10,000 combinations, then uses greedy; see [Greedy set selection vs full set optimization](#greedy-set-selection-vs-full-set-optimization) above.
- **Energy ties:** equal marginal totals break by `id` ascending.
- **Energy default:** omitted `energy_rules` still uses greedy selection on `energy_sim` only (default penalties **5.0** when you do send `energy_rules` without penalty fields).
- **Invalid energy penalties:** `penalty_per_violation` or `penalty_per_coherence_violation` less than **0** returns `400` JSON (`bad_request`) with a short message; errors are **not** TOON.
- **No auto-expand:** the server does not automatically increase `probe_buckets` when results are empty; the client must send a higher value.

### GET view routes

| Path | Response |
|------|----------|
| `GET /` | JSON map of endpoint paths |
| `GET /healthz` | `{"status":"ok","uptime_secs":...,"collections":[...]}` |
| `GET /version` | `{"name":"yvdb","version":"0.2.0"}` |

PowerShell:

```powershell
Invoke-RestMethod -Uri "http://localhost:8080/" -Method GET
Invoke-RestMethod -Uri "http://localhost:8080/healthz" -Method GET
Invoke-RestMethod -Uri "http://localhost:8080/version" -Method GET
```

### Errors (JSON)

```json
{"code":"bad_request","message":"vector dimension mismatch"}
```

Codes: `bad_request`, `not_found`, `internal`, `timeout`, `method_not_allowed`, `payload_too_large`.

---

## Data and durability

While the server runs, all collections live in **RAM**. On disk:

| Path | Format | Role |
|------|--------|------|
| `data/wal.log` | JSON Lines | Every insert is logged; replayed after snapshots on startup. |
| `data/snapshots/snapshot-<unix>.bin` | `TOON` (4 bytes) + bincode | Periodic full snapshot (default every 30s). |

**Startup order:** load latest snapshot → replay WAL → serve requests.

**Stopping the server** clears memory but does **not** delete `data/` unless you remove it manually.

**Reset local data (fresh start):**

```powershell
Remove-Item -Force .\data\wal.log -ErrorAction SilentlyContinue
Remove-Item -Force .\data\snapshots\* -ErrorAction SilentlyContinue
```

**Note:** `POST /collection/create` only writes memory until a snapshot runs or you insert (inserts go to the WAL). For a clean persistence test, insert at least one record before restarting.

---

## Architecture (how modules connect)

```text
HTTP (Axum main.rs)
  → routes.rs handlers
    → Store (in-memory, src/store/mod.rs)
         → IVF: IVF_NUM_BUCKETS centroids + buckets; query uses probe_buckets (1..N)
    → Wal append on insert (src/persist/wal.rs)
  → snapshot.rs: bincode + TOON header → data/snapshots/*.bin
```

---

## Windows: sending JSON reliably

**Recommended:** hashtable + `ConvertTo-Json`:

```powershell
$body = @{ name = "demo2"; dimension = 4; metric = "cosine" } | ConvertTo-Json -Compress
Invoke-RestMethod -Uri "http://localhost:8080/collection/create" -Method POST -ContentType "application/json" -Body $body
```

**Alternative:** write a UTF-8 file (no BOM) and use `curl.exe --data-binary "@file.json"`.

Avoid `curl.exe -d "{\"name\":...}"` in PowerShell without `--%`; inner quotes are often stripped.

---

## Scoring

**Similarity mode (default)**

- `score` is larger-is-better.
- **cosine:** similarity in roughly `[-1, 1]` (1.0 = same direction).
- **l2:** `score = -distance` (closer vectors score higher).

**Energy mode** (`"mode":"energy"`)

- `energy` is **lower-is-better** (LeCun-style: low energy = good match).
- `energy_sim` + `energy_meta` + `energy_coherence` sum to `energy`; see [Energy mode](#energy-mode-hand-built-based-on-yann-lecun-ideas) under `POST /vectors/query`.
- `energy_rules.set_search` is `greedy` or `full`. `full` enumerates k-subsets up to 10,000 combinations.
- TOON still includes `score` (similarity readout, larger-is-better) beside energy columns for debugging.

`k == 0` is rejected. `k` greater than the number of records returns all available matches.

---

## Env variables

| Variable | Default | Meaning |
|----------|---------|---------|
| `YVDB_DATA_DIR` | `data` | WAL and snapshot folder. |
| `YVDB_BIND_ADDR` | `127.0.0.1:8080` | Listen address. |
| `YVDB_MAX_DIMENSION` | `4096` | Max vector length. |
| `YVDB_MAX_BATCH` | `1024` | Max records per insert request. |
| `YVDB_MAX_K` | `1000` | Max `k` per query. |
| `YVDB_SNAPSHOT_INTERVAL_SECS` | `30` | Snapshot interval. |
| `YVDB_SNAPSHOT_RETENTION` | `3` | Snapshots kept on disk. |
| `YVDB_SNAPSHOT_ON_SHUTDOWN` | `false` | Write a snapshot when the server exits. |
| `YVDB_WAL_ROTATE_MAX_BYTES` | `0` | WAL rotation size (0 = off). |
| `YVDB_MAX_REQUEST_BYTES` | `1048576` | Max HTTP body size. |
| `YVDB_REQUEST_TIMEOUT_MS` | `2000` | Request timeout. |

---

## Notes

- Educational project: not a distributed production database.
- Old nested routes (`/collections/{name}/upsert`, etc.) and the adaptive **heartbeat** (`min_score` relaxation) were removed in v0.1.2. Query-side **`probe_buckets`** widens IVF search; **`mode":"energy"`** (v0.2.0) adds hand-built energy ranking with contrast (`avoid_metadata`), set coherence (`unique_metadata_keys`), and **`set_search`** (`greedy` or `full`).
- IVF builds lazily after a collection has more than 32 vectors with **`IVF_NUM_BUCKETS`** buckets (currently **4** in `src/store/mod.rs`); smaller collections use flat search.

## TOON and JSON usage
- We send JSON on POST routes (/collection/create, /vectors/insert, /vectors/query), including mode and energy_rules.
- Output/answers are in TOON format to save tokens. POST /vectors/query answers in TOON (text/plain), not a JSON array of hits.
- Errors (bad dimension, invalid probe_buckets, bad energy penalties) come back as JSON, not TOON.
