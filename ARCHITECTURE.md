# Wayback Gap Detector — Architecture

## Overview

A CLI tool that compares a local URL list against Wayback Machine CDX API responses to find URLs that have not been archived.
It is distributed as a Python package that installs the `waygap` command.
Matching uses [surt](https://github.com/internetarchive/surt) keys, applied with identical settings to both the CDX `original` rows and the local URLs, and compares keys directly.
Only the `original` column is fetched from CDX (`fl=original`).
The cache is a single SQLite `.db` file. Fetching primarily uses pagination in parallel, falling back to sequential resumeKey fetches only when pagination is unavailable.

There are two key modes:

- **lenient (default)**: surt defaults (including `www`/`wwwN` removal, scheme dropping, and query sorting/lowercasing). CDX queries use `collapse=urlkey`.
- **strict** (`--no-ignore-www` / `--no-ignore-protocol`): applies `host_massage=False` / `with_scheme=True`. CDX queries use `collapse=original` (folds only consecutive duplicates of the same `original` spelling; distinct variants are kept).

Page-count queries (`showNumPages`) send the same `pageSize` and `collapse` as page fetches.

## Data flow

```mermaid
flowchart TD
    CLI["CLI arguments\nbuild_key_opts"] --> INPUT["Validate --input as UTF-8"]
    INPUT --> ENSURE["ensure_archived_db"]

    subgraph FETCH["CDX fetch phase"]
        ENSURE --> META{"meta check"}
        META -- "no --resume-key:\nmatch + complete" --> REUSE["Reuse cache\nno API calls"]
        META -- "no --resume-key:\nmismatch" --> REBUILD["Rebuild DB"]
        META -- "no --resume-key:\nmatch + incomplete" --> RESUME["Resume from the page before\nthe first missing page"]
        META -- "--resume-key:\nverified checkpoint matches" --> SEQ
        META -- "--resume-key:\notherwise" --> REJECT["CacheError\ncache not deleted or overwritten"]
        REBUILD --> NUM{"get_num_pages\nshowNumPages"}
        RESUME --> NUM
        NUM -- "page count available" --> PAR["fetch_page_rows × workers\n_fetch_pages_parallel"]
        NUM -- "HTTP 400 or 0 pages" --> SEQ["fetch_resumekey_rows\nsequential"]
        PAR --> NORM["_rows_to_keys\n_try_normalize_key (surt)"]
        NORM --> INS["insert_urls"]
        INS --> DONE_PAGES["mark_page_done\nset_completed"]
        SEQ --> STORE["_store_resumekey_rows\n_try_normalize_key + insert_urls"]
        STORE -- "generator ended normally" --> SEQ_DONE["set_completed"]
    end

    REUSE --> SCAN["scan_input_against_db\n(keyed by _try_normalize_key)"]
    DONE_PAGES --> SCAN
    SEQ_DONE --> SCAN

    subgraph CHECK["Matching phase (low memory)"]
        SCAN --> BATCH["batch_lookup_found"]
        BATCH --> W1["not_archived.txt"]
        BATCH --> W2["archived.txt\nonly with --output-archived"]
    end
```

## Table design (SQLite)

| Table | Definition | Purpose |
|---|---|---|
| `meta` | `(k TEXT PRIMARY KEY, v TEXT) WITHOUT ROWID` | Run parameters, `key_profile`, `completed` flag, `built_at` (UTC completion time), `mode`, `resume_key`, etc. Rebuilt automatically when parameters differ. `completed` is set to 1 only after the whole fetch finishes, so an interrupted fetch is never reused as complete. `built_at` is written atomically with completion, cleared when marked incomplete, and is not part of cache identity. `resume_key` is the request to retry after a failure or interruption, which `--resume-key` must match. |
| `archived` | `(key TEXT PRIMARY KEY) WITHOUT ROWID` | Set of surt keys only (`original` is not stored) |
| `pages_done` | `(page INTEGER PRIMARY KEY)` | Fetched page numbers, used to resume an interrupted fetch |

## Function reference

### Key generation (surt)

| Function | Description |
|---|---|
| `build_key_opts` | surt options for a run |
| `key_profile` | Stable fingerprint for cache identity |
| `normalize_key` | Converts a URL to a surt key |
| `_try_normalize_key` | Wraps `normalize_key` for every caller to handle URLs that surt cannot parse |
| `canonicalize_nodns` | Copy of `surt.GoogleURLCanonicalizer.canonicalize` that never sends DNS queries, so key generation stays offline |

### CDX API layer

| Function | Description |
|---|---|
| `_pause` | Waits for `seconds` in a way that stopping the fetch can interrupt |
| `_RateLimiter.wait` | Spaces calls at least `interval` seconds apart across threads |
| `_RateLimiter.pause` | Holds every caller's `wait()` for the given number of seconds |
| `make_session` | Creates the `Session` that sends CDX requests |
| `_cdx_get` | Sends one GET through the shared limiter and handles HTTP 429 |
| `_wait_after_5xx` | Waits before resending after a 5xx for `_get_with_retries` |
| `_cdx_params` | Builds request parameters shared by both fetch paths |
| `_split_resume_key` | Splits a trailing resumeKey off the raw response |
| `_strip_header` | Removes the header row (`urlkey`/`original`) at the start of a chunk |
| `_get_with_retries` | GET with retries |
| `get_num_pages` | Fetches the total page count via `showNumPages` |
| `fetch_page_rows` | Fetches one page |
| `fetch_resumekey_rows` | Generator for sequential resumeKey fetching |
| `_rows_to_keys` | Converts CDX rows into a list of surt keys |
| `_fetch_pages_parallel` | Fetches the given pages in a thread pool, keeping only a bounded number of pages in flight (see [Stopping a pagination fetch](#stopping-a-pagination-fetch)) |

### Orchestration and matching

| Function | Description |
|---|---|
| `_cache_error` | Builds a `CacheError` with the failed SQLite database's path and recovery guidance |
| `ensure_archived_db` | Determines reuse/resume/rebuild and builds the DB |
| `_store_resumekey_rows` | Inserts the keys of `fetch_resumekey_rows` rows in batches |
| `count_input_lines` | Counts total lines quickly for the `scan_input_against_db` progress bar |
| `scan_input_against_db` | Streams, keys, batch-queries, and incrementally writes the input |
| `main` | CLI entry point (argument parsing, `build_key_opts`, DB setup, matching, exit code) |

### Rate limiting and retries

Every CDX request goes through `_get_with_retries`, which sends it with
`_cdx_get`; `_cdx_get` waits on the module-level `_CDX_LIMITER`, which is
shared by every CDX request. The session from `make_session` sends each
request once, leaving connection errors and timeouts to `_get_with_retries`,
so that every resend waits on the limiter and the stop event. HTTP 429 is
left to `_cdx_get`, which pauses every CDX request, and 5xx to
`_get_with_retries`, which waits through `_wait_after_5xx`; a Retry-After on
a 5xx also pauses every CDX request.

### Stopping a pagination fetch

When a page fails, the consumer closes the generator, or Ctrl+C arrives,
`_fetch_pages_parallel` cancels the queued pages and sets a shared stop event:
workers waiting on the rate limiter (including a pause after HTTP 429) or
between retries end at once, and a request already in progress finishes and its result is discarded.

`ensure_archived_db` needs no extra handling: when an exception leaves its
`for` loop (for example Ctrl+C during `insert_urls`), CPython closes the
generator, which stops the work the same way.

### Stopping a sequential fetch

The generator and consumer share the current request key. On interruption,
rows already processed by the consumer are stored before that key is saved.
Resuming retries the interrupted response, so any rows not yet processed are
fetched again; cached keys deduplicate the rows already stored. A checkpoint
is never advanced to a response's next key while that response is still being
processed.
