# Wayback Gap Detector — Architecture

## Overview

A CLI tool that compares a local URL list against Wayback Machine CDX API responses to find URLs that have not been archived.
It is distributed as a Python package that installs the `waygap` command.
Matching uses [surt](https://github.com/internetarchive/surt) keys, applied with identical settings to both the CDX `original` rows and the local URLs, and compares keys directly.
Pagination fetches only the `original` column (`fl=original`); the resumeKey fallback also fetches `statuscode`.
The cache is a single SQLite `.db` file. Fetching primarily uses pagination in parallel, using sequential resumeKey fetches when explicitly selected, when pagination is unavailable, or to continue a stopped sequential fetch from its saved key.

There are two key modes:

- **lenient (default)**: surt defaults (including `www`/`wwwN` removal, scheme dropping, path lowercasing, and query sorting/lowercasing). Pagination queries use `collapse=urlkey`.
- **strict** (`--no-ignore-www` / `--no-ignore-protocol` / `--no-ignore-case`): applies `host_massage=False` / `with_scheme=True` / `path_lowercase=False, query_lowercase=False`, respectively. Pagination queries use `collapse=original` (folds only consecutive duplicates of the same `original` spelling; distinct variants are kept).

Page-count queries (`showNumPages`) send the same `pageSize` and `collapse` as page fetches.

## Data flow

```mermaid
flowchart TD
    CLI["CLI arguments\nbuild_key_opts"] --> INPUT["Validate UTF-8 input and distinct files"]
    INPUT --> OUTPUT["Check --output and --output-archived\ncan be written"]
    OUTPUT --> ENSURE["ensure_archived_db"]

    subgraph FETCH["CDX fetch phase"]
        ENSURE --> OPEN{"Cache file after handling --refresh"}
        OPEN -- "absent or empty" --> INIT["Create cache tables"]
        INIT --> META{"meta check"}
        OPEN -- "nonempty" --> TABLES{"All required tables present?"}
        TABLES -- "no" --> STOP["Stop without changing the DB\nsuggest another --cache"]
        TABLES -- "yes" --> META
        META -- "match + complete" --> REUSE["Reuse cache\nno API calls"]
        META -- "mismatch" --> REFUSE["Stop without changing cache\nrequire --refresh or another --cache"]
        META -- "empty metadata" --> REBUILD["Build DB"]
        META -- "match + incomplete,\nno verified saved key" --> CHOOSE
        META -- "match + incomplete +\nverified saved key" --> SEQ
        REBUILD --> CHOOSE{"--fetch-mode sequential?"}
        CHOOSE -- "yes" --> SEQ
        CHOOSE -- "no" --> NUM{"get_num_pages\nshowNumPages"}
        NUM -- "page count available:\nresume from page checkpoints" --> PAR["fetch_page_rows × workers\n_fetch_pages_parallel"]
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
| `meta` | `(k TEXT PRIMARY KEY, v TEXT) WITHOUT ROWID` | Run parameters, `key_profile`, `completed` flag, `built_at` (UTC completion time), `mode`, `resume_key`, etc. Replacement requires explicit `--refresh` when identity parameters or the schema differ. `completed` is set to 1 only after the whole fetch finishes, so an interrupted fetch is never reused as complete. `built_at` is written atomically with completion, cleared when marked incomplete, and is not part of cache identity. `resume_key` is the request a stopped resumeKey fetch resumes from when it is run again; it counts as verified only with `mode` = `resumekey` and the current fetch version (`resumekey_v`). |
| `archived` | `(key TEXT PRIMARY KEY) WITHOUT ROWID` | Set of surt keys only (`original` is not stored) |
| `pages_done` | `(page INTEGER PRIMARY KEY)` | Fetched page numbers, used to resume an interrupted fetch |

The `page_size` entry in `meta` is required. Matching against completed results
uses only the stored URL keys, so the page size can differ. Continuing a fetch
requires the original page size to preserve page boundaries. This also applies
to completed resumeKey caches with an outdated or missing `resumekey_v`, which
must be fetched again because they may be incomplete.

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
| `_backdate_resume_key` | Rebuilds a resumeKey one second earlier so that the server also returns the row the key names |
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
| `_store_resumekey_rows` | Stores the keys of `fetch_resumekey_rows` rows and the key to resume the fetch from |
| `check_output_writable` | Checks that an output file can be written |
| `count_input_lines` | Counts nonblank input lines for the matching progress bar |
| `_check_distinct_files` | Checks that the input, outputs and cache refer to separate files |
| `scan_input_against_db` | Streams, keys, batch-queries, and incrementally writes the input |
| `main` | CLI entry point (argument parsing, `build_key_opts`, DB setup, matching, exit code) |

The CLI checks for file conflicts before setting up the cache or fetching CDX data. The scan checks again before opening the outputs so it also protects direct callers and catches paths that changed during the fetch.

Regular file results are staged on disk until matching succeeds. Before truncating any output, the scan checks that each destination filesystem has free space for all its staged results. Each result's size is rounded to the destination filesystem's allocation unit before summing. This is a space estimate, not a reservation against concurrent writes or additional filesystem overhead. If copying fails, the error identifies the retained staging file for that output. FIFOs and other special files are flushed after each batch.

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

`fetch_page_rows` propagates page request failures as `PageRequestError` so
`main` can distinguish them from other CDX errors and explain how to retry.

When a page fails, the consumer closes the generator, or Ctrl+C arrives,
`_fetch_pages_parallel` cancels the queued pages and sets a shared stop event:
workers waiting on the rate limiter (including a pause after HTTP 429) or
between retries end at once, and a request already in progress finishes and its result is discarded.

`ensure_archived_db` needs no extra handling: when an exception leaves its
`for` loop (for example Ctrl+C during `insert_urls`), CPython closes the
generator, which stops the work the same way.

### Stopping a sequential fetch

After the last row of each response and before the next request,
`fetch_resumekey_rows` has `_store_resumekey_rows` store the pending rows and
save the response's next key as `resume_key`. The saved key never runs ahead
of the stored rows, so any stop, even a forced exit, leaves a key to resume
from, and running the same command again continues from it without
`showNumPages`. A stopped run writes no key; `main` picks the hint from the
last key `_store_resumekey_rows` saved and whether a key save was in progress,
both carried on the exception instead of read back from the cache. Resuming
retries the response after the saved key; cached keys deduplicate the rows
fetched again.

### Sending a resumeKey

The CDX server starts the next response after the row a resumeKey names, so
`fetch_resumekey_rows` sends each recognized key moved one second earlier by
`_backdate_resume_key`. Only the request carries the moved key: the saved
checkpoint and the logged keys keep the server's key, and a resumed fetch
moves the saved key when it sends it.

### Filtering a resumeKey fetch

`fetch_resumekey_rows` sends neither `filter` nor `collapse`, so that `limit`
counts every capture: with them, `limit` counts only the rows left after
filtering, and rows go missing where a long range has few rows to return. It
keeps the HTTP 200 rows itself, and the same URL comes back once per capture;
the `archived` primary key keeps one key for each.

### Choosing sequential fetching

The fetch mode is not part of cache identity. A completed matching cache is reused
regardless of the selected mode. Switching to sequential fetching preserves stored
URLs and `pages_done`; only pagination reads those page checkpoints.
