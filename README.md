# Wayback Gap Detector

A command-line tool that detects, in one go, which of a large number of URLs on a specific domain have **not** been archived in the [Wayback Machine](https://web.archive.org/).

---

## Features

- **Check large URL lists**: Fetches the archived URLs for the given domain in bulk through the Wayback Machine CDX API and matches them against your local list. Because it does not query URLs one by one, and matching does not hold the list in memory, it also suits lists of millions or tens of millions of URLs.
- **Match despite different spellings**: Treats URLs as the same even when they differ in scheme, a leading `www.`, a trailing slash, query order, percent-encoding and so on (you can also choose to distinguish scheme, `www.`, and path/query case).
- **Reuse fetched results**: The fetched list is saved in a cache, so as long as `TARGET_URL` and the settings stay the same, later runs match without querying again, even with a different list. If a fetch stops partway, it can resume where it left off.
- **Get results as text files**: Writes the unarchived URLs one per line, with the same spelling and order as in your list. Archived URLs can also be written to a separate file.

---

## Requirements

- Python 3.11+ (tested on 3.11 and 3.15)

---

## Installation

Install from PyPI with [uv](https://docs.astral.sh/uv/) or [pipx](https://pipx.pypa.io/):

```bash
uv tool install wayback-gap-detector
# or
pipx install wayback-gap-detector
```

To update, run `uv tool upgrade wayback-gap-detector` or `pipx upgrade wayback-gap-detector`.

You can also install it with `python -m pip install wayback-gap-detector` in a virtual environment (add `--upgrade` to update).

---

## Usage

```
waygap TARGET_URL [OPTIONS]
```

`TARGET_URL` is a wildcard URL passed to the CDX API (e.g. `https://example.com/blog/*`).

A run checks only the URLs within `TARGET_URL`. Any URL outside it in the input list (such as a URL on another domain) is written to the unarchived output, even if it is archived.

For a list that spans several domains, split it into one input file per domain and run once per domain, changing `TARGET_URL` and `--output` (and `--output-archived`, if you use it) each time (using a separate `--cache` per domain also lets each cache be reused next time). If each domain has only a few URLs, another tool that can check a list of mixed domains as is (such as Save Page Now for Google Sheets) is a better fit.

### Options

| Option | Default | Description |
|--------|---------|-------------|
| `--ignore-protocol` | enabled | Treat `http` and `https` as equivalent (keys are scheme-less by default) |
| `--no-ignore-protocol` | — | Distinguish `http` from `https` (fetches every variant; can be slower) |
| `--ignore-www` | enabled | Treat `www.example.com` / `www2.example.com` etc. as equivalent (leading `www`/`wwwN.` removed) |
| `--no-ignore-www` | — | Distinguish `www.example.com` from `example.com` (fetches every variant; can be slower) |
| `--ignore-case` | enabled | Ignore case in paths and query names/values (host names are always case-insensitive) |
| `--no-ignore-case` | — | Preserve path and query case (fetches every variant; can be slower) |
| `--input FILE` | `urls.txt` | Path to the local URL list file |
| `--output FILE` | `not_archived.txt` | Output file for unarchived URLs |
| `--cache FILE` | `archived_cdx.db` | Cache file for CDX results (SQLite) |
| `--refresh` | — | Ignore and rebuild the existing cache |
| `--no-cache` | — | Use a temporary database (do not reuse or keep) |
| `--fetch-mode MODE` | `auto` | Choose pagination with fallback (`auto`) or sequential fetching (`resume-key`) |
| `--page-size N` | *(server default)* | CDX pagination page size (on web.archive.org the default is 1 zipnum block per page) |
| `--workers N` | `2` | Parallel page fetch workers (requests are capped at one every 2.5 s across all workers) |
| `--batch-size N` | `500` | URL lookup batch size for DB scan |
| `--output-archived [FILE]` | `archived.txt` | Also write archived URLs (the matched local input lines) to a file |
| `--resume-key KEY` | *(none)* | Resume an interrupted `resumeKey` fetch (pagination mode resumes automatically) |
| `--limit N` | *(server default)* | Chunk size per request for `resumeKey` sequential fetch only (pagination mode ignores it) |
| `--version` | — | Show the program version and exit |
| `-v`, `--verbose` | — | Enable DEBUG-level logging |

---

## Examples

### Basic usage

Fetch all CDX records for `https://example.com/blog/*` and write URLs not found in the archive to `not_archived.txt`:

```bash
waygap "https://example.com/blog/*" --input urls.txt
```

### Custom cache and output files

```bash
waygap "https://example.com/blog/*" \
  --input urls.txt \
  --cache my_cache.db \
  --output missing.txt
```

Completed caches are reused until you pass `--refresh`. Use `--refresh` to
include URLs archived since the cache was built.

For unexpected errors, add `-v` to include a traceback for troubleshooting.

### Choose how to fetch

The default `--fetch-mode auto` uses pagination and falls back to sequential
resumeKey requests when pagination is unavailable. To choose sequential
fetching without probing pagination:

```bash
waygap "https://example.com/blog/*" --fetch-mode resume-key
```

Completed caches with matching settings are reused in either mode. Use
`--refresh` to fetch again. Switching an unfinished pagination cache to
`resume-key` keeps its stored URLs and starts sequential fetching from the
beginning. `--workers` and `--page-size` tune pagination requests only;
`--limit` controls sequential chunk size.

### Resume an interrupted fetch

Pagination mode (the default) resumes automatically: completed pages are
recorded in the cache database, so re-running the same command continues
where it left off. No manual cleanup is needed; use `--refresh` only when you
want to rebuild the cache from scratch.

`--resume-key` is only needed for the `resumeKey` path (chosen with `--fetch-mode resume-key` or used when the
server does not support pagination): if a sequential run stops mid-way, use the
`--resume-key` option that the tool logs to the same command.

---

## Input file format

`urls.txt` (or the file specified via `--input`) must be UTF-8 and contain one URL per line:

```
https://example.com/blog/post-1
https://example.com/blog/post-2
https://example.com/blog/post-3
```

Blank lines are ignored.

An input line whose URL cannot be converted into a surt key (for example, one with a port above 65535) is written to the unarchived output.

---

## How URLs are matched (surt keys)

Both the CDX responses and your local URL list are converted into **surt
keys** with an identical set of flags ([surt](https://github.com/internetarchive/surt)),
e.g. `https://www.example.com/blog/post-1/` becomes `com,example)/blog/post-1`.
With the default settings, a leading `www.` (or `www2.` etc.) is removed
from the host and a trailing slash is dropped, so those spellings share
one key.

**Lenient mode (default)** passes surt's own defaults, which are the same
canonicalization family that CDX uses for `urlkey`:

- `http`/`https` merged (keys are scheme-less)
- `www.example.com`, `www2.example.com` … have the leading `www`/`wwwN.`
  removed and share the key of `example.com`
- paths lowercased; query params sorted alphabetically and lowercased
- percent-encodings decoded (`%7E` → `~`), IDN hosts punycoded (`xn--…`),
  fragments/userinfo stripped, default ports removed

**Strict mode** (any of `--no-ignore-www`, `--no-ignore-protocol`, or
`--no-ignore-case`) keeps the selected distinctions instead. It fetches more
rows, so it can be slower than lenient mode.
Example: with `--no-ignore-www`, `http://www.a.com/p` becomes
`com,a,www)/p` (by default it is `com,a)/p`).
With `--no-ignore-case`, `/Page?Q=Value` differs from `/page?q=value`;
host names remain case-insensitive.

---

## Development

This project uses [uv](https://docs.astral.sh/uv/). `uv sync` creates `.venv`
and installs the tool and all dependencies (and Python itself, if needed).
Run the tool from the checkout with `uv run waygap ...`.

```bash
uv sync
uv run pytest                           # tests (no network access; API calls are mocked)
uv run ruff check .                     # lint
uv run ruff format --check .            # format check
uv run basedpyright                     # type check
```

CI runs the same checks.
The version is defined only in `waygap.py` as `__version__`. Run `uv build` to
build the wheel and source archive. For the internal design, see [ARCHITECTURE.md](https://github.com/nabikita3974/wayback-gap-detector/blob/main/ARCHITECTURE.md). To skip
formatting commits in `git blame`, run
`git config blame.ignoreRevsFile .git-blame-ignore-revs`.

Issues and pull requests are welcome; please keep each PR to one logical change.

---

## Contributors

- [nabikita3974](https://github.com/nabikita3974)
- [abhinavrastogi2627](https://github.com/abhinavrastogi2627)
- [imshah-id](https://github.com/imshah-id)

---

## Acknowledgements

- [Internet Archive](https://archive.org/) for the Wayback Machine and its CDX API
- [surt](https://github.com/internetarchive/surt) for URL canonicalization
- [wayback](https://github.com/edgi-govdata-archiving/wayback) by EDGI, whose release notes documented the CDX API rate limit

---

## License

This project is licensed under **AGPL-3.0-or-later**
([GNU Affero General Public License v3 or later](https://www.gnu.org/licenses/agpl-3.0.html)).

It depends on [surt](https://github.com/internetarchive/surt), which is
licensed under AGPL-3.0-or-later; distributing this tool together with
that dependency requires the combined work to carry the same license.
