# AGENTS.md

## Overview

Wayback Gap Detector is a CLI tool that finds URLs in a local list that are
not archived in the Wayback Machine. The code lives in `waygap.py` and the
tests in `test_waygap.py`. See [ARCHITECTURE.md](ARCHITECTURE.md) for the
internal design and [README.md](README.md) for usage.

## Commands

```bash
uv sync                                   # install dependencies
uv run pytest                             # tests
uv run ruff check .                       # lint
uv run ruff format --check .              # format check
uv run basedpyright                       # type check
```

All of these must pass before a change is complete (CI runs the same commands).

## Rules

- Tests must not make external network calls; mock all API requests.
- When changing dependencies, update `pyproject.toml` and `uv.lock` together.
- Keep `README.md` and `README_ja.md` in sync; update both together.
- `README.md` covers what users do, what they get, and what to do next when
  a run stops. Leave out what the logs and error messages already tell them,
  such as wait times, conditions and message wording.
- `ARCHITECTURE.md` covers the data flow, the cache schema and the roles
  of key functions. Update existing descriptions when a change makes them
  inaccurate. Add new material only when needed to understand the design.
  Limit the flowchart to the main steps and architecturally significant
  branches. For behavior that spans functions, add an explanation outside
  the function table only when needed to clarify a design decision or a
  constraint that future changes must preserve.
  Leave function-level details (signatures, edge cases, log wording, retry
  counts) to the code, adding docstrings or comments only where the code
  alone is unclear.
- In the `ARCHITECTURE.md` function table, each row is one sentence saying
  what the function is for. Do not add return values, exceptions, conditions
  ("only when", "on HTTP 400") or lists of cases.
- Add docstrings or comments only where the code alone is unclear; names
  and type annotations count as code. Examples: reasons and external
  constraints; return values, exceptions and conditions that callers rely
  on; ordering that spans several places; the source and license of copied
  code. Do not restate the code or names. The existing section banners
  (`# ====`) may stay, but do not add new ones.

## Commits

Conventional Commits `type: subject`. Subject in English.
