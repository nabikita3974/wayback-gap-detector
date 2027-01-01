"""
Wayback Gap Detector - Unit Tests
Tests for each feature of waygap.py.

Key expectations are pinned literal strings verified against surt 0.3.1
with the DNS-free canonicalizer chain (canonicalize_nodns + ia_canonicalize).
Numeric-shaped hosts are covered explicitly (they are the only place
where our keys intentionally diverge from surt's gethostbyname_ex path).
"""

import _thread
import base64
import concurrent.futures
import contextlib
import errno
import gc
import io
import json
import logging
import os
import re
import shutil
import sqlite3
import stat
import tempfile
import threading
import time
import unittest
import weakref
import zlib
from datetime import UTC, datetime, timedelta
from http.client import RemoteDisconnected
from pathlib import Path, PureWindowsPath
from unittest.mock import MagicMock, patch
from urllib.parse import unquote

import pytest
import requests
from requests.adapters import HTTPAdapter
from surt import surt as upstream_surt
from urllib3.connectionpool import HTTPConnectionPool
from urllib3.exceptions import NewConnectionError, ProtocolError, ReadTimeoutError

import waygap
from waygap import (
    CDX_COLLAPSE,
    CDX_COLLAPSE_STRICT,
    CDX_FILTER,
    CDX_FL,
    DB_SCHEMA_VERSION,
    DEFAULT_WORKERS,
    RESUMEKEY_FETCH_VERSION,
    USER_AGENT,
    CacheError,
    CDXAPIError,
    InputFileError,
    __version__,
    _backdate_resume_key,
    _cdx_params,
    _get_with_retries,
    _RateLimiter,
    _split_resume_key,
    archived_columns,
    build_key_opts,
    count_archived,
    ensure_archived_db,
    expected_meta,
    fetch_page_rows,
    fetch_resumekey_rows,
    get_num_pages,
    insert_urls,
    key_profile,
    main,
    mark_page_done,
    normalize_key,
    open_db,
    read_meta,
    scan_input_against_db,
    write_meta,
)


def _json_response(payload):
    """Build a mocked requests.Response returning `payload` as JSON."""
    m = MagicMock()
    body = json.dumps(payload).encode("utf-8")
    m.content = body
    m.text = json.dumps(payload) if not isinstance(payload, int) else str(payload)
    m.headers = {"Content-Type": "application/json"}
    m.status_code = 200
    m.json.return_value = payload
    m.raise_for_status.return_value = None
    return m


def _resumekey_json_response(payload):
    """Model rows returned by the unfiltered resumeKey request."""
    if not isinstance(payload, list) or not payload or payload[0] != ["original"]:
        return _json_response(payload)
    converted = [["original", "statuscode"]]
    after_separator = False
    for row in payload[1:]:
        if row == []:
            after_separator = True
            converted.append(row)
        elif not after_separator and isinstance(row, list) and len(row) == 1:
            converted.append([row[0], "200"])
        else:
            converted.append(row)
    return _json_response(converted)


def _status_response(status, headers=None):
    """Build a mocked requests.Response with an empty body and `status`."""
    m = MagicMock()
    m.status_code = status
    m.headers = dict(headers or {})
    m.content = b""
    m.text = ""
    m.raise_for_status.side_effect = requests.exceptions.HTTPError(
        f"{status} Client Error", response=m
    )
    return m


@pytest.fixture(autouse=True)
def _no_cdx_throttle(monkeypatch):
    """Disable the CDX request interval so tests do not sleep."""
    monkeypatch.setattr(waygap, "_CDX_LIMITER", _RateLimiter(0))


@contextlib.contextmanager
def _join_new_threads(timeout: float = 10.0):
    """Wait for the non-daemon threads started inside the block to finish.

    Page fetch workers may outlive the call that started them, so a test
    must wait for them before leaving its mock patches (a late worker would
    run the real fetch) or starting the next run.
    """
    before = set(threading.enumerate())
    try:
        yield
    finally:
        new = [t for t in threading.enumerate() if t not in before and not t.daemon]
        for t in new:
            t.join(timeout)
        alive = [t.name for t in new if t.is_alive()]
        if alive:
            raise AssertionError(f"threads still running: {alive}")


class TestBuildKeyOpts(unittest.TestCase):
    """Tests for the lenient/strict flag mapping into surt options."""

    def test_default_is_lenient(self):
        self.assertEqual(build_key_opts(True, True), {})

    def test_no_ignore_protocol_keeps_scheme(self):
        self.assertEqual(build_key_opts(False, True), {"with_scheme": True})

    def test_no_ignore_www_keeps_www(self):
        self.assertEqual(build_key_opts(True, False), {"host_massage": False})

    def test_no_ignore_both(self):
        self.assertEqual(
            build_key_opts(False, False),
            {"host_massage": False, "with_scheme": True},
        )

    def test_key_profile_stable(self):
        self.assertEqual(key_profile({}), "surt-default")
        self.assertEqual(
            key_profile({"host_massage": False}), "surt:host_massage=False"
        )
        self.assertEqual(
            key_profile({"host_massage": False, "with_scheme": True}),
            "surt:host_massage=False,with_scheme=True",
        )


class TestNormalizeKey(unittest.TestCase):
    """Tests for surt-key normalization (lenient mode: surt defaults)."""

    def test_blank_inputs_map_to_sentinel(self):
        self.assertEqual(normalize_key(""), "-")
        self.assertEqual(normalize_key("   "), "-")

    def test_readme_example(self):
        self.assertEqual(
            normalize_key("http://archive.org/goo/?a=2&b&a=1"),
            "org,archive)/goo?a=1&a=2&b",
        )

    def test_whitespace_and_case(self):
        self.assertEqual(
            normalize_key("  HTTPS://Example.com/Path  "), "com,example)/path"
        )

    def test_multipart_host_target(self):
        self.assertEqual(
            normalize_key("https://blog.example.net/articles/2024/hello/"),
            "net,example,blog)/articles/2024/hello",
        )

    def test_fragment_removed(self):
        self.assertEqual(normalize_key("http://a/b#frag"), "a)/b")

    def test_userinfo_removed(self):
        self.assertEqual(normalize_key("http://u:p@a/b"), "a)/b")

    def test_default_port_removed(self):
        self.assertEqual(normalize_key("http://example.com:80/x"), "com,example)/x")

    def test_non_default_port_kept(self):
        self.assertEqual(
            normalize_key("http://example.com:8080/x"), "com,example:8080)/x"
        )

    def test_www_massaged(self):
        self.assertEqual(normalize_key("http://www.example.com/"), "com,example)/")

    def test_wwwN_massaged(self):
        self.assertEqual(
            normalize_key("https://www2.example.com/Deep/Path"),
            "com,example)/deep/path",
        )

    def test_query_sorted_and_lowercased(self):
        self.assertEqual(
            normalize_key("https://example.com/page?Z=3&A=1"),
            "com,example)/page?a=1&z=3",
        )

    def test_query_valueless_and_duplicate_preserved(self):
        self.assertEqual(
            normalize_key("http://a.com/p?b=2&a=1&foo&foo=1"),
            "com,a)/p?a=1&b=2&foo&foo=1",
        )

    def test_query_blank_removed(self):
        self.assertEqual(
            normalize_key("https://example.com/page?"), "com,example)/page"
        )

    def test_percent_decoding(self):
        self.assertEqual(
            normalize_key("https://example.com/%7Euser/test"), "com,example)/~user/test"
        )
        # %2F is decoded to "/" by surt (documented, non-reversible).
        self.assertEqual(normalize_key("https://example.com/x%2fY"), "com,example)/x/y")

    def test_root_query_kept(self):
        self.assertEqual(normalize_key("http://a/?x=1"), "a)/?x=1")

    def test_dot_segments(self):
        self.assertEqual(normalize_key("http://a/x/../y"), "a)/y")

    def test_repeated_slash_collapsed(self):
        self.assertEqual(normalize_key("http://a.example.com//"), "com,example,a)/")

    def test_session_id_query_stripped(self):
        # Upstream wart: the leading "&" is kept verbatim after the strip.
        self.assertEqual(
            normalize_key("http://a/p?y=2&jsessionid=ABCDEF0123456789ABCDEF0123456789"),
            "a)/p?&y=2",
        )

    def test_asp_session_id_query_stripped(self):
        self.assertEqual(
            normalize_key(
                "http://a/p?x=1&ASPSESSIONIDABCDEFGH=AAAAAAAAAAAAAAAAAAAAHHHH"
            ),
            "a)/p?&x=1",
        )

    def test_cfid_cftoken_stripped(self):
        self.assertEqual(normalize_key("http://a/p?cfid=1&cftoken=2"), "a)/p")

    def test_idn_host_punycoded(self):
        self.assertEqual(
            normalize_key("http://日本.example.com/テスト"),
            "com,example,xn--wgv71a)/%e3%83%86%e3%82%b9%e3%83%88",
        )

    def test_valid_ipv4_reversed(self):
        self.assertEqual(normalize_key("http://1.2.3.4/x"), "4,3,2,1)/x")

    def test_all_digit_host_masked(self):
        self.assertEqual(normalize_key("http://989137925/x"), "5,12,245,58)/x")

    def test_invalid_numeric_dotted_host_no_dns(self):
        """Numerically shaped non-IPs pass through without any DNS query."""
        with patch(
            "socket.gethostbyname_ex",
            side_effect=AssertionError("DNS lookup attempted"),
        ):
            self.assertEqual(normalize_key("http://123.456.78.9/x"), "9,78,456,123)/x")
            self.assertEqual(normalize_key("http://07.0.0.1/x"), "1,0,0,07)/x")

    def test_parity_with_upstream_surt(self):
        """Lenient keys must equal upstream surt (default canonicalizer).

        The corpus is restricted to ordinary hosts because upstream fires
        socket.gethostbyname_ex() on numeric-shaped ones.
        """
        corpus = [
            "http://archive.org/goo/?a=2&b&a=1",
            "  HTTPS://Example.com/Path  ",
            "https://blog.example.net/articles/2024/hello/",
            "http://www.example.com/",
            "https://www2.example.com/Deep/Path",
            "https://example.com/page?name=John&Doe",
            "https://example.com/%7Euser/test",
            "http://a.com/p?b=2&a=1&foo&foo=1",
            "http://日本.example.com/テスト",
            "http://a/x/../y",
            "http://example.com:8080/x",
        ]
        for u in corpus:
            with self.subTest(url=u):
                self.assertEqual(normalize_key(u), upstream_surt(u))


class TestNormalizeKeyStrict(unittest.TestCase):
    """Tests for strict-mode keys (non-default surt flags)."""

    def test_strict_www_kept(self):
        opts = build_key_opts(True, False)
        self.assertEqual(normalize_key("http://www.a.com/p", opts), "com,a,www)/p")
        self.assertEqual(
            normalize_key("HTTP://WWW.EXAMPLE.COM/Path?a=1", opts),
            "com,example,www)/path?a=1",
        )

    def test_strict_scheme_kept(self):
        opts = build_key_opts(False, True)
        self.assertEqual(normalize_key("HTTPS://a/x", opts), "https://(a)/x")
        self.assertEqual(
            normalize_key("https://help.example.org/", opts),
            "https://(org,example,help)/",
        )
        self.assertEqual(normalize_key("HTTP://a/p", opts), "http://(a)/p")

    def test_strict_both(self):
        opts = build_key_opts(False, False)
        self.assertEqual(
            normalize_key("http://www.a.com/p", opts), "http://(com,a,www)/p"
        )

    def test_lenient_merges_what_strict_keeps(self):
        lenient = normalize_key("http://www.a.com/p")
        strict = normalize_key("http://www.a.com/p", build_key_opts(True, False))
        self.assertEqual(lenient, "com,a)/p")
        self.assertEqual(strict, "com,a,www)/p")
        self.assertNotEqual(lenient, strict)


class TestCdxParams(unittest.TestCase):
    def test_page_params_lenient(self):
        p = _cdx_params(
            "http://example.com/*", page=0, page_size=None, collapse=CDX_COLLAPSE
        )
        self.assertEqual(
            p,
            {
                "url": "http://example.com/*",
                "output": "json",
                "filter": CDX_FILTER,
                "fl": CDX_FL,
                "showResumeKey": "true",
                "page": 0,
                "collapse": "urlkey",
            },
        )
        self.assertNotIn("limit", p)
        self.assertNotIn("pageSize", p)
        self.assertNotIn("resumeKey", p)

    def test_page_params_strict_uses_original_collapse(self):
        p = _cdx_params(
            "http://example.com/*", page=3, page_size=500, collapse=CDX_COLLAPSE_STRICT
        )
        self.assertEqual(p["collapse"], "original")
        self.assertEqual(p["page"], 3)
        self.assertEqual(p["pageSize"], 500)

    def test_resume_params_limit_optional(self):
        p = _cdx_params("http://example.com/*", limit=None, collapse=CDX_COLLAPSE)
        self.assertNotIn("limit", p)
        p2 = _cdx_params("http://example.com/*", limit=100, collapse=None)
        self.assertEqual(p2["limit"], 100)
        self.assertNotIn("collapse", p2)

    def test_fetch_page_rows_uses_params(self):
        with patch("requests.Session") as mock_session_cls:
            mock_session = mock_session_cls.return_value
            resp = _json_response([["original"], ["http://a.example/"]])
            mock_session.get.return_value = resp
            fetch_page_rows(
                "http://example.com/*", 0, None, CDX_COLLAPSE, mock_session, {}
            )
            params = mock_session.get.call_args.kwargs["params"]
            self.assertEqual(params["collapse"], "urlkey")
            self.assertNotIn("limit", params)
            self.assertEqual(params["showResumeKey"], "true")

            fetch_page_rows(
                "http://example.com/*", 1, None, CDX_COLLAPSE_STRICT, mock_session, {}
            )
            params = mock_session.get.call_args.kwargs["params"]
            self.assertEqual(params["collapse"], "original")

    def test_get_num_pages_params_lenient(self):
        with patch("requests.Session") as mock_session_cls:
            mock_session = mock_session_cls.return_value
            mock_session.get.return_value = _json_response(5)
            n = get_num_pages(
                "http://example.com/*", None, CDX_COLLAPSE, mock_session, {}
            )
            self.assertEqual(n, 5)
            params = mock_session.get.call_args.kwargs["params"]
            self.assertEqual(
                params,
                {
                    "url": "http://example.com/*",
                    "filter": CDX_FILTER,
                    "showNumPages": "true",
                    "collapse": "urlkey",
                },
            )

    def test_get_num_pages_params_page_size_and_strict(self):
        with patch("requests.Session") as mock_session_cls:
            mock_session = mock_session_cls.return_value
            mock_session.get.return_value = _json_response(9)
            n = get_num_pages(
                "http://example.com/*", 3, CDX_COLLAPSE_STRICT, mock_session, {}
            )
            self.assertEqual(n, 9)
            params = mock_session.get.call_args.kwargs["params"]
            self.assertEqual(params["collapse"], "original")
            self.assertEqual(params["pageSize"], 3)

    def test_get_num_pages_none_on_http_400(self):
        with patch("requests.Session") as mock_session_cls:
            mock_session = mock_session_cls.return_value
            mock_session.get.return_value = _status_response(400)
            self.assertIsNone(
                get_num_pages(
                    "http://example.com/*", None, CDX_COLLAPSE, mock_session, {}
                )
            )


class TestExceptions(unittest.TestCase):
    def test_input_file_not_found(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(InputFileError) as cm:
                scan_input_against_db(
                    os.path.join(directory, "missing.txt"),
                    os.path.join(directory, "cache.db"),
                )
        self.assertIn("Input file not found", str(cm.exception))


class TestSplitResumeKey(unittest.TestCase):
    """Tests for resumeKey detection with fl=original (single-column rows)."""

    def test_separator_pattern_extracts_key(self):
        data = [["original"], ["http://a.example/"], [], ["RESUME123"]]
        rows, key = _split_resume_key(data)
        self.assertEqual(key, "RESUME123")
        self.assertEqual(rows, [["original"], ["http://a.example/"]])

    def test_trailing_url_row_is_not_a_key(self):
        data = [["original"], ["http://a.example/"], ["http://b.example/"]]
        rows, key = _split_resume_key(data)
        self.assertIsNone(key)
        self.assertEqual(len(rows), 3)

    def test_non_url_singleton_without_separator_is_not_a_key(self):
        data = [["original"], ["http://a.example/"], ["SOMEKEY"]]
        rows, key = _split_resume_key(data)
        self.assertIsNone(key)
        self.assertEqual(rows, data)

    def test_trailing_non_url_data_row_is_kept(self):
        data = [["original"], ["http://a.example/"], ["dns:a.example"]]
        rows, key = _split_resume_key(data)
        self.assertIsNone(key)
        self.assertEqual(rows, data)

    def test_header_only_response_has_no_key(self):
        rows, key = _split_resume_key([["original"]])
        self.assertIsNone(key)
        self.assertEqual(rows, [["original"]])


@pytest.mark.parametrize(
    "template",
    [
        pytest.param("{a}\n\n{b}\n", id="matching_total_blank_line"),
        pytest.param(
            "\ufeff\u3000\r\n{a}\r\n\t\r\n{b}\r\n", id="matching_total_blank_whitespace"
        ),
        pytest.param("{a}\n{b}\n", id="matching_total_final_newline_present"),
        pytest.param("{a}\n{b}", id="matching_total_final_newline_absent"),
    ],
)
def test_matching_progress(tmp_path: Path, template: str):
    a, b = "https://x.example/a", "https://x.example/b"
    source = tmp_path / "urls.txt"
    source.write_bytes(template.format(a=a, b=b).encode("utf-8"))
    cache = str(tmp_path / "cache.db")
    open_db(cache).close()
    missing = tmp_path / "missing.txt"
    archived = tmp_path / "archived.txt"

    with patch("waygap.tqdm") as progress:
        counts = scan_input_against_db(
            str(source), cache, output_file=str(missing), output_archived=str(archived)
        )

    assert progress.call_args.kwargs["total"] == 2
    bar = progress.return_value.__enter__.return_value
    assert [call.args for call in bar.update.call_args_list] == [(1,), (1,)]
    assert counts == (2, 2, 0)
    assert missing.read_text(encoding="utf-8").splitlines() == [a, b]
    assert archived.read_bytes() == b""


class TestSQLiteCache(unittest.TestCase):
    """Tests for the SQLite cache layer (keys only)."""

    def test_open_db_schema(self):
        with tempfile.NamedTemporaryFile(delete=False, suffix=".db") as f:
            path = f.name
        try:
            os.unlink(path)
            conn = open_db(path)
            try:
                tables = {
                    r[0]: r[1]
                    for r in conn.execute(
                        "SELECT name, sql FROM sqlite_master WHERE type='table';"
                    )
                }
                self.assertIn("archived", tables)
                self.assertIn("meta", tables)
                self.assertIn("WITHOUT ROWID", tables["archived"])
                self.assertIn("WITHOUT ROWID", tables["meta"])
                self.assertEqual(archived_columns(conn), {"key"})
            finally:
                conn.close()
        finally:
            if os.path.exists(path):
                os.unlink(path)

    def test_insert_keys_dedup(self):
        with tempfile.NamedTemporaryFile(delete=False, suffix=".db") as f:
            path = f.name
        try:
            os.unlink(path)
            conn = open_db(path)
            try:
                key_a = normalize_key("https://example.com/a")
                key_b = normalize_key("https://example.com/b")
                insert_urls(conn, [key_a, key_a, key_b])
                rows = conn.execute("SELECT key FROM archived ORDER BY key;").fetchall()
                self.assertEqual(rows, [(key_a,), (key_b,)])
            finally:
                conn.close()
        finally:
            if os.path.exists(path):
                os.unlink(path)

    def test_scan_streams_to_disk(self):
        with tempfile.NamedTemporaryFile(delete=False, suffix=".db") as f:
            db_path = f.name
        try:
            os.unlink(db_path)
            conn = open_db(db_path)
            try:
                insert_urls(conn, [normalize_key("https://example.com/a")])
            finally:
                conn.close()

            with tempfile.NamedTemporaryFile(
                mode="w", delete=False, encoding="utf-8"
            ) as f:
                f.write("https://example.com/a\nhttps://example.com/b\n")
                input_path = f.name
            out_fd, out_path = tempfile.mkstemp()
            os.close(out_fd)
            arch_fd, arch_path = tempfile.mkstemp()
            os.close(arch_fd)
            try:
                total, not_count, arch_count = scan_input_against_db(
                    input_path,
                    db_path,
                    output_file=out_path,
                    output_archived=arch_path,
                    batch_size=1,
                )
                self.assertEqual((total, not_count, arch_count), (2, 1, 1))
                with open(out_path, encoding="utf-8") as fh:
                    self.assertIn("https://example.com/b", fh.read())
                with open(arch_path, encoding="utf-8") as fh:
                    self.assertIn("https://example.com/a", fh.read())
            finally:
                for p in (input_path, out_path, arch_path):
                    if os.path.exists(p):
                        os.unlink(p)
        finally:
            if os.path.exists(db_path):
                os.unlink(db_path)

    def test_scan_strips_utf8_bom_from_input(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = os.path.join(directory, "cache.db")
            conn = open_db(db_path)
            try:
                insert_urls(
                    conn,
                    [
                        normalize_key("https://example.com/a"),
                        normalize_key("https://example.com/b"),
                    ],
                )
            finally:
                conn.close()

            input_file = Path(directory) / "urls.txt"
            input_file.write_bytes(
                b"\xef\xbb\xbfhttps://example.com/a\nhttps://example.com/b\n"
            )
            out_file = Path(directory) / "not_archived.txt"
            arch_file = Path(directory) / "archived.txt"
            result = scan_input_against_db(
                str(input_file),
                db_path,
                output_file=str(out_file),
                output_archived=str(arch_file),
            )
            self.assertEqual(result, (2, 0, 2))
            self.assertEqual(out_file.read_bytes(), b"")
            self.assertEqual(
                arch_file.read_text(encoding="utf-8").splitlines(),
                ["https://example.com/a", "https://example.com/b"],
            )

    def test_scan_scheme_matching_follows_key_opts(self):
        """Lenient keys match an http capture to https input; strict keys do not."""
        cases = {
            "lenient": (None, (1, 0, 1)),
            "strict": (build_key_opts(False, True), (1, 1, 0)),
        }
        for name, (key_opts, expected) in cases.items():
            with self.subTest(name), tempfile.TemporaryDirectory() as directory:
                db_path = os.path.join(directory, "cache.db")
                conn = open_db(db_path)
                try:
                    insert_urls(conn, [normalize_key("http://example.com/a", key_opts)])
                finally:
                    conn.close()
                input_file = Path(directory) / "urls.txt"
                input_file.write_text("https://example.com/a\n", encoding="utf-8")
                result = scan_input_against_db(
                    str(input_file), db_path, key_opts=key_opts
                )
            self.assertEqual(result, expected)

    def test_scan_counts_without_output_files(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = os.path.join(directory, "cache.db")
            conn = open_db(db_path)
            try:
                insert_urls(conn, [normalize_key("https://example.com/a")])
            finally:
                conn.close()
            input_file = Path(directory) / "urls.txt"
            input_file.write_text(
                "https://example.com/a\nhttps://example.com/b\nhttps://example.com/c\n",
                encoding="utf-8",
            )
            result = scan_input_against_db(str(input_file), db_path)
        self.assertEqual(result, (3, 2, 1))


class TestCdxRateLimiter(unittest.TestCase):
    """Tests for the CDX request interval shared by all threads."""

    @patch("waygap.time.sleep")
    @patch("waygap.time.monotonic", return_value=0.0)
    def test_workers_waking_late_still_space_requests(self, clock, sleep):
        limiter = _RateLimiter(2.5)
        limiter.wait()
        grants = []

        def wake(seconds):
            if sleep.call_count == 1:
                # Run the second worker while the first is asleep.
                limiter.wait()
                grants.append(clock.return_value)
            else:
                clock.return_value = max(6.0, clock.return_value + seconds)

        sleep.side_effect = wake
        limiter.wait()
        grants.append(clock.return_value)
        self.assertEqual(grants, [6.0, 8.5])

    @patch("waygap.time.sleep")
    @patch("waygap.time.monotonic")
    def test_wait_spaces_calls_by_interval(self, mock_monotonic, mock_sleep):
        limiter = _RateLimiter(3.0)
        mock_monotonic.return_value = 100.0

        limiter.wait()
        mock_sleep.assert_not_called()

        mock_monotonic.side_effect = [100.0, 103.0]
        limiter.wait()
        mock_sleep.assert_called_once_with(3.0)

    @patch("waygap.time.sleep")
    @patch("waygap.time.monotonic")
    def test_wait_does_not_sleep_after_reserved_time(self, mock_monotonic, mock_sleep):
        limiter = _RateLimiter(3.0)
        mock_monotonic.return_value = 100.0
        limiter.wait()

        mock_monotonic.return_value = 104.0
        limiter.wait()

        mock_sleep.assert_not_called()

    @patch("waygap.time.sleep")
    @patch("waygap.time.monotonic", return_value=100.0)
    def test_wait_after_pause_waits_for_the_pause(self, _monotonic, mock_sleep):
        limiter = _RateLimiter(3.0)
        limiter.pause(60.0)
        _monotonic.side_effect = [100.0, 160.0]
        limiter.wait()
        mock_sleep.assert_called_once_with(60.0)

        mock_sleep.reset_mock()
        limiter = _RateLimiter(3.0)
        _monotonic.side_effect = [100.0, 100.0, 100.0, 220.0]
        limiter.pause(120.0)
        limiter.pause(60.0)  # must not shorten the longer pause
        limiter.wait()
        mock_sleep.assert_called_once_with(120.0)

    @patch("waygap.time.sleep")
    @patch("waygap.time.monotonic")
    def test_pause_during_wait_makes_wait_retake_a_slot(
        self, mock_monotonic, mock_sleep
    ):
        limiter = _RateLimiter(3.0)
        mock_monotonic.return_value = 100.0
        limiter.wait()  # the next slot is at 103

        def _sleep(seconds):
            if mock_sleep.call_count == 1:
                limiter.pause(60.0)  # another worker got a 429 at 100
            mock_monotonic.return_value += seconds

        mock_sleep.side_effect = _sleep
        limiter.wait()

        self.assertEqual([c.args[0] for c in mock_sleep.call_args_list], [3.0, 57.0])

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_get_with_retries_waits_before_each_attempt(self, mock_session_cls, _sleep):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            requests.exceptions.ConnectionError("reset"),
            _json_response([["original"]]),
        ]
        with patch("waygap._CDX_LIMITER") as mock_limiter:
            _get_with_retries(mock_session, "https://example.invalid/", {}, {})

        self.assertEqual(mock_session.get.call_count, 2)
        self.assertEqual(mock_limiter.wait.call_count, 2)

    @patch("requests.Session")
    def test_get_num_pages_waits_before_request(self, mock_session_cls):
        mock_session = mock_session_cls.return_value
        mock_session.get.return_value = _json_response(5)
        with patch("waygap._CDX_LIMITER") as mock_limiter:
            get_num_pages("http://example.com/*", None, CDX_COLLAPSE, mock_session, {})

        mock_limiter.wait.assert_called_once_with(None)


class TestFetchCancellation(unittest.TestCase):
    """Tests for the stop event that cancels page fetch workers."""

    @staticmethod
    def _set_stop() -> threading.Event:
        stop = threading.Event()
        stop.set()
        return stop

    @patch("waygap.time.sleep")
    def test_pause_without_stop_sleeps(self, mock_sleep):
        waygap._pause(2.0, None)

        mock_sleep.assert_called_once_with(2.0)

    @patch("waygap.time.sleep")
    def test_pause_raises_at_once_when_stop_is_set(self, mock_sleep):
        start = time.monotonic()
        with self.assertRaises(waygap._FetchCancelled):
            waygap._pause(5.0, self._set_stop())

        self.assertLess(time.monotonic() - start, 1.0)
        mock_sleep.assert_not_called()

    @patch("waygap.time.sleep")
    @patch("waygap.time.monotonic", return_value=100.0)
    def test_rate_limiter_raises_without_sleeping_when_stop_is_set(
        self, _monotonic, mock_sleep
    ):
        limiter = _RateLimiter(3.0)
        limiter.wait()  # the next call has a reserved 3 s wait

        with self.assertRaises(waygap._FetchCancelled):
            limiter.wait(self._set_stop())

        mock_sleep.assert_not_called()

    @patch("requests.Session")
    def test_get_with_retries_skips_request_when_stopped(self, mock_session_cls):
        mock_session = mock_session_cls.return_value

        with self.assertRaises(waygap._FetchCancelled):
            _get_with_retries(
                mock_session, "https://example.invalid/", {}, {}, stop=self._set_stop()
            )

        mock_session.get.assert_not_called()

    @patch("requests.Session")
    def test_get_with_retries_error_after_stop_cancels_without_warning(
        self, mock_session_cls
    ):
        stop = threading.Event()

        def _get(*args, **kwargs):
            stop.set()
            raise requests.exceptions.ConnectionError("reset")

        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = _get

        with (
            self.assertNoLogs("waygap", level="WARNING"),
            self.assertRaises(waygap._FetchCancelled),
        ):
            _get_with_retries(
                mock_session, "https://example.invalid/", {}, {}, stop=stop
            )

        self.assertEqual(mock_session.get.call_count, 1)

    @patch("requests.Session")
    def test_fetch_page_rows_skips_request_when_stopped(self, mock_session_cls):
        mock_session = mock_session_cls.return_value

        with self.assertRaises(waygap._FetchCancelled):
            fetch_page_rows(
                TARGET, 0, None, None, mock_session, {}, stop=self._set_stop()
            )

        mock_session.get.assert_not_called()


@pytest.mark.parametrize("status", [429, 503])
def test_oversized_numeric_retry_after_fails_at_once(status):
    session = MagicMock()
    session.get.return_value = _status_response(status, {"Retry-After": "9" * 4301})

    with (
        patch("waygap._CDX_LIMITER") as limiter,
        patch("waygap.time.sleep") as sleep,
        pytest.raises(CDXAPIError, match="Retry-After"),
    ):
        _get_with_retries(session, "https://example.invalid/", {}, {})

    session.get.assert_called_once()
    limiter.pause.assert_not_called()
    sleep.assert_not_called()


@pytest.mark.parametrize("status", [429, 503])
def test_long_zero_padded_retry_after_preserves_delay(status):
    session = MagicMock()
    ok = _json_response([["original"]])
    session.get.side_effect = [
        _status_response(status, {"Retry-After": "150".zfill(4301)}),
        ok,
    ]

    with patch("waygap._CDX_LIMITER") as limiter, patch("waygap.time.sleep"):
        response = _get_with_retries(session, "https://example.invalid/", {}, {})

    assert response is ok
    limiter.pause.assert_called_once_with(150.0)


class TestCdxRateLimit429(unittest.TestCase):
    """Tests for pausing every CDX request after HTTP 429."""

    URL = "https://example.invalid/"

    @staticmethod
    def _pauses(mock_limiter) -> list:
        return [c.args[0] for c in mock_limiter.pause.call_args_list]

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_one_429_pauses_60_s_then_retries(self, mock_session_cls, mock_sleep):
        ok = _json_response([["original"]])
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [_status_response(429), ok]

        with patch("waygap._CDX_LIMITER") as mock_limiter:
            response = _get_with_retries(mock_session, self.URL, {}, {})

        self.assertIs(response, ok)
        self.assertEqual(self._pauses(mock_limiter), [60.0])
        self.assertEqual(mock_session.get.call_count, 2)
        mock_sleep.assert_not_called()

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_consecutive_429s_pause_60_120_240_s(self, mock_session_cls, mock_sleep):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [_status_response(429)] * 3 + [
            _json_response([["original"]])
        ]

        with patch("waygap._CDX_LIMITER") as mock_limiter:
            _get_with_retries(mock_session, self.URL, {}, {})

        self.assertEqual(self._pauses(mock_limiter), [60.0, 120.0, 240.0])
        self.assertEqual(mock_session.get.call_count, 4)
        mock_sleep.assert_not_called()

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_fourth_429_fails_without_more_requests(self, mock_session_cls, mock_sleep):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [_status_response(429)] * 4 + [
            _json_response([["original"]])
        ]

        with (
            patch("waygap._CDX_LIMITER"),
            self.assertRaises(CDXAPIError) as cm,
        ):
            _get_with_retries(mock_session, self.URL, {}, {})

        self.assertIn("429", str(cm.exception))
        self.assertEqual(mock_session.get.call_count, 4)
        mock_sleep.assert_not_called()

    @patch("requests.Session")
    def test_stop_during_pause_cancels_at_once(self, mock_session_cls):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            _status_response(429),
            _json_response([["original"]]),
        ]
        stop = threading.Event()
        timer = threading.Timer(0.2, stop.set)

        with patch("waygap._CDX_LIMITER", _RateLimiter(0)):
            start = time.monotonic()
            timer.start()
            try:
                with self.assertRaises(waygap._FetchCancelled):
                    _get_with_retries(mock_session, self.URL, {}, {}, stop=stop)
            finally:
                timer.cancel()

        self.assertLess(time.monotonic() - start, 2.0)
        self.assertEqual(mock_session.get.call_count, 1)

    def test_session_does_not_retry_status_codes(self):
        adapter = waygap.make_session().get_adapter("https://web.archive.org/")
        assert isinstance(adapter, HTTPAdapter)
        retry = adapter.max_retries

        for code in (429, 500, 502, 503, 504):
            with self.subTest(status=code):
                self.assertFalse(retry.is_retry("GET", code))
        self.assertFalse(retry.is_retry("GET", 429, has_retry_after=True))
        self.assertFalse(retry.is_retry("GET", 503, has_retry_after=True))

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_retry_after_raises_the_first_pause(self, mock_session_cls, mock_sleep):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            _status_response(429, {"Retry-After": "200"}),
            _json_response([["original"]]),
        ]

        with (
            patch("waygap._CDX_LIMITER") as mock_limiter,
            self.assertLogs("waygap", level="WARNING") as logs,
        ):
            _get_with_retries(mock_session, self.URL, {}, {})

        self.assertEqual(self._pauses(mock_limiter), [200.0])
        self.assertTrue(any("200" in line for line in logs.output))
        mock_sleep.assert_not_called()

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_retry_after_over_last_pause_fails_at_once(
        self, mock_session_cls, mock_sleep
    ):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            _status_response(429, {"Retry-After": "241"}),
            _json_response([["original"]]),
        ]

        with (
            patch("waygap._CDX_LIMITER") as mock_limiter,
            self.assertRaises(CDXAPIError) as cm,
        ):
            _get_with_retries(mock_session, self.URL, {}, {})

        self.assertIn("241", str(cm.exception))
        mock_limiter.pause.assert_not_called()
        self.assertEqual(mock_session.get.call_count, 1)
        mock_sleep.assert_not_called()

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_retry_after_equal_to_last_pause_is_waited(
        self, mock_session_cls, mock_sleep
    ):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            _status_response(429, {"Retry-After": "240"}),
            _json_response([["original"]]),
        ]

        with patch("waygap._CDX_LIMITER") as mock_limiter:
            _get_with_retries(mock_session, self.URL, {}, {})

        self.assertEqual(self._pauses(mock_limiter), [240.0])
        mock_sleep.assert_not_called()

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_short_retry_after_does_not_shorten_the_pause(
        self, mock_session_cls, mock_sleep
    ):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            _status_response(429, {"Retry-After": "10"}),
            _json_response([["original"]]),
        ]

        with patch("waygap._CDX_LIMITER") as mock_limiter:
            _get_with_retries(mock_session, self.URL, {}, {})

        self.assertEqual(self._pauses(mock_limiter), [60.0])
        mock_sleep.assert_not_called()

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_invalid_retry_after_is_ignored(self, mock_session_cls, mock_sleep):
        for value in ("soon", "-5", "Fri, 31 Dec 99999 23:59:59 GMT"):
            with self.subTest(retry_after=value):
                mock_session = mock_session_cls.return_value
                mock_session.get.reset_mock()
                ok = _json_response([["original"]])
                mock_session.get.side_effect = [
                    _status_response(429, {"Retry-After": value}),
                    ok,
                ]

                with patch("waygap._CDX_LIMITER") as mock_limiter:
                    response = _get_with_retries(mock_session, self.URL, {}, {})

                self.assertIs(response, ok)
                self.assertEqual(self._pauses(mock_limiter), [60.0])
        mock_sleep.assert_not_called()

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_resumekey_fetch_keeps_key_after_persistent_429(
        self, mock_session_cls, mock_sleep
    ):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            _resumekey_json_response(
                [["original"], ["http://a.example/"], [], ["KEY1"]]
            )
        ] + [_status_response(429)] * 4

        with (
            patch("waygap._CDX_LIMITER"),
            self.assertRaises(waygap.ResumeKeyRequestError) as cm,
        ):
            _drain(fetch_resumekey_rows(TARGET, None, None, mock_session, {}))

        self.assertEqual(cm.exception.resume_key, "KEY1")
        self.assertIn("429", str(cm.exception))
        mock_sleep.assert_not_called()

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_get_num_pages_429_pauses_then_returns_count(
        self, mock_session_cls, mock_sleep
    ):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [_status_response(429), _json_response(5)]

        with patch("waygap._CDX_LIMITER") as mock_limiter:
            n = get_num_pages(TARGET, None, CDX_COLLAPSE, mock_session, {})

        self.assertEqual(n, 5)
        self.assertEqual(self._pauses(mock_limiter), [60.0])
        self.assertEqual(mock_session.get.call_count, 2)
        mock_sleep.assert_not_called()

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_get_num_pages_persistent_429_fails_without_more_requests(
        self, mock_session_cls, mock_sleep
    ):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [_status_response(429)] * 4 + [_json_response(5)]

        with (
            patch("waygap._CDX_LIMITER"),
            self.assertRaises(CDXAPIError) as cm,
        ):
            get_num_pages(TARGET, None, CDX_COLLAPSE, mock_session, {})

        self.assertIn("429", str(cm.exception))
        self.assertEqual(mock_session.get.call_count, 4)
        mock_sleep.assert_not_called()


class TestCdx5xxRetry(unittest.TestCase):
    """Tests for retrying HTTP 500/502/503/504 in one place."""

    URL = "https://example.invalid/"

    @staticmethod
    def _pauses(mock_limiter) -> list:
        return [c.args[0] for c in mock_limiter.pause.call_args_list]

    @staticmethod
    def _sleeps(mock_sleep) -> list:
        return [c.args[0] for c in mock_sleep.call_args_list]

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_501_keeps_1_2_s_waits(self, mock_session_cls, mock_sleep):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [_status_response(501)] * 3

        with (
            patch("waygap._CDX_LIMITER") as mock_limiter,
            self.assertRaises(CDXAPIError),
        ):
            _get_with_retries(mock_session, self.URL, {}, {})

        self.assertEqual(self._sleeps(mock_sleep), [1, 2])
        mock_limiter.pause.assert_not_called()

    @patch("requests.Session")
    def test_stop_during_5xx_wait_cancels_at_once(self, mock_session_cls):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            _status_response(503),
            _json_response([["original"]]),
        ]
        stop = threading.Event()
        timer = threading.Timer(0.2, stop.set)

        with (
            patch("waygap._CDX_LIMITER", _RateLimiter(0)),
            patch("waygap._pause", wraps=waygap._pause) as spy_pause,
        ):
            start = time.monotonic()
            timer.start()
            try:
                with self.assertRaises(waygap._FetchCancelled):
                    _get_with_retries(mock_session, self.URL, {}, {}, stop=stop)
            finally:
                timer.cancel()

        self.assertLess(time.monotonic() - start, 2.0)
        self.assertEqual(mock_session.get.call_count, 1)
        spy_pause.assert_called_once_with(10.0, stop)

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_5xx_retry_after_pauses_all_requests(self, mock_session_cls, mock_sleep):
        ok = _json_response([["original"]])
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            _status_response(503, {"Retry-After": "30"}),
            ok,
        ]

        with (
            patch("waygap._CDX_LIMITER") as mock_limiter,
            self.assertLogs("waygap", level="WARNING") as logs,
        ):
            response = _get_with_retries(mock_session, self.URL, {}, {})

        self.assertIs(response, ok)
        self.assertEqual(self._pauses(mock_limiter), [30.0])
        self.assertEqual(self._sleeps(mock_sleep), [10.0])
        self.assertEqual(mock_session.get.call_count, 2)
        self.assertTrue(
            any(
                "CDX API returned HTTP 503 with Retry-After: 30; "
                "pausing all CDX requests for 30 s" in line
                for line in logs.output
            )
        )

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_5xx_retry_after_pauses_all_but_keeps_normal_wait(
        self, mock_session_cls, mock_sleep
    ):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            _status_response(503, {"Retry-After": "5"}),
            _json_response([["original"]]),
        ]

        with patch("waygap._CDX_LIMITER") as mock_limiter:
            _get_with_retries(mock_session, self.URL, {}, {})

        self.assertEqual(self._pauses(mock_limiter), [5.0])
        self.assertEqual(self._sleeps(mock_sleep), [10.0])

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_5xx_retry_after_too_long_fails_at_once(self, mock_session_cls, mock_sleep):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            _status_response(503, {"Retry-After": "241"}),
            _json_response([["original"]]),
        ]

        with (
            patch("waygap._CDX_LIMITER") as mock_limiter,
            self.assertRaises(CDXAPIError) as cm,
        ):
            _get_with_retries(mock_session, self.URL, {}, {})

        self.assertIn("Retry-After", str(cm.exception))
        self.assertIn("241", str(cm.exception))
        self.assertEqual(mock_session.get.call_count, 1)
        mock_limiter.pause.assert_not_called()
        mock_sleep.assert_not_called()

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_5xx_invalid_retry_after_uses_normal_wait(
        self, mock_session_cls, mock_sleep
    ):
        for value in ("soon", "0", "Fri, 31 Dec 99999 23:59:59 GMT"):
            with self.subTest(retry_after=value):
                mock_sleep.reset_mock()
                mock_session = mock_session_cls.return_value
                mock_session.get.reset_mock()
                ok = _json_response([["original"]])
                mock_session.get.side_effect = [
                    _status_response(503, {"Retry-After": value}),
                    ok,
                ]

                with patch("waygap._CDX_LIMITER") as mock_limiter:
                    response = _get_with_retries(mock_session, self.URL, {}, {})

                self.assertIs(response, ok)
                mock_limiter.pause.assert_not_called()
                self.assertEqual(self._sleeps(mock_sleep), [10.0])

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_get_with_retries_last_5xx_with_long_retry_after_raises(
        self, mock_session_cls, mock_sleep
    ):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [_status_response(503) for _ in range(5)] + [
            _status_response(503, {"Retry-After": "241"})
        ]

        with (
            patch("waygap._CDX_LIMITER") as mock_limiter,
            self.assertRaises(CDXAPIError) as cm,
        ):
            _get_with_retries(mock_session, self.URL, {}, {})

        self.assertIn("241", str(cm.exception))
        self.assertEqual(mock_session.get.call_count, 6)
        mock_limiter.pause.assert_not_called()

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_get_num_pages_retries_5xx_then_returns_count(
        self, mock_session_cls, mock_sleep
    ):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [_status_response(503), _json_response(5)]

        with (
            patch("waygap._CDX_LIMITER"),
            self.assertLogs("waygap", level="WARNING") as logs,
        ):
            n = get_num_pages(TARGET, None, CDX_COLLAPSE, mock_session, {})

        self.assertEqual(n, 5)
        self.assertEqual(mock_session.get.call_count, 2)
        self.assertEqual(self._sleeps(mock_sleep), [10.0])
        self.assertTrue(
            any(
                "showNumPages request error (attempt 1/6)" in line
                for line in logs.output
            )
        )

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_get_num_pages_persistent_5xx_raises(self, mock_session_cls, mock_sleep):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [_status_response(503)] * 6 + [_json_response(5)]

        with patch("waygap._CDX_LIMITER"), self.assertRaises(CDXAPIError) as cm:
            get_num_pages(TARGET, None, CDX_COLLAPSE, mock_session, {})

        self.assertIn(
            "showNumPages request failed (max retries reached)", str(cm.exception)
        )
        self.assertEqual(mock_session.get.call_count, 6)
        self.assertEqual(self._sleeps(mock_sleep), [10, 20, 40, 80, 160])

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_get_num_pages_400_falls_back_at_once(self, mock_session_cls, mock_sleep):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [_status_response(400), _json_response(5)]

        with (
            patch("waygap._CDX_LIMITER"),
            self.assertLogs("waygap", level="INFO") as logs,
        ):
            n = get_num_pages(TARGET, None, CDX_COLLAPSE, mock_session, {})

        self.assertIsNone(n)
        self.assertEqual(mock_session.get.call_count, 1)
        mock_sleep.assert_not_called()
        self.assertEqual(
            [(r.levelname, r.getMessage()) for r in logs.records],
            [
                (
                    "INFO",
                    "showNumPages returned HTTP 400 (pagination unsupported), "
                    "falling back to resumeKey mode",
                )
            ],
        )

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_get_num_pages_5xx_retry_after_too_long_raises(
        self, mock_session_cls, mock_sleep
    ):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            _status_response(503, {"Retry-After": "241"}),
            _json_response(5),
        ]

        with (
            patch("waygap._CDX_LIMITER") as mock_limiter,
            self.assertRaises(CDXAPIError) as cm,
        ):
            get_num_pages(TARGET, None, CDX_COLLAPSE, mock_session, {})

        self.assertIn("241", str(cm.exception))
        self.assertEqual(mock_session.get.call_count, 1)
        mock_limiter.pause.assert_not_called()
        mock_sleep.assert_not_called()

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_get_num_pages_last_5xx_with_long_retry_after_raises(
        self, mock_session_cls, mock_sleep
    ):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [_status_response(503) for _ in range(5)] + [
            _status_response(503, {"Retry-After": "241"})
        ]

        with patch("waygap._CDX_LIMITER"), self.assertRaises(CDXAPIError) as cm:
            get_num_pages(TARGET, None, CDX_COLLAPSE, mock_session, {})

        self.assertIn("241", str(cm.exception))
        self.assertEqual(mock_session.get.call_count, 6)

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_get_num_pages_last_5xx_retry_after_raises_without_pause(
        self, mock_session_cls, mock_sleep
    ):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [_status_response(503) for _ in range(5)] + [
            _status_response(503, {"Retry-After": "120"})
        ]

        with (
            patch("waygap._CDX_LIMITER") as mock_limiter,
            self.assertLogs("waygap", level="WARNING") as logs,
            self.assertRaises(CDXAPIError),
        ):
            get_num_pages(TARGET, None, CDX_COLLAPSE, mock_session, {})

        self.assertEqual(mock_session.get.call_count, 6)
        mock_limiter.pause.assert_not_called()
        self.assertEqual(self._sleeps(mock_sleep), [10, 20, 40, 80, 160])
        self.assertFalse(
            any("pausing all CDX requests" in line for line in logs.output)
        )

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_get_with_retries_last_5xx_retry_after_pauses_then_fails(
        self, mock_session_cls, mock_sleep
    ):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [_status_response(503) for _ in range(5)] + [
            _status_response(503, {"Retry-After": "120"})
        ]

        with (
            patch("waygap._CDX_LIMITER") as mock_limiter,
            self.assertRaises(CDXAPIError),
        ):
            _get_with_retries(mock_session, self.URL, {}, {})

        self.assertEqual(mock_session.get.call_count, 6)
        self.assertEqual(self._pauses(mock_limiter), [120.0])
        self.assertEqual(self._sleeps(mock_sleep), [10, 20, 40, 80, 160])

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_resumekey_fetch_keeps_key_after_5xx_long_retry_after(
        self, mock_session_cls, mock_sleep
    ):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            _resumekey_json_response(
                [["original"], ["http://a.example/"], [], ["KEY1"]]
            ),
            _status_response(503, {"Retry-After": "241"}),
            _resumekey_json_response([["original"]]),
        ]

        with (
            patch("waygap._CDX_LIMITER"),
            self.assertRaises(waygap.ResumeKeyRequestError) as cm,
        ):
            _drain(fetch_resumekey_rows(TARGET, None, None, mock_session, {}))

        self.assertEqual(cm.exception.resume_key, "KEY1")
        self.assertIn("241", str(cm.exception))
        self.assertEqual(mock_session.get.call_count, 2)


class TestTransportErrorRetry(unittest.TestCase):
    """Tests for retrying connection errors and timeouts in one place."""

    URL = "https://example.invalid/"

    def test_session_sends_once_on_transport_error(self):
        session = waygap.make_session()
        # A proxy from the environment would change how the request is sent.
        session.trust_env = False
        errors = {
            "read timeout": ReadTimeoutError(MagicMock(), self.URL, "Read timed out."),
            "connection refused": NewConnectionError(MagicMock(), "refused"),
            "closed without response": ProtocolError(
                "Connection aborted.",
                RemoteDisconnected("Remote end closed connection without response"),
            ),
        }
        for name, error in errors.items():
            with self.subTest(error=name):
                with (
                    patch.object(
                        HTTPConnectionPool, "_make_request", side_effect=error
                    ) as mock_send,
                    self.assertRaises(requests.exceptions.RequestException),
                ):
                    session.get(self.URL, timeout=1)

                self.assertEqual(mock_send.call_count, 1)


def _html_response():
    """A 200 response whose body is not a page count."""
    m = MagicMock()
    m.status_code = 200
    m.headers = {"Content-Type": "text/html"}
    m.content = b"<html>"
    m.text = "<html>"
    m.json.side_effect = ValueError("not JSON")
    m.raise_for_status.return_value = None
    return m


@pytest.mark.parametrize(
    ("text", "payload"),
    [("true", True), ("false", False), ("-1", -1), ("\ufeff-1", -1)],
)
def test_get_num_pages_retries_invalid_count_then_returns_count(text, payload):
    invalid = _json_response(payload)
    invalid.text = text
    session = MagicMock()
    session.get.side_effect = [invalid, _json_response(5)]

    with patch("waygap._CDX_LIMITER"), patch("waygap.time.sleep") as sleep:
        assert get_num_pages(TARGET, None, CDX_COLLAPSE, session, {}) == 5

    assert session.get.call_count == 2
    sleep.assert_called_once_with(10)


class TestShowNumPagesErrors(unittest.TestCase):
    """Tests that only HTTP 400 makes the page count request give up at once."""

    @staticmethod
    def _sleeps(mock_sleep) -> list:
        return [c.args[0] for c in mock_sleep.call_args_list]

    def _assert_retried_then_raised(
        self, responses, mock_session_cls, mock_sleep, waits=(1, 2)
    ):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = responses

        with (
            patch("waygap._CDX_LIMITER"),
            self.assertLogs("waygap", level="WARNING") as logs,
            self.assertRaises(CDXAPIError) as cm,
        ):
            get_num_pages(TARGET, None, CDX_COLLAPSE, mock_session, {})

        attempts = len(waits) + 1
        self.assertIn(
            "showNumPages request failed (max retries reached)", str(cm.exception)
        )
        self.assertEqual(mock_session.get.call_count, attempts)
        self.assertEqual(self._sleeps(mock_sleep), list(waits))
        warnings = [
            r.getMessage()
            for r in logs.records
            if r.getMessage().startswith("showNumPages request error (attempt ")
        ]
        self.assertEqual(
            [w.split(")")[0] for w in warnings],
            [
                f"showNumPages request error (attempt {n}/{attempts}"
                for n in range(1, attempts + 1)
            ],
        )
        return warnings

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_get_num_pages_404_retries_then_raises(self, mock_session_cls, mock_sleep):
        self._assert_retried_then_raised(
            [_status_response(404)] * 3 + [_json_response(5)],
            mock_session_cls,
            mock_sleep,
        )

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_get_num_pages_connection_error_retries_then_raises(
        self, mock_session_cls, mock_sleep
    ):
        self._assert_retried_then_raised(
            [requests.exceptions.ConnectionError("reset")] * 6 + [_json_response(5)],
            mock_session_cls,
            mock_sleep,
            waits=(10, 20, 40, 80, 160),
        )

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_get_num_pages_404_then_returns_count(self, mock_session_cls, mock_sleep):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [_status_response(404), _json_response(5)]

        with patch("waygap._CDX_LIMITER"):
            n = get_num_pages(TARGET, None, CDX_COLLAPSE, mock_session, {})

        self.assertEqual(n, 5)
        self.assertEqual(mock_session.get.call_count, 2)
        self.assertEqual(self._sleeps(mock_sleep), [1])

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_get_num_pages_404_then_400_falls_back(self, mock_session_cls, mock_sleep):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            _status_response(404),
            _status_response(400),
            _json_response(5),
        ]

        with patch("waygap._CDX_LIMITER"):
            n = get_num_pages(TARGET, None, CDX_COLLAPSE, mock_session, {})

        self.assertIsNone(n)
        self.assertEqual(mock_session.get.call_count, 2)
        self.assertEqual(self._sleeps(mock_sleep), [1])

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_get_num_pages_negative_retries_then_raises(
        self, mock_session_cls, mock_sleep
    ):
        self._assert_retried_then_raised(
            [_json_response(-1) for _ in range(6)],
            mock_session_cls,
            mock_sleep,
            waits=(10, 20, 40, 80, 160),
        )

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_get_num_pages_non_numeric_retries_then_raises(
        self, mock_session_cls, mock_sleep
    ):
        warnings = self._assert_retried_then_raised(
            [_html_response() for _ in range(6)] + [_json_response(5)],
            mock_session_cls,
            mock_sleep,
            waits=(10, 20, 40, 80, 160),
        )

        self.assertEqual(
            warnings[0],
            "showNumPages request error (attempt 1/6): invalid page count: "
            "status=200, Content-Type=text/html, content-length=6",
        )


class TestFetchPageRowsChaining(unittest.TestCase):
    """Tests for in-page resumeKey chaining without a hard iteration cap."""

    @patch("requests.Session")
    def test_chain_beyond_1000_iterations_not_truncated(self, mock_session_cls):
        responses = []
        for i in range(1000):
            responses.append(
                _json_response(
                    [["original"], [f"http://page{i}.example/"], [], [f"KEY_{i}"]]
                )
            )
        responses.append(_json_response([["original"], ["http://page1000.example/"]]))
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = responses

        rows = fetch_page_rows("http://example.com/*", 0, None, None, mock_session, {})

        self.assertEqual(mock_session.get.call_count, 1001)
        self.assertEqual(len(rows), 1001)
        self.assertTrue(
            any("page1000" in str(r) for r in rows),
            "tail row lost: chaining was truncated",
        )

    @patch("requests.Session")
    def test_page_cycle_immediate(self, mock_session_cls):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            _json_response([["original"], ["http://a.example/"], [], ["SAME_KEY"]]),
            _json_response([["original"], ["http://b.example/"], [], ["SAME_KEY"]]),
        ]

        with self.assertRaises(CDXAPIError):
            fetch_page_rows("http://example.com/*", 0, None, None, mock_session, {})

        self.assertEqual(mock_session.get.call_count, 2)

    @patch("requests.Session")
    def test_trailing_non_url_row_is_kept(self, mock_session_cls):
        mock_session = mock_session_cls.return_value
        mock_session.get.return_value = _json_response(
            [["original"], ["http://a.example/"], ["dns:a.example"]]
        )

        rows = fetch_page_rows("http://example.com/*", 0, None, None, mock_session, {})

        self.assertEqual(mock_session.get.call_count, 1)
        self.assertEqual(rows, [["http://a.example/"], ["dns:a.example"]])

    @patch("requests.Session")
    def test_header_only_page_makes_no_extra_request(self, mock_session_cls):
        mock_session = mock_session_cls.return_value
        mock_session.get.return_value = _json_response([["original"]])

        rows = fetch_page_rows("http://example.com/*", 0, None, None, mock_session, {})

        self.assertEqual(mock_session.get.call_count, 1)
        self.assertEqual(rows, [])

    @patch("requests.Session")
    def test_non_list_and_empty_rows_are_skipped(self, mock_session_cls):
        mock_session = mock_session_cls.return_value
        mock_session.get.return_value = _json_response(
            [
                ["original"],
                {"bad": "row"},
                ["http://a.example/"],
                [],
                "invalid_string",
                ["https://b.example/"],
            ]
        )

        rows = fetch_page_rows("http://example.com/*", 0, None, None, mock_session, {})

        self.assertEqual(rows, [["http://a.example/"], ["https://b.example/"]])


def _drain(gen):
    """Collect a generator's yielded items and its return value."""
    items = []
    while True:
        try:
            items.append(next(gen))
        except StopIteration as stop:
            return items, stop.value


def test_page_cycle_retry(tmp_path, monkeypatch, caplog, subtests):
    input_file = tmp_path / "urls.txt"
    output = tmp_path / "out.txt"
    cache = tmp_path / "cache.db"
    a, b, c, d = [f"https://x.example/{name}" for name in "abcd"]
    input_file.write_text(f"{a}\n{d}\n", encoding="utf-8")
    monkeypatch.setattr(
        "sys.argv",
        [
            "waygap",
            "https://x.example/*",
            "--input",
            str(input_file),
            "--output",
            str(output),
            "--cache",
            str(cache),
        ],
    )
    monkeypatch.setattr(waygap, "get_num_pages", MagicMock(return_value=1))
    cycle = [
        _json_response([["original"], [a], [], ["K1"]]),
        _json_response([["original"], [b], [], ["K2"]]),
        _json_response([["original"], [c], [], ["K1"]]),
    ]
    with subtests.test("cycle"):
        with (
            _join_new_threads(),
            patch("requests.Session.get", side_effect=cycle) as get,
        ):
            assert main() == 1
        assert get.call_count == 3
        assert _error_messages(caplog.records) == [
            "resumeKey cycle detected within page 0, stopping"
        ]
        assert not output.exists()
        with contextlib.closing(sqlite3.connect(cache)) as conn:
            assert count_archived(conn) == 0
            assert waygap.get_done_pages(conn) == set()
            assert read_meta(conn)["completed"] == "0"

    with subtests.test("retry"):
        end = _json_response([["original"], [a], [d]])
        with (
            _join_new_threads(),
            patch("requests.Session.get", side_effect=[end]) as get,
        ):
            assert main() == 0
        get.assert_called_once()
        assert get.call_args.kwargs["params"]["page"] == 0
        with contextlib.closing(sqlite3.connect(cache)) as conn:
            assert waygap.get_done_pages(conn) == {0}
            assert read_meta(conn)["completed"] == "1"
        assert output.read_bytes() == b""


class TestFetchResumeKeyRows(unittest.TestCase):
    """Tests for resumeKey detection in the sequential fallback fetch."""

    @patch("requests.Session")
    def test_unfiltered_capture_rows_count_toward_limit(self, mock_session_cls):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            _json_response(
                [
                    ["original", "statuscode"],
                    ["http://missing.example/", "404"],
                    ["http://present.example/", "200"],
                    [],
                    ["KEY1"],
                ]
            ),
            _json_response(
                [
                    ["original", "statuscode"],
                    ["http://also-missing.example/", "503"],
                    ["http://next.example/", "200"],
                ]
            ),
        ]

        rows, _ = _drain(
            fetch_resumekey_rows("http://example.com/*", None, 2, mock_session, {})
        )

        self.assertEqual(
            rows,
            [
                ["http://present.example/", "200"],
                ["http://next.example/", "200"],
            ],
        )
        requests = [call.kwargs["params"] for call in mock_session.get.call_args_list]
        self.assertEqual(len(requests), 2)
        self.assertTrue(all(p["limit"] == 2 for p in requests))
        self.assertTrue(all(p["fl"] == "original,statuscode" for p in requests))
        self.assertTrue(
            all("filter" not in p and "collapse" not in p for p in requests)
        )

    @patch("requests.Session")
    def test_separator_key_is_followed(self, mock_session_cls):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            _json_response(
                [["original", "statuscode"], ["http://a.example/", "200"], [], ["KEY1"]]
            ),
            _json_response([["original", "statuscode"], ["http://b.example/", "200"]]),
        ]

        rows, last_key = _drain(
            fetch_resumekey_rows("http://example.com/*", None, None, mock_session, {})
        )

        self.assertEqual(
            rows,
            [["http://a.example/", "200"], ["http://b.example/", "200"]],
        )
        self.assertIsNone(last_key)
        self.assertEqual(mock_session.get.call_count, 2)
        second_params = mock_session.get.call_args_list[1].kwargs["params"]
        self.assertEqual(second_params.get("resumeKey"), "KEY1")
        self.assertEqual(second_params["fl"], "original,statuscode")
        self.assertNotIn("filter", second_params)
        self.assertNotIn("collapse", second_params)

    @patch("requests.Session")
    def test_trailing_non_url_row_is_kept(self, mock_session_cls):
        mock_session = mock_session_cls.return_value
        mock_session.get.return_value = _json_response(
            [
                ["original", "statuscode"],
                ["http://a.example/", "200"],
                ["dns:a.example", "200"],
            ]
        )

        rows, last_key = _drain(
            fetch_resumekey_rows("http://example.com/*", None, None, mock_session, {})
        )

        self.assertEqual(
            rows,
            [["http://a.example/", "200"], ["dns:a.example", "200"]],
        )
        self.assertIsNone(last_key)
        self.assertEqual(mock_session.get.call_count, 1)

    @patch("requests.Session")
    def test_header_only_response_is_a_normal_end(self, mock_session_cls):
        mock_session = mock_session_cls.return_value
        mock_session.get.return_value = _json_response([["original", "statuscode"]])

        rows, last_key = _drain(
            fetch_resumekey_rows("http://example.com/*", None, None, mock_session, {})
        )

        self.assertEqual(rows, [])
        self.assertIsNone(last_key)
        self.assertEqual(mock_session.get.call_count, 1)

    @patch("requests.Session")
    def test_non_list_and_empty_rows_are_skipped(self, mock_session_cls):
        mock_session = mock_session_cls.return_value
        mock_session.get.return_value = _json_response(
            [
                ["original", "statuscode"],
                {"bad": "row"},
                ["http://a.example/", "200"],
                [],
                "invalid_string",
                ["https://b.example/", "404"],
            ]
        )

        rows, last_key = _drain(
            fetch_resumekey_rows("http://example.com/*", None, None, mock_session, {})
        )

        self.assertEqual(rows, [["http://a.example/", "200"]])
        self.assertIsNone(last_key)

    @patch("requests.Session")
    def test_repeated_response_key_raises(self, mock_session_cls):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            _json_response(
                [["original", "statuscode"], ["http://a.example/", "200"], [], ["KEY1"]]
            ),
            _json_response(
                [["original", "statuscode"], ["http://b.example/", "200"], [], ["KEY1"]]
            ),
        ]

        with self.assertRaises(CDXAPIError):
            _drain(
                fetch_resumekey_rows(
                    "http://example.com/*", None, None, mock_session, {}
                )
            )

    @patch("requests.Session")
    def test_request_side_cycle_raises(self, mock_session_cls):
        mock_session = mock_session_cls.return_value
        mock_session.get.return_value = _json_response(
            [["original", "statuscode"], ["http://a.example/", "200"], [], ["KEY0"]]
        )

        with self.assertRaises(CDXAPIError):
            _drain(
                fetch_resumekey_rows(
                    "http://example.com/*", "KEY0", None, mock_session, {}
                )
            )
        self.assertEqual(mock_session.get.call_count, 1)

    @patch("requests.Session")
    def test_key_without_rows_is_followed(self, mock_session_cls):
        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = [
            _json_response(
                [["original", "statuscode"], ["http://a.example/", "200"], [], ["KEY1"]]
            ),
            _json_response([["original", "statuscode"], [], ["KEY2"]]),
            _json_response([["original", "statuscode"], ["http://c.example/", "200"]]),
        ]

        rows, _ = _drain(
            fetch_resumekey_rows("http://example.com/*", None, None, mock_session, {})
        )

        self.assertEqual(
            rows,
            [["http://a.example/", "200"], ["http://c.example/", "200"]],
        )
        self.assertEqual(mock_session.get.call_count, 3)


TARGET = "http://example.com/*"


def _no_pagination_response():
    """A showNumPages response that makes the fetch fall back to resumeKey."""
    r = MagicMock()
    r.raise_for_status.side_effect = requests.exceptions.HTTPError("400")
    r.status_code = 400
    return r


def _no_network(url, params=None, headers=None, timeout=None):
    raise AssertionError(f"unexpected request: {params}")


def _error_messages(records: list[logging.LogRecord]) -> list[str]:
    return [r.getMessage() for r in records if r.levelno >= logging.ERROR]


def _pack_cdx_resume_key(text: str) -> str:
    """Pack `text` the way the CDX server packed its resumeKeys on 2026-12-06."""
    packed = zlib.compress(text.encode("utf-8"))
    return base64.urlsafe_b64encode(packed).decode("ascii").rstrip("=")


def _cdx_resume_key(urlkey: str, timestamp: str) -> str:
    return _pack_cdx_resume_key(f"{urlkey} {timestamp}")


def _read_cdx_resume_key(key: str | None) -> tuple[str, str] | None:
    """(urlkey, timestamp) of a key in the CDX server's format, else None."""
    if key is None or not re.fullmatch(r"[A-Za-z0-9_-]+", key):
        return None
    try:
        packed = base64.urlsafe_b64decode(key + "=" * (-len(key) % 4))
        text = zlib.decompress(packed).decode("utf-8")
    except (ValueError, zlib.error):
        return None
    parts = text.split(" ")
    if len(parts) != 2 or not re.fullmatch(r"\d{14}", parts[1]):
        return None
    return parts[0], parts[1]


def _one_capture_rows(count: int) -> list[tuple[str, str, str]]:
    """(urlkey, timestamp, original) rows of `count` URLs with one capture each."""
    urls = [f"http://example.com/p{i}" for i in range(1, count + 1)]
    return [(normalize_key(u), f"2024010{i}000000", u) for i, u in enumerate(urls, 1)]


class _ResumeKeyCdx:
    """Fake CDX server for the resumeKey fetch, resuming like the real one.

    As seen on web.archive.org on 2026-12-06, the resumeKey names the first
    row not returned, and the next response starts after the named row.
    Requires `limit`. Keys not in the server's format are recorded in
    bad_keys and end the fetch.
    """

    def __init__(self, rows: list[tuple[str, str, str]]):
        self.rows = sorted(rows)
        self.sent_keys: list[str | None] = []
        self.bad_keys: list[str] = []

    def key_for(self, index: int) -> str:
        urlkey, timestamp, _ = self.rows[index]
        return _cdx_resume_key(urlkey, timestamp)

    def keys(self) -> set[str]:
        return {normalize_key(original) for _, _, original in self.rows}

    def get(self, url, params=None, headers=None, timeout=None):
        params = params or {}
        if "showNumPages" in params:
            return _no_pagination_response()
        key = params.get("resumeKey")
        self.sent_keys.append(key)
        start = 0
        if key is not None:
            position = _read_cdx_resume_key(key)
            if position is None:
                self.bad_keys.append(key)
                return _json_response([["original"]])
            start = next(
                (i for i, row in enumerate(self.rows) if row[:2] > position),
                len(self.rows),
            )
        end = start + params["limit"]
        include_status = "statuscode" in params.get("fl", "")
        header = ["original", "statuscode"] if include_status else ["original"]
        payload = [
            header,
            *(
                [row[2], "200"] if include_status else [row[2]]
                for row in self.rows[start:end]
            ),
        ]
        if end < len(self.rows):
            payload += [[], [self.key_for(end)]]
        return _json_response(payload)


class TestBackdateResumeKey(unittest.TestCase):
    """Tests for the key sent in place of the CDX server's resumeKey."""

    def test_moves_resume_key_back(self):
        urlkey = "com,example)/p3"
        for timestamp, moved in (
            ("20240101000000", "20231231235959"),
            ("20261206123456", "20261206123455"),
        ):
            key = _backdate_resume_key(_cdx_resume_key(urlkey, timestamp))
            self.assertEqual(_read_cdx_resume_key(key), (urlkey, moved))
        for key in (
            "KEY1",
            _pack_cdx_resume_key(urlkey),
            _cdx_resume_key(urlkey, "20241301000000"),
        ):
            self.assertIsNone(_backdate_resume_key(key), key)


class TestResumeKeyCache(unittest.TestCase):
    """Tests that the resumeKey paths mark the cache complete only when done."""

    def setUp(self):
        self.tmpdir = tempfile.mkdtemp()
        self.cache = os.path.join(self.tmpdir, "cache.db")

    def tearDown(self):
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def _make_cache(
        self,
        target: str = TARGET,
        completed: str = "0",
        mode: str | None = "resumekey",
        urls: tuple[str, ...] | list[str] = (),
        marked: bool = False,
        resume_key: str | None = None,
    ):
        conn = open_db(self.cache)
        try:
            meta = {**expected_meta(target, {}, None), "completed": completed}
            if mode is not None:
                meta["mode"] = mode
            if resume_key is not None:
                meta["resume_key"] = resume_key
            if marked:
                meta["resumekey_v"] = RESUMEKEY_FETCH_VERSION
            write_meta(conn, meta)
            insert_urls(conn, [normalize_key(u) for u in urls])
        finally:
            conn.close()

    def _state(self):
        conn = sqlite3.connect(self.cache)
        try:
            keys = {r[0] for r in conn.execute("SELECT key FROM archived;")}
            return keys, read_meta(conn)
        finally:
            conn.close()

    @patch("requests.Session")
    def test_fallback_repeated_key_leaves_cache_incomplete(self, mock_session_cls):
        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _no_pagination_response()
            if params.get("resumeKey") is None:
                return _resumekey_json_response(
                    [["original"], ["http://a.example/"], [], ["KEY1"]]
                )
            return _resumekey_json_response(
                [["original"], ["http://b.example/"], [], ["KEY1"]]
            )

        mock_session_cls.return_value.get.side_effect = _route

        with self.assertRaises(CDXAPIError):
            ensure_archived_db(TARGET, self.cache, workers=1)

        keys, meta = self._state()
        self.assertEqual(meta.get("completed"), "0")
        self.assertEqual(meta.get("mode"), "resumekey")
        self.assertIn(normalize_key("http://a.example/"), keys)

    @patch("requests.Session")
    def test_fallback_key_without_rows_continues(self, mock_session_cls):
        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _no_pagination_response()
            key = params.get("resumeKey")
            if key is None:
                return _resumekey_json_response(
                    [["original"], ["http://a.example/"], [], ["KEY1"]]
                )
            if key == "KEY1":
                return _resumekey_json_response([["original"], [], ["KEY2"]])
            if key == "KEY2":
                return _resumekey_json_response([["original"], ["http://c.example/"]])
            raise AssertionError(f"unexpected params: {params}")

        mock_session_cls.return_value.get.side_effect = _route

        ensure_archived_db(TARGET, self.cache, workers=1)

        keys, meta = self._state()
        self.assertEqual(meta.get("completed"), "1")
        self.assertEqual(
            keys,
            {normalize_key("http://a.example/"), normalize_key("http://c.example/")},
        )

    @patch("requests.Session")
    def test_resume_key_cycle_leaves_cache_incomplete(self, mock_session_cls):
        self._make_cache(urls=["http://a.example/"], resume_key="KEY1", marked=True)
        mock_session_cls.return_value.get.return_value = _resumekey_json_response(
            [["original"], ["http://b.example/"], [], ["KEY1"]]
        )

        with self.assertRaises(CDXAPIError):
            ensure_archived_db(TARGET, self.cache)

        keys, meta = self._state()
        self.assertEqual(meta.get("completed"), "0")
        self.assertIn(normalize_key("http://b.example/"), keys)

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_rows_before_a_failure_survive_resume(self, mock_session_cls, _sleep):
        def _route_fail(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _no_pagination_response()
            if params.get("resumeKey") is None:
                return _resumekey_json_response(
                    [["original"], ["http://a.example/"], [], ["KEY1"]]
                )
            raise requests.exceptions.ConnectionError("down")

        mock_session_cls.return_value.get.side_effect = _route_fail
        with self.assertRaises(CDXAPIError):
            ensure_archived_db(TARGET, self.cache, workers=1)

        keys, meta = self._state()
        self.assertEqual(keys, {normalize_key("http://a.example/")})
        self.assertEqual(meta.get("completed"), "0")
        self.assertEqual(meta.get("resumekey_v"), RESUMEKEY_FETCH_VERSION)
        self.assertEqual(meta.get("resume_key"), "KEY1")

        def _route_resume(url, params=None, headers=None, timeout=None):
            params = params or {}
            if params.get("resumeKey") == "KEY1":
                return _resumekey_json_response([["original"], ["http://b.example/"]])
            raise AssertionError(f"unexpected params: {params}")

        mock_session_cls.return_value.get.side_effect = _route_resume
        ensure_archived_db(TARGET, self.cache)

        keys, meta = self._state()
        self.assertEqual(
            keys,
            {normalize_key("http://a.example/"), normalize_key("http://b.example/")},
        )
        self.assertEqual(meta.get("completed"), "1")
        self.assertEqual(meta.get("resumekey_v"), RESUMEKEY_FETCH_VERSION)

    @staticmethod
    def _route_fail_after_one_row(url, params=None, headers=None, timeout=None):
        params = params or {}
        if "showNumPages" in params:
            return _no_pagination_response()
        if params.get("resumeKey") is None:
            return _resumekey_json_response(
                [["original"], ["http://a.example/"], [], ["KEY1"]]
            )
        raise requests.exceptions.ConnectionError("down")

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_resume_hint_logged_after_rows_are_saved(self, mock_session_cls, _sleep):
        input_file = Path(self.enterContext(tempfile.TemporaryDirectory())) / "urls.txt"
        input_file.touch()
        mock_session_cls.return_value.get.side_effect = self._route_fail_after_one_row

        with (
            self.assertLogs("waygap", level="INFO") as logs,
            patch(
                "sys.argv",
                [
                    "waygap.py",
                    TARGET,
                    "--input",
                    str(input_file),
                    "--cache",
                    self.cache,
                    "--workers",
                    "1",
                ],
            ),
        ):
            self.assertEqual(main(), 1)

        self.assertEqual(
            _error_messages(logs.records),
            [
                "Fetched rows stored (1 unique URLs).",
                "CDX API fetch error: CDX API fetch error (max retries reached): down",
                "Failed at resumeKey=KEY1. Re-run the same command to resume.",
            ],
        )

    @patch("waygap.insert_urls", side_effect=sqlite3.OperationalError("disk full"))
    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_no_resume_hint_when_saving_rows_fails(
        self, mock_session_cls, _sleep, _insert
    ):
        input_file = Path(self.enterContext(tempfile.TemporaryDirectory())) / "urls.txt"
        input_file.touch()
        # The rows before KEY1 are not stored, so resuming from KEY1 would
        # leave them missing from a cache that is later marked complete.
        mock_session_cls.return_value.get.side_effect = self._route_fail_after_one_row

        with (
            self.assertLogs("waygap", level="INFO") as logs,
            patch(
                "sys.argv",
                [
                    "waygap.py",
                    TARGET,
                    "--input",
                    str(input_file),
                    "--cache",
                    self.cache,
                    "--workers",
                    "1",
                ],
            ),
        ):
            self.assertEqual(main(), 1)

        # Once at the end of the response and once more when the run stops.
        self.assertEqual(_insert.call_count, 2)
        for call in _insert.call_args_list:
            self.assertEqual(call.args[1], [normalize_key("http://a.example/")])
        self.assertEqual(
            _error_messages(logs.records),
            [
                f"Cache database error for {self.cache}: disk full. "
                "If you suspect corruption, use --refresh for a recognized cache or choose a different --cache path."
            ],
        )
        keys, meta = self._state()
        self.assertEqual(keys, set())
        self.assertEqual(meta.get("completed"), "0")
        self.assertNotIn("resume_key", meta)

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_no_resume_hint_when_checkpoint_cannot_be_saved(
        self, mock_session_cls, _sleep
    ):
        input_file = Path(self.enterContext(tempfile.TemporaryDirectory())) / "urls.txt"
        input_file.touch()
        mock_session_cls.return_value.get.side_effect = self._route_fail_after_one_row
        original_write = write_meta

        def write(conn, values):
            if "resume_key" in values:
                raise sqlite3.OperationalError("checkpoint full")
            original_write(conn, values)

        with (
            patch("waygap.write_meta", side_effect=write),
            self.assertLogs("waygap", level="INFO") as logs,
            patch(
                "sys.argv",
                [
                    "waygap.py",
                    TARGET,
                    "--input",
                    str(input_file),
                    "--cache",
                    self.cache,
                ],
            ),
        ):
            self.assertEqual(main(), 1)
        keys, meta = self._state()
        self.assertEqual(keys, {normalize_key("http://a.example/")})
        self.assertEqual(meta.get("completed"), "0")
        self.assertNotIn("resume_key", meta)
        self.assertEqual(
            _error_messages(logs.records),
            [
                f"Cache database error for {self.cache}: checkpoint full. "
                "If you suspect corruption, use --refresh for a recognized cache or choose a different --cache path."
            ],
        )

    @patch("requests.Session")
    def test_pre_checkpoint_completed_cache_is_fetched_again(self, mock_session_cls):
        self._make_cache(completed="1", urls=["http://a.example/"])
        conn = open_db(self.cache)
        try:
            write_meta(conn, {"resumekey_v": "2"})
        finally:
            conn.close()
        mock_session_cls.return_value.get.side_effect = (
            lambda url, params=None, **kwargs: (
                _no_pagination_response()
                if "showNumPages" in (params or {})
                else _resumekey_json_response([["original"], ["http://b.example/"]])
            )
        )
        ensure_archived_db(TARGET, self.cache)
        keys, meta = self._state()
        self.assertEqual(
            keys, {normalize_key(u) for u in ["http://a.example/", "http://b.example/"]}
        )
        self.assertEqual(meta.get("completed"), "1")
        self.assertEqual(meta.get("resumekey_v"), RESUMEKEY_FETCH_VERSION)

    @patch("requests.Session")
    def test_rows_before_an_interrupt_survive(self, mock_session_cls):
        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _no_pagination_response()
            if params.get("resumeKey") is None:
                return _resumekey_json_response(
                    [["original"], ["http://a.example/"], [], ["KEY1"]]
                )
            raise KeyboardInterrupt

        mock_session_cls.return_value.get.side_effect = _route
        with self.assertRaises(KeyboardInterrupt):
            ensure_archived_db(TARGET, self.cache, workers=1)

        keys, meta = self._state()
        self.assertEqual(keys, {normalize_key("http://a.example/")})
        self.assertEqual(meta.get("completed"), "0")

    @patch("requests.Session")
    def test_legacy_completed_resumekey_cache_is_fetched_again(self, mock_session_cls):
        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _no_pagination_response()
            if params.get("resumeKey") is None:
                return _resumekey_json_response([["original"], ["http://b.example/"]])
            raise AssertionError(f"unexpected params: {params}")

        mock_session_cls.return_value.get.side_effect = _route
        # None: before resumekey_v; "3": dropped the rows named by resumeKeys.
        for version in (None, "3"):
            with self.subTest(resumekey_v=version):
                if os.path.exists(self.cache):
                    os.remove(self.cache)
                self._make_cache(completed="1", urls=["http://a.example/"])
                if version is not None:
                    conn = open_db(self.cache)
                    try:
                        write_meta(conn, {"resumekey_v": version})
                    finally:
                        conn.close()

                with self.assertLogs("waygap", level="INFO") as logs:
                    ensure_archived_db(TARGET, self.cache, workers=1)

                self.assertIn(
                    f"{self.cache} was completed by an earlier version in "
                    "resumeKey mode and may be missing rows; fetching again",
                    [r.getMessage() for r in logs.records],
                )
                keys, meta = self._state()
                self.assertEqual(
                    keys,
                    {
                        normalize_key("http://a.example/"),
                        normalize_key("http://b.example/"),
                    },
                )
                self.assertEqual(meta.get("completed"), "1")
                self.assertEqual(meta.get("resumekey_v"), RESUMEKEY_FETCH_VERSION)

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_legacy_completed_resumekey_cache_stays_incomplete_on_failure(
        self, mock_session_cls, _sleep
    ):
        self._make_cache(completed="1", urls=["http://a.example/"])

        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _no_pagination_response()
            raise requests.exceptions.ConnectionError("down")

        mock_session_cls.return_value.get.side_effect = _route
        with self.assertRaises(CDXAPIError):
            ensure_archived_db(TARGET, self.cache, workers=1)

        keys, meta = self._state()
        self.assertEqual(keys, {normalize_key("http://a.example/")})
        self.assertEqual(meta.get("completed"), "0")

    @patch("requests.Session")
    def test_marked_completed_resumekey_cache_is_reused(self, mock_session_cls):
        self._make_cache(completed="1", urls=["http://a.example/"], marked=True)
        mock_session_cls.return_value.get.side_effect = _no_network

        ensure_archived_db(TARGET, self.cache)

        keys, meta = self._state()
        self.assertEqual(keys, {normalize_key("http://a.example/")})
        self.assertEqual(meta.get("completed"), "1")

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_resumed_failure_advances_checkpoint_after_saving_rows(
        self, mock_session_cls, _sleep
    ):
        self._make_cache(urls=["http://a.example/"], resume_key="KEY1", marked=True)

        def route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if params.get("resumeKey") == "KEY1":
                return _resumekey_json_response(
                    [["original"], ["http://b.example/"], [], ["KEY2"]]
                )
            raise requests.exceptions.ConnectionError("down")

        mock_session_cls.return_value.get.side_effect = route
        with self.assertRaises(CDXAPIError):
            ensure_archived_db(TARGET, self.cache)
        keys, meta = self._state()
        self.assertEqual(
            keys, {normalize_key(u) for u in ["http://a.example/", "http://b.example/"]}
        )
        self.assertEqual(meta.get("resume_key"), "KEY2")
        self.assertEqual(meta.get("completed"), "0")

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_restart_invalidates_old_checkpoint_before_first_request(
        self, mock_session_cls, _sleep
    ):
        self._make_cache(urls=["http://a.example/"], resume_key="KEY1")
        conn = open_db(self.cache)
        try:
            write_meta(conn, {"resumekey_v": "2"})
        finally:
            conn.close()

        def route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _no_pagination_response()
            self.assertNotIn("resumeKey", params)
            raise requests.exceptions.ConnectionError("down")

        mock_session_cls.return_value.get.side_effect = route
        with self.assertRaises(CDXAPIError):
            ensure_archived_db(TARGET, self.cache)

        keys, meta = self._state()
        self.assertEqual(keys, {normalize_key("http://a.example/")})
        self.assertEqual(meta.get("completed"), "0")
        self.assertEqual(meta.get("resumekey_v"), RESUMEKEY_FETCH_VERSION)
        self.assertNotIn("resume_key", meta)

    @patch("requests.Session")
    def test_limit_chain_keeps_rows_named_by_resume_keys(self, mock_session_cls):
        server = _ResumeKeyCdx(_one_capture_rows(5))
        mock_session_cls.return_value.get.side_effect = server.get

        ensure_archived_db(TARGET, self.cache, limit=2, workers=1)

        keys, meta = self._state()
        self.assertEqual(keys, server.keys())
        self.assertEqual(server.bad_keys, [])
        self.assertEqual(meta.get("completed"), "1")

    @patch("requests.Session")
    def test_resume_keeps_row_named_by_saved_key(self, mock_session_cls):
        server = _ResumeKeyCdx(_one_capture_rows(5))
        saved_key = server.key_for(2)
        self._make_cache(
            urls=[original for _, _, original in server.rows[:2]],
            resume_key=saved_key,
            marked=True,
        )
        mock_session_cls.return_value.get.side_effect = server.get

        ensure_archived_db(TARGET, self.cache, limit=2)

        keys, meta = self._state()
        self.assertEqual(keys, server.keys())
        self.assertEqual(server.bad_keys, [])
        self.assertEqual(meta.get("completed"), "1")

    _UNRECOGNIZED_KEY_WARNINGS = [
        (
            "WARNING",
            f"resumeKey format not recognized: {key}. "
            "Sending it unchanged, so the row it names may be missing.",
        )
        for key in ("KEY1", "KEY2")
    ]

    @staticmethod
    def _route_unrecognized_keys(sent_keys: list[str | None]):
        chunks = {
            None: [["original"], ["http://a.example/"], [], ["KEY1"]],
            "KEY1": [["original"], ["http://b.example/"], [], ["KEY2"]],
            "KEY2": [["original"], ["http://c.example/"]],
        }

        def route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _no_pagination_response()
            key = params.get("resumeKey")
            sent_keys.append(key)
            # An unexpected key ends the fetch; the caller checks sent_keys.
            return _resumekey_json_response(chunks.get(key, [["original"]]))

        return route

    @staticmethod
    def _unrecognized_key_warnings(records: list[logging.LogRecord]):
        return [
            (r.levelname, r.getMessage())
            for r in records
            if "resumeKey format" in r.getMessage()
        ]

    @patch("requests.Session")
    def test_unrecognized_resume_key_is_sent_unchanged(self, mock_session_cls):
        sent: list[str | None] = []
        mock_session_cls.return_value.get.side_effect = self._route_unrecognized_keys(
            sent
        )

        with self.assertLogs("waygap", level="INFO") as logs:
            ensure_archived_db(TARGET, self.cache, workers=1)

        self.assertEqual(
            self._unrecognized_key_warnings(logs.records),
            self._UNRECOGNIZED_KEY_WARNINGS,
        )
        self.assertEqual(sent, [None, "KEY1", "KEY2"])
        keys, meta = self._state()
        self.assertEqual(keys, {normalize_key(f"http://{c}.example/") for c in "abc"})
        self.assertEqual(meta.get("completed"), "1")

    @patch("requests.Session")
    def test_cli_unrecognized_resume_key_exits_0(self, mock_session_cls):
        input_file = Path(self.tmpdir) / "urls.txt"
        input_file.write_text("http://a.example/\n", encoding="utf-8")
        sent: list[str | None] = []
        mock_session_cls.return_value.get.side_effect = self._route_unrecognized_keys(
            sent
        )

        with (
            self.assertLogs("waygap", level="INFO") as logs,
            patch(
                "sys.argv",
                [
                    "waygap.py",
                    TARGET,
                    "--input",
                    str(input_file),
                    "--output",
                    str(Path(self.tmpdir) / "not_archived.txt"),
                    "--cache",
                    self.cache,
                ],
            ),
        ):
            self.assertEqual(main(), 0)

        self.assertEqual(
            self._unrecognized_key_warnings(logs.records),
            self._UNRECOGNIZED_KEY_WARNINGS,
        )
        self.assertEqual(sent, [None, "KEY1", "KEY2"])
        messages = [r.getMessage() for r in logs.records]
        self.assertFalse(any("Unexpected error" in m for m in messages), messages)


@pytest.mark.parametrize(
    ("source", "options", "conflict"),
    [
        ("urls.txt", ["--output", "urls.txt"], "--input and --output"),
        ("not_archived.txt", [], "--input and --output"),
        ("archived.txt", ["--output-archived"], "--input and --output-archived"),
        (
            "urls.txt",
            ["--output", "new/../both.txt", "--output-archived", "both.txt"],
            "--output and --output-archived",
        ),
        ("urls.txt", ["--cache", "urls.txt", "--refresh"], "--input and --cache"),
        ("archived_cdx.db-journal", [], "--input and the --cache rollback journal"),
        (
            "urls.txt",
            ["--output", "archived_cdx.db-journal"],
            "--output and the --cache rollback journal",
        ),
        (
            "urls.txt",
            ["--output-archived", "archived_cdx.db-journal"],
            "--output-archived and the --cache rollback journal",
        ),
        ("archived_cdx.db-wal", [], "--input and the --cache WAL"),
        (
            "urls.txt",
            ["--output", "archived_cdx.db-wal"],
            "--output and the --cache WAL",
        ),
        (
            "urls.txt",
            ["--output-archived", "archived_cdx.db-wal"],
            "--output-archived and the --cache WAL",
        ),
        ("urls.txt", ["--output", "archived_cdx.db"], "--output and --cache"),
    ],
    ids=[
        "explicit",
        "default-output",
        "default-archived",
        "outputs",
        "refresh",
        "journal-input",
        "journal-output",
        "journal-archived",
        "wal-input",
        "wal-output",
        "wal-archived",
        "cache",
    ],
)
def test_overlapping_files_stop_before_fetch(
    tmp_path, monkeypatch, caplog, source, options, conflict
):
    monkeypatch.chdir(tmp_path)
    urls = b"https://example.com/a\nhttps://example.com/b\n"
    Path(source).write_bytes(urls)
    open_db("cache.db").close()
    with (
        patch("sys.argv", ["waygap", TARGET, "--input", source, *options]),
        patch("waygap.ensure_archived_db", return_value="cache.db") as fetch,
    ):
        status = main()
    assert Path(source).read_bytes() == urls
    assert status == 1
    fetch.assert_not_called()
    assert conflict in caplog.text
    assert set(tmp_path.iterdir()) == {tmp_path / source, tmp_path / "cache.db"}


def test_windows_short_cache_name_keeps_its_own_journal(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    # Simulate 8.3 expansion even on volumes where short names are disabled.
    short = Path("ARCHIV~1.DB")
    expanded = tmp_path / "archived_cdx.db"
    resolve = Path.resolve

    def expand(path):
        return expanded if path == short else resolve(path)

    monkeypatch.setattr(waygap.sys, "platform", "win32")
    monkeypatch.setattr(Path, "resolve", expand)
    with pytest.raises(
        InputFileError, match="--input and the --cache rollback journal"
    ):
        waygap._check_distinct_files("ARCHIV~1.DB-journal", None, None, str(short))
    waygap._check_distinct_files("archived_cdx.db-journal", None, None, str(short))


@pytest.mark.skipif(os.name != "nt", reason="Windows filename normalization")
@pytest.mark.parametrize("cache", ["cache.db.", "cache.db "], ids=["dot", "space"])
def test_windows_cache_journal_trims_trailing_dot_or_space(
    tmp_path, monkeypatch, cache
):
    monkeypatch.chdir(tmp_path)
    with pytest.raises(
        InputFileError, match="--input and the --cache rollback journal"
    ):
        waygap._check_distinct_files("cache.db-journal", None, None, cache)
    waygap._check_distinct_files(f"{cache}-journal", None, None, cache)


@pytest.mark.skipif(os.name != "posix", reason="POSIX cache symlink resolution")
@pytest.mark.parametrize(
    ("refresh", "conflict", "safe"),
    [
        (False, "real.db-journal", "cache.db-journal"),
        (True, "cache.db-journal", "real.db-journal"),
    ],
)
def test_cache_symlink_journal_with_and_without_refresh(
    tmp_path, monkeypatch, refresh, conflict, safe
):
    monkeypatch.chdir(tmp_path)
    Path("real.db").touch()
    Path("cache.db").symlink_to("real.db")
    with pytest.raises(
        InputFileError, match="--input and the --cache rollback journal"
    ):
        waygap._check_distinct_files(conflict, None, None, "cache.db", refresh=refresh)
    waygap._check_distinct_files(safe, None, None, "cache.db", refresh=refresh)


def test_no_cache_ignores_overlapping_cache_path(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    Path("urls.txt").write_bytes(b"https://example.com/a\n")
    with contextlib.closing(open_db("cache.db")) as conn:
        waygap.write_meta(
            conn, {**waygap.expected_meta(TARGET, {}, None), "completed": "1"}
        )
    with (
        patch("sys.argv", ["waygap", TARGET, "--cache", "urls.txt", "--no-cache"]),
        patch("waygap.ensure_archived_db", return_value="cache.db"),
    ):
        assert main() == 0
    assert (
        Path("not_archived.txt").read_text(encoding="utf-8")
        == "https://example.com/a\n"
    )


def test_interrupted_scan_preserves_both_outputs(tmp_path):
    source = tmp_path / "urls.txt"
    source.write_bytes(b"https://example.com/a\nhttps://example.com/b\n")
    cache = str(tmp_path / "cache.db")
    open_db(cache).close()
    missing = tmp_path / "missing.txt"
    archived = tmp_path / "archived.txt"
    missing.write_bytes(b"previous missing")
    archived.write_bytes(b"previous archived")
    with (
        patch("waygap.batch_lookup_found", side_effect=[set(), KeyboardInterrupt]),
        pytest.raises(KeyboardInterrupt),
    ):
        scan_input_against_db(
            str(source),
            cache,
            output_file=str(missing),
            output_archived=str(archived),
            batch_size=1,
        )
    assert missing.read_bytes() == b"previous missing"
    assert archived.read_bytes() == b"previous archived"


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="needs os.mkfifo")
def test_scan_streams_to_fifo_during_matching(tmp_path):
    source = tmp_path / "urls.txt"
    source.write_bytes(b"https://example.com/a\nhttps://example.com/b\n")
    cache = str(tmp_path / "cache.db")
    open_db(cache).close()
    fifo = tmp_path / "missing.fifo"
    os.mkfifo(fifo)

    def lookups():
        yield set()
        assert reader.read() == b"https://example.com/a\n"
        yield set()

    with (
        os.fdopen(os.open(fifo, os.O_RDONLY | os.O_NONBLOCK), "rb") as reader,
        patch("waygap.batch_lookup_found", side_effect=lookups()),
    ):
        scan_input_against_db(str(source), cache, output_file=str(fifo), batch_size=1)
        assert reader.read() == b"https://example.com/b\n"


@pytest.mark.parametrize(
    ("destination", "stage", "close_error"),
    [
        ("not_archived.txt", "before_copy", None),
        ("not_archived.txt", "partial_copy", None),
        ("archived.txt", "partial_copy", None),
        ("not_archived.txt", "flush", OSError),
        ("not_archived.txt", "flush", KeyboardInterrupt),
    ],
)
def test_cli_interrupt_during_publish_keeps_complete_result(
    tmp_path, monkeypatch, caplog, completed_cache, destination, stage, close_error
):
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    missing = tmp_path / "not_archived.txt"
    archived = tmp_path / "archived.txt"
    for path in (missing, archived):
        path.write_bytes(b"previous output\n")
    target = tmp_path / destination
    original_copy = shutil.copyfileobj
    flush = MagicMock(side_effect=[KeyboardInterrupt, close_error])

    def interrupt(src, dest):
        if Path(dest.name) != target:
            return original_copy(src, dest)
        if stage == "flush":
            original_copy(src, dest)
            dest.flush = flush
            return
        if stage == "partial_copy":
            dest.write(src.readline())
        raise KeyboardInterrupt

    monkeypatch.setattr(shutil, "copyfileobj", interrupt)
    get = MagicMock()
    assert (
        _run_resumekey_cli(
            tmp_path,
            monkeypatch,
            get,
            "--output-archived",
            str(archived),
            cache=completed_cache,
            urls=(_P[0], _P[0], _P[1], _P[2]),
        )
        == 130
    )
    get.assert_not_called()
    if stage == "flush":
        assert flush.call_count == 2
    [saved] = tmp_path.glob("waygap-results-*")
    assert str(target) in caplog.text
    assert str(saved) in caplog.text
    expected = _P[1:3] if target == missing else [_P[0], _P[0]]
    assert saved.read_text(encoding="utf-8").splitlines() == expected
    if target == missing:
        assert archived.read_bytes() == b"previous output\n"
    else:
        assert missing.read_text(encoding="utf-8").splitlines() == _P[1:3]


def test_cli_interrupt_during_db_close_preserves_recovery_path(
    tmp_path, monkeypatch, caplog, completed_cache
):
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    copy = MagicMock(side_effect=KeyboardInterrupt)
    interrupt_close = MagicMock(side_effect=KeyboardInterrupt)

    class InterruptedConnection(sqlite3.Connection):
        def close(self):
            super().close()
            if copy.called:
                interrupt_close()

    monkeypatch.setattr(sqlite3, "connect", InterruptedConnection)
    monkeypatch.setattr(shutil, "copyfileobj", copy)
    get = MagicMock()
    assert (
        _run_resumekey_cli(
            tmp_path, monkeypatch, get, cache=completed_cache, urls=_P[1:3]
        )
        == 130
    )
    get.assert_not_called()
    interrupt_close.assert_called_once()
    [saved] = tmp_path.glob("waygap-results-*")
    assert str(tmp_path / "not_archived.txt") in caplog.text
    assert str(saved) in caplog.text
    assert saved.read_text(encoding="utf-8").splitlines() == _P[1:3]


@pytest.mark.parametrize("failure", ["copy", "flush_and_close"])
def test_failed_copy_keeps_complete_result(tmp_path, monkeypatch, failure):
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    source = tmp_path / "urls.txt"
    source.write_bytes(b"https://example.com/a\nhttps://example.com/b\n")
    cache = str(tmp_path / "cache.db")
    open_db(cache).close()
    output = tmp_path / "missing.txt"
    output.write_bytes(b"old")

    flush = MagicMock(side_effect=[OSError("write failed"), OSError("close failed")])

    def fail_copy(src, dest):
        if failure == "copy":
            dest.write(src.readline())
            raise OSError("write failed")
        dest.write(src.read())
        dest.flush = flush

    with (
        patch("waygap.shutil.copyfileobj", fail_copy),
        pytest.raises(waygap.OutputFileError, match="write failed") as error,
    ):
        scan_input_against_db(str(source), cache, output_file=str(output))
    if failure == "flush_and_close":
        assert flush.call_count == 2
    [saved] = tmp_path.glob("waygap-results-*")
    assert str(saved) in str(error.value)
    assert saved.read_text() == source.read_text()


@pytest.mark.parametrize(
    "outcome", ["success", "one_byte_short", "query_error", "zero_unit"]
)
def test_windows_output_volume_without_root_access(tmp_path, monkeypatch, outcome):
    import ctypes
    import struct
    import sys

    source = tmp_path / "urls.txt"
    source.write_text("https://example.com/a\n", encoding="utf-8")
    cache = str(tmp_path / "cache.db")
    open_db(cache).close()
    dest = tmp_path / "result"
    dest.write_bytes(b"previous result")
    handle = (1 << (8 * ctypes.sizeof(ctypes.c_void_p) - 2)) + 5
    denied = PermissionError("volume root is not listable")

    def get_handle(fd):
        assert os.path.samestat(os.fstat(fd), dest.stat())
        return handle

    def query(actual_handle, io_status, info, length, info_class):
        assert actual_handle == handle and info_class == 3  # FileFsSizeInformation
        data = struct.pack("=qqII", 100, 50, 0 if outcome == "zero_unit" else 8, 512)
        assert length == len(data)
        ctypes.memmove(info, data, len(data))
        ctypes.cast(io_status, ctypes.POINTER(ctypes.c_size_t))[1] = len(data)
        return -1073741790 if outcome == "query_error" else 0  # STATUS_ACCESS_DENIED

    ntdll = MagicMock()
    ntdll.NtQueryVolumeInformationFile.side_effect = query
    ntdll.RtlNtStatusToDosError.return_value = 5
    kernel32 = MagicMock()

    def volume_root(name, buffer, length):
        buffer.value = "C:\\"
        return 1

    kernel32.GetVolumePathNameW.side_effect = volume_root
    kernel32.GetDiskFreeSpaceW.return_value = 0
    with monkeypatch.context() as m:
        m.setattr(waygap.sys, "platform", "win32")
        m.setitem(sys.modules, "msvcrt", MagicMock(get_osfhandle=get_handle))
        m.setattr(
            ctypes,
            "WinDLL",
            lambda name, **kw: {"ntdll": ntdll, "kernel32": kernel32}[name],
            raising=False,
        )
        m.setattr(ctypes, "get_last_error", lambda: 5, raising=False)
        m.setattr(ctypes, "WinError", MagicMock(return_value=denied), raising=False)
        usage = MagicMock(
            return_value=MagicMock(free=4095 if outcome == "one_byte_short" else 4096)
        )
        m.setattr(waygap.shutil, "disk_usage", usage)
        if outcome == "success":
            scan_input_against_db(str(source), cache, output_file=str(dest))
            assert dest.read_text(encoding="utf-8") == source.read_text(
                encoding="utf-8"
            )
        else:
            with pytest.raises(waygap.OutputFileError, match="result") as exc:
                scan_input_against_db(str(source), cache, output_file=str(dest))
            assert dest.read_bytes() == b"previous result"
            if outcome == "query_error":
                assert exc.value.__cause__ is denied
            if outcome == "one_byte_short":
                cause = exc.value.__cause__
                assert isinstance(cause, OSError) and cause.errno == errno.ENOSPC
        if outcome in {"success", "one_byte_short"}:
            usage.assert_called_once_with(tmp_path.resolve())
    ntdll.NtQueryVolumeInformationFile.assert_called_once()
    kernel32.GetDiskFreeSpaceW.assert_not_called()


@pytest.mark.parametrize(
    "fragment,block,unit", [(1024, 4096, 1024), (0, 4096, 4096), (0, 0, None)]
)
def test_posix_filesystem_allocation_unit(monkeypatch, tmp_path, fragment, block, unit):
    fs = MagicMock(return_value=MagicMock(f_frsize=fragment, f_bsize=block))
    with (tmp_path / "result").open("a") as dest, monkeypatch.context() as m:
        m.setattr(waygap.sys, "platform", "darwin")
        m.setattr(waygap.os, "fstatvfs", fs, raising=False)
        if unit is None:
            with pytest.raises(OSError) as exc:
                waygap._filesystem_allocation_unit(dest)
            assert exc.value.errno == errno.EIO
        else:
            assert waygap._filesystem_allocation_unit(dest) == unit
        fs.assert_called_once_with(dest.fileno())


@pytest.mark.parametrize("free", [0, 4096, 8191])
def test_insufficient_space_preserves_both_outputs(tmp_path, free):
    source = tmp_path / "urls.txt"
    source.write_bytes(b"https://example.com/a\nhttps://example.com/b\n")
    cache = str(tmp_path / "cache.db")
    with contextlib.closing(open_db(cache)) as conn:
        insert_urls(conn, [normalize_key("https://example.com/b")])
    missing = tmp_path / "missing.txt"
    archived = tmp_path / "archived.txt"
    missing.write_bytes(b"old")
    archived.write_bytes(b"prior")

    # Each separately allocated file needs a block even though both fit in one
    # block of logical bytes. Check both before truncating either old result.
    with (
        patch("waygap._filesystem_allocation_unit", return_value=4096),
        patch("waygap.shutil.disk_usage") as usage,
    ):
        usage.return_value.free = free
        with pytest.raises(
            waygap.OutputFileError, match="Not enough disk space"
        ) as error:
            scan_input_against_db(
                str(source),
                cache,
                output_file=str(missing),
                output_archived=str(archived),
            )
    assert str(missing if free == 0 else archived) in str(error.value)
    assert isinstance(error.value.__cause__, OSError)
    assert error.value.__cause__.errno == errno.ENOSPC
    assert missing.read_bytes() == b"old"
    assert archived.read_bytes() == b"prior"


@pytest.mark.parametrize("size,free", [(0, 0), (4096, 4096), (4097, 8192)])
def test_exact_allocation_space_accepts_results(tmp_path, size, free):
    source = tmp_path / "urls.txt"
    prefix = "https://example.com/"
    result = (
        prefix + "a" * (size - len(prefix) - len(os.linesep)) + os.linesep
        if size
        else ""
    )
    source.write_bytes(result.encode())
    cache = str(tmp_path / "cache.db")
    open_db(cache).close()
    missing = tmp_path / "missing.txt"
    archived = tmp_path / "archived.txt"
    missing.write_bytes(b"old")
    archived.write_bytes(b"prior")

    with (
        patch("waygap._filesystem_allocation_unit", return_value=4096),
        patch("waygap.shutil.disk_usage") as usage,
    ):
        usage.return_value.free = free
        scan_input_against_db(
            str(source), cache, output_file=str(missing), output_archived=str(archived)
        )
    assert missing.read_bytes() == result.encode()
    assert archived.read_bytes() == b""


def test_successful_scan_replaces_existing_results(tmp_path):
    source = tmp_path / "urls.txt"
    source.write_bytes(b"https://example.com/a\n")
    cache = str(tmp_path / "cache.db")
    open_db(cache).close()
    missing = tmp_path / "missing.txt"
    archived = tmp_path / "archived.txt"
    missing.write_bytes(b"old results" * 10)
    archived.write_bytes(b"previous archived")
    scan_input_against_db(
        str(source), cache, output_file=str(missing), output_archived=str(archived)
    )
    assert missing.read_text(encoding="utf-8") == "https://example.com/a\n"
    assert archived.read_bytes() == b""


def test_second_output_open_failure_preserves_first(tmp_path):
    source = tmp_path / "urls.txt"
    source.write_bytes(b"https://example.com/a\n")
    cache = str(tmp_path / "cache.db")
    open_db(cache).close()
    missing = tmp_path / "missing.txt"
    missing.write_bytes(b"previous missing")
    with pytest.raises(OSError):
        scan_input_against_db(
            str(source), cache, output_file=str(missing), output_archived=str(tmp_path)
        )
    assert missing.read_bytes() == b"previous missing"


def test_scan_rejects_hard_link_to_input(tmp_path):
    source = tmp_path / "urls.txt"
    source.write_bytes(b"https://example.com/a\n")
    alias = tmp_path / "alias.txt"
    alias.hardlink_to(source)
    cache = str(tmp_path / "cache.db")
    open_db(cache).close()

    with pytest.raises(InputFileError, match="--input and --output-archived"):
        scan_input_against_db(str(source), cache, output_archived=str(alias))
    assert source.read_bytes() == b"https://example.com/a\n"


def test_new_outputs_differing_only_in_case(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    Path("urls.txt").write_bytes(b"https://example.com/a\nhttps://example.com/b\n")
    with contextlib.closing(open_db("cache.db")) as conn:
        insert_urls(conn, [normalize_key("https://example.com/b")])

    def scan():
        scan_input_against_db(
            "urls.txt", "cache.db", output_file="out.txt", output_archived="OUT.TXT"
        )

    if Path("URLS.TXT").exists():
        with pytest.raises(InputFileError, match="--output and --output-archived"):
            scan()
        assert not Path("out.txt").exists()
        assert not Path("OUT.TXT").exists()
    else:
        scan()
        assert Path("out.txt").read_text(encoding="utf-8") == "https://example.com/a\n"
        assert Path("OUT.TXT").read_text(encoding="utf-8") == "https://example.com/b\n"


@pytest.mark.parametrize(
    ("options", "conflict"),
    [
        (
            ["--output", "out.txt", "--output-archived", "OUT.TXT"],
            "--output and --output-archived",
        ),
        (["--output", "ARCHIVED_CDX.DB"], "--output and --cache"),
    ],
    ids=["outputs-case", "cache-case"],
)
def test_main_case_only_new_files_stop_before_fetch(
    tmp_path, monkeypatch, caplog, options, conflict
):
    monkeypatch.chdir(tmp_path)
    urls = b"https://example.com/a\nhttps://example.com/b\n"
    Path("urls.txt").write_bytes(urls)
    with contextlib.closing(open_db("cache.db")) as conn:
        waygap.write_meta(
            conn, {**waygap.expected_meta(TARGET, {}, None), "completed": "1"}
        )
        insert_urls(conn, [normalize_key("https://example.com/b")])

    with (
        patch("sys.argv", ["waygap", TARGET, "--input", "urls.txt", *options]),
        patch("waygap.ensure_archived_db", return_value="cache.db") as fetch,
    ):
        status = main()

    if Path("URLS.TXT").exists():
        assert status == 1
        fetch.assert_not_called()
        assert conflict in caplog.text
        assert Path("urls.txt").read_bytes() == urls
        assert set(tmp_path.iterdir()) == {
            tmp_path / "urls.txt",
            tmp_path / "cache.db",
        }
    else:
        assert status == 0
        fetch.assert_called_once()


def test_check_distinct_files_windows_path_equality_respects_case_sensitivity(
    monkeypatch,
):
    class CaseInsensitiveEqPath:
        """Simulates WindowsPath.__eq__ (case-insensitive) for missing files."""

        def __init__(self, raw: str) -> None:
            self._raw = raw

        def resolve(self) -> "CaseInsensitiveEqPath":
            return self

        def samefile(self, other: object) -> bool:
            raise FileNotFoundError(self._raw)

        def __eq__(self, other: object) -> bool:
            if not isinstance(other, CaseInsensitiveEqPath):
                return NotImplemented
            return self._raw.casefold() == other._raw.casefold()

        def __str__(self) -> str:
            return self._raw

    monkeypatch.setattr(waygap, "Path", CaseInsensitiveEqPath)

    with patch("waygap._is_case_insensitive_path", return_value=False) as probe:
        waygap._check_distinct_files("urls.txt", "out.txt", "OUT.TXT", None)
    probe.assert_called_once()

    with (
        patch("waygap._is_case_insensitive_path", return_value=False),
        pytest.raises(InputFileError, match="--output and --output-archived"),
    ):
        waygap._check_distinct_files("urls.txt", "out.txt", "out.txt", None)

    with (
        patch("waygap._is_case_insensitive_path", return_value=True),
        pytest.raises(InputFileError, match="--output and --output-archived"),
    ):
        waygap._check_distinct_files("urls.txt", "out.txt", "OUT.TXT", None)


class TestMainInputValidation(unittest.TestCase):
    """Invalid input must fail before any CDX fetch or temporary cache setup."""

    @unittest.skipUnless(hasattr(os, "mkfifo"), "needs os.mkfifo")
    def test_fifo_input_rejected(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(contextlib.chdir(directory))
        os.mkfifo("urls.pipe")
        os.mkfifo("urls.txt")
        Path("link").symlink_to("urls.pipe")

        for path, options in (
            ("urls.pipe", ["--input", "urls.pipe"]),
            ("urls.txt", []),
            ("link", ["--input", "link"]),
        ):
            guard = MagicMock(side_effect=AssertionError("opened FIFO"))
            with (
                self.subTest(path=path),
                patch("sys.argv", ["waygap.py", TARGET, *options]),
                patch("builtins.open", guard),
                patch("io.open", guard),
                patch("waygap.ensure_archived_db") as mock_ensure,
                self.assertLogs("waygap", level="ERROR") as logs,
            ):
                self.assertEqual(main(), 1)
                guard.assert_not_called()
                mock_ensure.assert_not_called()
                self.assertIn(
                    f"FIFO input is not supported: {path}. "
                    "Save the URL list as a UTF-8 file and try again.",
                    "\n".join(logs.output),
                )

    def test_fifo_input_stops_before_setup(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(contextlib.chdir(directory))
        Path("urls.pipe").write_bytes(b"https://example.com/\n")
        output = Path(waygap.OUTPUT_FILE)
        cache = Path(waygap.CACHE_FILE)
        output.write_bytes(b"previous output")
        cache.write_bytes(b"previous cache")

        for options in ([], ["--refresh"], ["--no-cache"]):
            with (
                self.subTest(options=options),
                patch(
                    "sys.argv", ["waygap.py", TARGET, "--input", "urls.pipe", *options]
                ),
                patch.object(Path, "is_fifo", return_value=True),
                patch("waygap._check_distinct_files") as mock_distinct,
                patch("waygap.check_output_writable") as mock_writable,
                patch(
                    "waygap.tempfile.mkstemp", wraps=tempfile.mkstemp
                ) as mock_mkstemp,
                patch(
                    "waygap.ensure_archived_db", side_effect=CacheError("stop")
                ) as mock_ensure,
                patch("requests.Session.request") as mock_request,
                self.assertLogs("waygap", level="ERROR") as logs,
            ):
                self.assertEqual(main(), 1)
                mock_distinct.assert_not_called()
                mock_writable.assert_not_called()
                mock_mkstemp.assert_not_called()
                mock_ensure.assert_not_called()
                mock_request.assert_not_called()
                self.assertIn(
                    "FIFO input is not supported: urls.pipe", "\n".join(logs.output)
                )
                self.assertEqual(output.read_bytes(), b"previous output")
                self.assertEqual(cache.read_bytes(), b"previous cache")

    def test_missing_input_is_rejected_before_fetch(self):
        with tempfile.TemporaryDirectory() as directory:
            missing = os.path.join(directory, "missing.txt")
            for options in ([], ["--no-cache"]):
                with (
                    self.subTest(options=options),
                    patch(
                        "sys.argv", ["waygap.py", TARGET, "--input", missing, *options]
                    ),
                    patch(
                        "waygap.ensure_archived_db", side_effect=CacheError("stop")
                    ) as mock_ensure,
                    patch("waygap.tempfile.mkstemp") as mock_mkstemp,
                    self.assertLogs("waygap", level="ERROR") as logs,
                ):
                    self.assertEqual(main(), 1)
                mock_ensure.assert_not_called()
                mock_mkstemp.assert_not_called()
                self.assertIn(
                    f"Input file not found: {missing}", "\n".join(logs.output)
                )

    def test_non_utf8_input_is_rejected_before_fetch(self):
        with tempfile.TemporaryDirectory() as directory:
            input_file = Path(directory) / "urls.txt"
            cases = {
                "utf16": "https://example.com/\n".encode("utf-16"),
                "bom_first_byte_only": b"\xef",
                "bom_first_two_bytes_only": b"\xef\xbb",
                "invalid_after_first_chunk": (
                    b"https://example.com/\n" * 100_000 + b"https://example.com/\x82\n"
                ),
            }
            for name, data in cases.items():
                input_file.write_bytes(data)
                with (
                    self.subTest(name=name),
                    patch(
                        "sys.argv",
                        ["waygap.py", TARGET, "--input", str(input_file), "--no-cache"],
                    ),
                    patch(
                        "waygap.ensure_archived_db", side_effect=CacheError("stop")
                    ) as mock_ensure,
                    patch(
                        "waygap.tempfile.mkstemp", wraps=tempfile.mkstemp
                    ) as mock_mkstemp,
                    self.assertLogs("waygap", level="ERROR") as logs,
                ):
                    self.assertEqual(main(), 1)
                    mock_ensure.assert_not_called()
                    mock_mkstemp.assert_not_called()
                    self.assertIn(
                        f"Input file is not valid UTF-8: {input_file}",
                        "\n".join(logs.output),
                    )

    def test_valid_utf8_split_across_chunks_reaches_fetch(self):
        # "あ" starts 1 byte before 1 MiB, so every chunk size up to 1 MiB splits it.
        head = b"https://example.com/"
        boundary = 1024 * 1024
        data = head + b"a" * (boundary - 1 - len(head)) + "あ\n".encode()
        with tempfile.TemporaryDirectory() as directory:
            input_file = Path(directory) / "urls.txt"
            input_file.write_bytes(data)
            with (
                patch("sys.argv", ["waygap.py", TARGET, "--input", str(input_file)]),
                patch(
                    "waygap.ensure_archived_db", side_effect=CacheError("stop")
                ) as mock_ensure,
                self.assertLogs("waygap", level="ERROR") as logs,
            ):
                self.assertEqual(main(), 1)
            mock_ensure.assert_called_once()
            self.assertNotIn("not valid UTF-8", "\n".join(logs.output))

    def test_input_directory_is_rejected_before_fetch(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch("sys.argv", ["waygap.py", TARGET, "--input", directory]),
            patch(
                "waygap.ensure_archived_db", side_effect=CacheError("stop")
            ) as mock_ensure,
            self.assertLogs("waygap", level="ERROR") as logs,
        ):
            self.assertEqual(main(), 1)
        mock_ensure.assert_not_called()
        self.assertIn(f"Cannot read input file: {directory}", "\n".join(logs.output))

    def test_unreadable_input_is_rejected_before_fetch(self):
        with (
            patch("sys.argv", ["waygap.py", TARGET, "--input", "private.txt"]),
            patch("builtins.open", side_effect=PermissionError("Permission denied")),
            patch(
                "waygap.ensure_archived_db", side_effect=CacheError("stop")
            ) as mock_ensure,
            self.assertLogs("waygap", level="ERROR") as logs,
        ):
            self.assertEqual(main(), 1)
        mock_ensure.assert_not_called()
        self.assertIn("Cannot read input file: private.txt", "\n".join(logs.output))
        self.assertIn("Permission denied", "\n".join(logs.output))


@pytest.mark.parametrize("option", ["--output", "--output-archived"])
def test_empty_output_path_stops_before_fetch(tmp_path, monkeypatch, capsys, option):
    monkeypatch.chdir(tmp_path)
    Path("urls.txt").write_text("https://example.com/a\n", encoding="utf-8")
    with (
        patch("sys.argv", ["waygap", TARGET, "--refresh", option, ""]),
        patch(
            "waygap.ensure_archived_db", side_effect=AssertionError("fetch started")
        ) as fetch,
        pytest.raises(SystemExit) as error,
    ):
        main()
    assert error.value.code == 2
    assert f"{option}: output path cannot be empty" in capsys.readouterr().err
    fetch.assert_not_called()


class TestMainOutputFileChecks(unittest.TestCase):
    def _run(self, *extra: str) -> tuple[int, MagicMock, str]:
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        input_file = directory / "urls.txt"
        input_file.write_text("https://example.com/\n", encoding="utf-8")
        with (
            patch(
                "sys.argv",
                ["waygap.py", TARGET, "--input", str(input_file), *extra],
            ),
            patch(
                "waygap.ensure_archived_db", side_effect=CacheError("stop")
            ) as mock_ensure,
            patch("waygap.tempfile.mkstemp", wraps=tempfile.mkstemp) as mock_mkstemp,
            self.assertLogs("waygap", level="ERROR") as logs,
        ):
            code = main()
        self.mock_mkstemp = mock_mkstemp
        return code, mock_ensure, "\n".join(logs.output)

    def test_output_directory_is_rejected_before_fetch(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        code, mock_ensure, logs = self._run("--output", directory, "--no-cache")
        self.assertEqual(code, 1)
        mock_ensure.assert_not_called()
        self.mock_mkstemp.assert_not_called()
        self.assertIn(f"Cannot write output file: {directory}", logs)

    def test_output_archived_directory_is_rejected_before_fetch(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        output = directory / "missing.txt"
        code, mock_ensure, logs = self._run(
            "--output", str(output), "--output-archived", str(directory)
        )
        self.assertEqual(code, 1)
        mock_ensure.assert_not_called()
        self.assertIn(f"Cannot write output file: {directory}", logs)
        self.assertFalse(output.exists())

    def test_output_under_a_file_is_rejected_before_fetch(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (directory / "plain").write_text("", encoding="utf-8")
        output = directory / "plain" / "sub" / "missing.txt"
        code, mock_ensure, logs = self._run("--output", str(output))
        self.assertEqual(code, 1)
        mock_ensure.assert_not_called()
        self.assertIn(f"Cannot write output file: {output}", logs)

    def test_unwritable_output_is_rejected_before_fetch(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        output = directory / "locked.txt"
        output.write_text("keep\n", encoding="utf-8")
        real_open = open

        def fake_open(file, mode="r", *args, **kwargs):
            if isinstance(file, (str, os.PathLike)) and Path(file) == output:
                raise PermissionError(13, "Permission denied", str(output))
            return real_open(file, mode, *args, **kwargs)

        with patch("builtins.open", side_effect=fake_open):
            code, mock_ensure, logs = self._run("--output", str(output))
        self.assertEqual(code, 1)
        mock_ensure.assert_not_called()
        self.assertIn(f"Cannot write output file: {output}", logs)
        self.assertIn("Permission denied", logs)

    def test_writable_outputs_reach_fetch_unchanged(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        existing = directory / "existing.txt"
        existing.write_text("previous run\n", encoding="utf-8")
        new = directory / "new" / "nested" / "archived.txt"
        code, mock_ensure, _ = self._run(
            "--output", str(existing), "--output-archived", str(new)
        )
        self.assertEqual(code, 1)
        mock_ensure.assert_called_once()
        self.assertEqual(existing.read_text(encoding="utf-8"), "previous run\n")
        self.assertFalse((directory / "new").exists())
        self.assertEqual(sorted(p.name for p in directory.iterdir()), ["existing.txt"])

    def test_new_output_in_existing_directory_is_probed_and_removed(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        output = directory / "missing.txt"
        archived = directory / "archived.txt"
        code, mock_ensure, _ = self._run(
            "--output", str(output), "--output-archived", str(archived)
        )
        self.assertEqual(code, 1)
        mock_ensure.assert_called_once()
        self.assertFalse(output.exists())
        self.assertFalse(archived.exists())

    def test_too_long_output_name_is_rejected_before_fetch(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        output = directory / ("a" * 300)
        code, mock_ensure, logs = self._run("--output", str(output), "--no-cache")
        self.assertEqual(code, 1)
        mock_ensure.assert_not_called()
        self.mock_mkstemp.assert_not_called()
        self.assertIn(f"Cannot write output file: {output}", logs)
        # The OS error text differs: "File name too long" on Linux,
        # "[Errno 22] Invalid argument" on Windows.
        with self.assertRaises(OSError) as ctx:
            open(output, "x", encoding="utf-8").close()
        self.assertIn(str(ctx.exception), logs)
        self.assertEqual(list(directory.iterdir()), [])

    def test_too_long_output_archived_name_is_rejected_before_fetch(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        output = directory / "missing.txt"
        archived = directory / ("b" * 300)
        code, mock_ensure, logs = self._run(
            "--output", str(output), "--output-archived", str(archived)
        )
        self.assertEqual(code, 1)
        mock_ensure.assert_not_called()
        self.assertIn(f"Cannot write output file: {archived}", logs)
        self.assertEqual(list(directory.iterdir()), [])

    @unittest.skipIf(os.name == "nt", "POSIX permissions")
    @unittest.skipIf(hasattr(os, "geteuid") and os.geteuid() == 0, "root ignores modes")
    def test_output_in_read_only_directory_is_rejected_before_fetch(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        locked = directory / "locked"
        locked.mkdir()
        locked.chmod(0o555)
        self.addCleanup(locked.chmod, 0o755)
        output = locked / "missing.txt"
        code, mock_ensure, logs = self._run("--output", str(output))
        self.assertEqual(code, 1)
        mock_ensure.assert_not_called()
        self.assertIn(f"Cannot write output file: {output}", logs)
        self.assertIn("Permission denied", logs)
        self.assertEqual(list(locked.iterdir()), [])

    def test_output_created_during_check_is_kept(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        output = directory / "raced.txt"
        real_open = open

        def fake_open(file, mode="r", *args, **kwargs):
            if mode == "x" and Path(file) == output:
                output.write_text("other process\n", encoding="utf-8")
            return real_open(file, mode, *args, **kwargs)

        with patch("builtins.open", side_effect=fake_open):
            code, mock_ensure, _ = self._run("--output", str(output))
        self.assertEqual(code, 1)
        mock_ensure.assert_called_once()
        self.assertEqual(output.read_text(encoding="utf-8"), "other process\n")

    def test_output_with_trailing_separator_is_rejected_before_fetch(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        for output in (
            str(directory / "results") + os.sep,
            str(directory / "new" / "results") + os.sep,
        ):
            with self.subTest(output=output):
                code, mock_ensure, logs = self._run("--output", output, "--no-cache")
                self.assertEqual(code, 1)
                mock_ensure.assert_not_called()
                self.assertIn(f"Cannot write output file: {output}", logs)
                self.assertEqual(list(directory.iterdir()), [])

    def test_dangling_symlink_output_target_is_not_left_behind(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        target = directory / "target.txt"
        link = directory / "link.txt"
        try:
            link.symlink_to(target)
        except OSError as e:
            self.skipTest(f"cannot create symlinks: {e}")
        code, mock_ensure, _ = self._run("--output", str(link))
        self.assertEqual(code, 1)
        mock_ensure.assert_called_once()
        self.assertFalse(target.exists())
        self.assertTrue(link.is_symlink())

    @unittest.skipUnless(hasattr(os, "mkfifo"), "needs os.mkfifo")
    def test_fifo_output_is_not_opened_before_fetch(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        fifo = directory / "out.fifo"
        os.mkfifo(fifo)
        received: list[str] = []

        def read_fifo() -> None:
            with open(fifo, encoding="utf-8") as f:
                received.append(f.read())

        reader = threading.Thread(target=read_fifo, daemon=True)
        reader.start()
        code, mock_ensure, _ = self._run("--output", str(fifo))
        self.assertEqual(code, 1)
        mock_ensure.assert_called_once()
        # Opening the FIFO before the fetch would have ended the reader's stream.
        reader.join(timeout=0.5)
        still_waiting = reader.is_alive()
        if still_waiting:
            with open(fifo, "w", encoding="utf-8") as f:
                f.write("scan output\n")
            reader.join(timeout=5)
        self.assertTrue(still_waiting)
        self.assertEqual(received, ["scan output\n"])


class TestMainResumeKeyOptions(unittest.TestCase):
    @patch("waygap.ensure_archived_db")
    def test_failed_fetch_hint_matches_retained_progress(self, mock_ensure):
        from waygap import ResumeKeyRequestError

        input_file = Path(self.enterContext(tempfile.TemporaryDirectory())) / "urls.txt"
        input_file.touch()

        no_cache_hint = (
            "Re-run the same command to start from the beginning. "
            "Omit --no-cache on future runs to retain progress."
        )
        cases = [
            (None, [], "Re-run the same command to start from the beginning."),
            (
                "KEY1",
                [],
                "Failed at resumeKey=KEY1. Re-run the same command to resume.",
            ),
            (
                "KEY1",
                ["--refresh"],
                "Failed at resumeKey=KEY1. "
                "Remove --refresh and re-run the command to resume.",
            ),
            (None, ["--no-cache"], no_cache_hint),
            ("KEY1", ["--no-cache"], no_cache_hint),
        ]
        for key, args, hint in cases:
            with self.subTest(key=key, args=args):
                mock_ensure.side_effect = ResumeKeyRequestError("request failed", key)
                with (
                    patch(
                        "sys.argv",
                        ["waygap.py", TARGET, "--input", str(input_file), *args],
                    ),
                    self.assertLogs("waygap", level="INFO") as logs,
                ):
                    self.assertEqual(main(), 1)
                self.assertEqual(
                    _error_messages(logs.records), ["request failed", hint]
                )

    def test_resume_key_option_is_removed(self):
        stderr = io.StringIO()
        with (
            patch("sys.argv", ["waygap.py", TARGET, "--resume-key", "KEY1"]),
            patch("waygap.ensure_archived_db") as mock_ensure,
            contextlib.redirect_stderr(stderr),
            self.assertRaises(SystemExit) as cm,
        ):
            main()
        self.assertEqual(cm.exception.code, 2)
        self.assertIn(
            "waygap: error: unrecognized arguments: --resume-key KEY1",
            stderr.getvalue(),
        )
        mock_ensure.assert_not_called()

        stdout = io.StringIO()
        with (
            patch("sys.argv", ["waygap.py", "--help"]),
            contextlib.redirect_stdout(stdout),
            self.assertRaises(SystemExit) as cm,
        ):
            main()
        self.assertEqual(cm.exception.code, 0)
        self.assertIn("--refresh", stdout.getvalue())
        self.assertNotIn("--resume-key", stdout.getvalue())


class TestMainWorkersDefault(unittest.TestCase):
    """Tests for the default --workers value passed to ensure_archived_db."""

    def test_default_workers_is_two(self):
        input_file = Path(self.enterContext(tempfile.TemporaryDirectory())) / "urls.txt"
        input_file.touch()
        with (
            patch("sys.argv", ["waygap.py", TARGET, "--input", str(input_file)]),
            patch(
                "waygap.ensure_archived_db", side_effect=CacheError("stop")
            ) as mock_ensure,
            contextlib.redirect_stderr(io.StringIO()),
        ):
            main()

        self.assertEqual(DEFAULT_WORKERS, 2)
        self.assertEqual(mock_ensure.call_args.kwargs["workers"], 2)


class TestMainInterrupt(unittest.TestCase):
    @patch("waygap.ensure_archived_db", side_effect=KeyboardInterrupt)
    def test_ctrl_c_exits_with_130_and_rerun_hint(self, _ensure):
        input_file = Path(self.enterContext(tempfile.TemporaryDirectory())) / "urls.txt"
        input_file.touch()
        cases = [
            ([], "Interrupted. Re-run the same command to resume."),
            (
                ["--no-cache"],
                "Interrupted. Re-run the same command to start from the beginning. "
                "Omit --no-cache on future runs to retain progress.",
            ),
            (
                ["--refresh"],
                "Interrupted. Remove --refresh and re-run the command to resume.",
            ),
            (
                ["--refresh", "--no-cache"],
                "Interrupted. Re-run the same command to start from the beginning. "
                "Omit --no-cache on future runs to retain progress.",
            ),
        ]
        for args, message in cases:
            with self.subTest(args=args):
                with (
                    patch(
                        "sys.argv",
                        ["waygap.py", TARGET, "--input", str(input_file), *args],
                    ),
                    self.assertLogs("waygap", level="ERROR") as logs,
                ):
                    try:
                        code = main()
                    except KeyboardInterrupt:
                        self.fail("KeyboardInterrupt escaped main()")
                self.assertEqual(code, 130)
                self.assertEqual([r.getMessage() for r in logs.records], [message])


@pytest.mark.parametrize("key_opts", [{}, {"host_massage": False}])
def test_forced_sequential_bypasses_pagination(
    tmp_path: Path, key_opts: dict[str, bool]
):
    cache = str(tmp_path / "cache.db")
    with (
        patch("requests.Session") as session_cls,
        patch("waygap._CDX_LIMITER"),
        patch("waygap.get_num_pages", return_value=3) as page_probe,
        patch("waygap._fetch_pages_parallel") as pages,
    ):
        session_cls.return_value.get.return_value = _json_response(
            [["original", "statuscode"], ["https://example.com/a", "200"]]
        )
        ensure_archived_db(
            TARGET,
            cache,
            key_opts=key_opts,
            limit=10,
            page_size=7,
            workers=4,
            fetch_mode="sequential",
        )
        page_probe.assert_not_called()
        pages.assert_not_called()
        params = session_cls.return_value.get.call_args.kwargs["params"]
        assert params["limit"] == 10
        assert "page" not in params
        assert "pageSize" not in params
    with contextlib.closing(sqlite3.connect(cache)) as conn:
        assert count_archived(conn) == 1
        assert read_meta(conn)["mode"] == "resumekey"
        assert read_meta(conn)["completed"] == "1"


@pytest.mark.parametrize("mode", ["pagination", "resumekey"])
def test_forced_sequential_reuses_completed_cache(tmp_path: Path, mode: str):
    cache = str(tmp_path / "cache.db")
    conn = open_db(cache)
    try:
        write_meta(
            conn,
            {
                **expected_meta(TARGET, {}, None),
                "mode": mode,
                "resumekey_v": RESUMEKEY_FETCH_VERSION,
            },
        )
        insert_urls(conn, [normalize_key("https://example.com/a")])
        waygap.set_completed(conn, True)
    finally:
        conn.close()
    with patch("requests.Session") as session:
        assert ensure_archived_db(TARGET, cache, fetch_mode="sequential") == cache
        session.assert_not_called()
    with contextlib.closing(sqlite3.connect(cache)) as conn:
        assert count_archived(conn) == 1
        assert read_meta(conn)["mode"] == mode


def test_forced_sequential_preserves_rows_and_page_checkpoints(tmp_path: Path):
    cache = str(tmp_path / "cache.db")
    conn = open_db(cache)
    try:
        write_meta(
            conn,
            {**expected_meta(TARGET, {}, None), "mode": "pagination", "completed": "0"},
        )
        insert_urls(conn, [normalize_key("https://example.com/old")])
        waygap.mark_page_done(conn, 0)
    finally:
        conn.close()
    with patch("requests.Session") as session_cls, patch("waygap._CDX_LIMITER"):
        session_cls.return_value.get.return_value = _json_response(
            [["original", "statuscode"], ["https://example.com/new", "200"]]
        )
        ensure_archived_db(TARGET, cache, fetch_mode="sequential")
    with contextlib.closing(sqlite3.connect(cache)) as conn:
        assert count_archived(conn) == 2
        assert waygap.get_done_pages(conn) == {0}
        assert read_meta(conn)["mode"] == "resumekey"
        assert read_meta(conn)["completed"] == "1"


def test_fetch_mode_cli_passes_selection_to_cache_builder(tmp_path: Path):
    input_file = tmp_path / "urls.txt"
    input_file.write_text("https://example.com/a\n", encoding="utf-8")
    with (
        patch(
            "sys.argv",
            [
                "waygap",
                TARGET,
                "--input",
                str(input_file),
                "--fetch-mode",
                "sequential",
            ],
        ),
        patch(
            "waygap.ensure_archived_db", side_effect=CacheError("offline stop")
        ) as fetch,
    ):
        assert main() == 1
    assert fetch.call_args.kwargs["fetch_mode"] == "sequential"


@pytest.mark.parametrize("mode", ["auto", "pagination", "resume-key", "unknown"])
def test_invalid_fetch_mode_does_not_remove_cache(tmp_path: Path, mode: str):
    cache = tmp_path / "cache.db"
    cache.write_bytes(b"existing cache")
    with pytest.raises(ValueError, match="fetch_mode"):
        ensure_archived_db(TARGET, str(cache), refresh=True, fetch_mode=mode)
    assert cache.read_bytes() == b"existing cache"


@pytest.mark.parametrize("mode", [None, "sequential"])
def test_fetch_mode_continues_verified_sequential_checkpoint(
    tmp_path: Path, mode: str | None
):
    cache = str(tmp_path / "cache.db")
    conn = open_db(cache)
    try:
        write_meta(
            conn,
            {
                **expected_meta(TARGET, {}, None),
                "mode": "resumekey",
                "resumekey_v": RESUMEKEY_FETCH_VERSION,
                "resume_key": "saved-key",
            },
        )
        insert_urls(conn, [normalize_key("https://example.com/old")])
        waygap.mark_page_done(conn, 0)
    finally:
        conn.close()
    with (
        patch("requests.Session") as session_cls,
        patch("waygap._CDX_LIMITER"),
        patch("waygap.get_num_pages") as probe,
    ):
        session_cls.return_value.get.return_value = _json_response(
            [["original", "statuscode"], ["https://example.com/new", "200"]]
        )
        ensure_archived_db(TARGET, cache, fetch_mode=mode)
        probe.assert_not_called()
        assert (
            session_cls.return_value.get.call_args.kwargs["params"]["resumeKey"]
            == "saved-key"
        )
    with contextlib.closing(sqlite3.connect(cache)) as conn:
        assert count_archived(conn) == 2
        assert waygap.get_done_pages(conn) == {0}
        assert read_meta(conn)["completed"] == "1"


@pytest.mark.parametrize("mode", ["auto", "pagination", "resume-key"])
def test_fetch_mode_cli_rejects_unsupported_choices(mode: str):
    with patch("sys.argv", ["waygap", TARGET, "--fetch-mode", mode]):
        with pytest.raises(SystemExit) as error:
            main()
        assert error.value.code == 2


class TestCDXPaginationDB(unittest.TestCase):
    @patch("requests.Session")
    def test_pagination_build_and_reuse(self, mock_session_cls):
        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                self.assertEqual(params.get("collapse"), "urlkey")
                return _json_response(2)
            self.assertEqual(params.get("collapse"), "urlkey")
            self.assertNotIn("limit", params)
            if params.get("page") == 0:
                return _json_response(
                    [["original"], ["http://a.example/"], ["https://b.example/"]]
                )
            if params.get("page") == 1:
                return _json_response([["original"], ["http://c.example/"]])
            raise AssertionError(f"unexpected params: {params}")

        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = _route

        with tempfile.NamedTemporaryFile(delete=False, suffix=".db") as f:
            cache_path = f.name
        try:
            os.unlink(cache_path)
            db_path = ensure_archived_db("http://example.com/*", cache_path, workers=1)
            conn = sqlite3.connect(db_path)
            try:
                self.assertEqual(count_archived(conn), 3)
                meta = read_meta(conn)
                self.assertEqual(meta.get("completed"), "1")
                self.assertEqual(meta.get("mode"), "pagination")
                self.assertEqual(meta.get("key_profile"), "surt-default")
                self.assertEqual(meta.get("schema_v"), DB_SCHEMA_VERSION)
                done = {r[0] for r in conn.execute("SELECT page FROM pages_done;")}
                self.assertEqual(done, {0, 1})
            finally:
                conn.close()

            # Second run with identical params must not touch the network.
            with patch("requests.Session") as mock_session_cls2:
                ensure_archived_db("http://example.com/*", cache_path, workers=1)
                mock_session_cls2.assert_not_called()
        finally:
            if os.path.exists(cache_path):
                os.unlink(cache_path)

    @patch("requests.Session")
    def test_pagination_progress_counts_unique_rows_without_per_page_counts(
        self, mock_session_cls
    ):
        pages = [
            [["original"], ["http://a.example/"], ["http://a.example/"]],
            [["original"], ["http://a.example/"], ["http://b.example/"]],
            [["original"]],
        ]

        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _json_response(len(pages))
            return _json_response(pages[params["page"]])

        mock_session_cls.return_value.get.side_effect = _route
        for existing in (False, True):
            with self.subTest(existing=existing), tempfile.TemporaryDirectory() as tmp:
                cache_path = os.path.join(tmp, "cache.db")
                if existing:
                    conn = open_db(cache_path)
                    try:
                        write_meta(
                            conn,
                            {
                                **expected_meta(TARGET, {}, None),
                                "completed": "0",
                                "mode": "pagination",
                            },
                        )
                        insert_urls(conn, [normalize_key("http://a.example/")])
                    finally:
                        conn.close()

                with (
                    patch("waygap.count_archived", wraps=count_archived) as count,
                    patch("waygap.tqdm") as progress,
                    self.assertLogs("waygap", level="INFO") as logs,
                ):
                    ensure_archived_db(TARGET, cache_path, workers=1)

                bar = progress.return_value.__enter__.return_value
                self.assertEqual(
                    [call.kwargs["records"] for call in bar.set_postfix.call_args_list],
                    [1, 2, 2],
                )
                self.assertEqual(count.call_count, 2)
                self.assertIn(
                    "All pages fetched successfully (2 unique URLs)",
                    [record.getMessage() for record in logs.records],
                )

    @patch("waygap._pause")
    @patch("requests.Session")
    def test_pagination_progress_resumes_after_failed_page(
        self, mock_session_cls, _pause
    ):
        # With one worker, page 0 completes first, and _fetch_pages_parallel
        # yields completed pages before raising a failed page, so page 0 is
        # stored before the failure.
        fail = True
        requested_pages = []

        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _json_response(2)
            page = params["page"]
            requested_pages.append(page)
            if page == 0:
                return _json_response([["original"], ["http://a.example/"]])
            if fail:
                raise requests.exceptions.ConnectionError("down")
            return _json_response(
                [["original"], ["http://a.example/"], ["http://b.example/"]]
            )

        mock_session_cls.return_value.get.side_effect = _route
        with tempfile.TemporaryDirectory() as tmp:
            cache_path = os.path.join(tmp, "cache.db")
            with self.assertRaises(CDXAPIError):
                ensure_archived_db(TARGET, cache_path, workers=1)
            fail = False
            requested_pages.clear()
            with (
                patch("waygap.count_archived", wraps=count_archived) as count,
                patch("waygap.tqdm") as progress,
            ):
                ensure_archived_db(TARGET, cache_path, workers=1)
            self.assertEqual(requested_pages, [0, 1])
            bar = progress.return_value.__enter__.return_value
            self.assertEqual(
                [call.kwargs["records"] for call in bar.set_postfix.call_args_list],
                [1, 2],
            )
            self.assertEqual(count.call_count, 2)

    @patch("requests.Session")
    def test_pagination_interrupt_keeps_stored_pages(self, mock_session_cls):
        requested_pages = []

        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _json_response(3)
            page = params["page"]
            requested_pages.append(page)
            return _json_response([["original"], [f"http://p{page}.example/"]])

        mock_session_cls.return_value.get.side_effect = _route
        inserts = 0

        def _insert_then_interrupt(conn, keys):
            nonlocal inserts
            inserts += 1
            if inserts == 2:
                raise KeyboardInterrupt
            return insert_urls(conn, keys)

        with tempfile.TemporaryDirectory() as tmp:
            cache_path = os.path.join(tmp, "cache.db")
            with (
                _join_new_threads(),
                patch("waygap.insert_urls", side_effect=_insert_then_interrupt),
                self.assertRaises(KeyboardInterrupt),
            ):
                ensure_archived_db(TARGET, cache_path, workers=1)

            conn = sqlite3.connect(cache_path)
            try:
                done = {r[0] for r in conn.execute("SELECT page FROM pages_done;")}
                keys = {r[0] for r in conn.execute("SELECT key FROM archived;")}
                completed = read_meta(conn).get("completed")
            finally:
                conn.close()
            self.assertEqual(done, {0})
            self.assertEqual(keys, {normalize_key("http://p0.example/")})
            self.assertEqual(completed, "0")

            requested_pages.clear()
            with _join_new_threads():
                ensure_archived_db(TARGET, cache_path, workers=1)
            self.assertEqual(requested_pages, [0, 1, 2])

    @patch("requests.Session")
    def test_pagination_strict_uses_original_collapse(self, mock_session_cls):
        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            self.assertEqual(params.get("collapse"), "original")
            if "showNumPages" in params:
                self.assertEqual(params.get("pageSize"), 2)
                return _json_response(1)
            self.assertEqual(params.get("pageSize"), 2)
            self.assertNotIn("limit", params)
            return _json_response(
                [["original"], ["http://www.a.example/p"], ["https://a.example/p"]]
            )

        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = _route

        with tempfile.NamedTemporaryFile(delete=False, suffix=".db") as f:
            cache_path = f.name
        try:
            os.unlink(cache_path)
            db_path = ensure_archived_db(
                "http://example.com/*",
                cache_path,
                key_opts=build_key_opts(False, False),
                page_size=2,
                workers=1,
            )
            conn = sqlite3.connect(db_path)
            try:
                meta = read_meta(conn)
                self.assertEqual(meta.get("completed"), "1")
                self.assertEqual(
                    meta.get("key_profile"), "surt:host_massage=False,with_scheme=True"
                )
                # strict keys keep both scheme and www
                self.assertEqual(count_archived(conn), 2)
            finally:
                conn.close()
        finally:
            if os.path.exists(cache_path):
                os.unlink(cache_path)

    @patch("requests.Session")
    def test_resumekey_fallback_when_no_pagination(self, mock_session_cls):
        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                r = MagicMock()
                r.raise_for_status.side_effect = requests.exceptions.HTTPError("400")
                r.status_code = 400
                return r
            if params.get("resumeKey") is None:
                return _resumekey_json_response(
                    [["original"], ["http://x.example/"], [], ["KEY1"]]
                )
            if params.get("resumeKey") == "KEY1":
                return _resumekey_json_response([["original"], ["http://y.example/"]])
            raise AssertionError(f"unexpected params: {params}")

        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = _route

        with tempfile.NamedTemporaryFile(delete=False, suffix=".db") as f:
            cache_path = f.name
        try:
            os.unlink(cache_path)
            db_path = ensure_archived_db("http://example.com/*", cache_path, workers=1)
            conn = sqlite3.connect(db_path)
            try:
                self.assertEqual(count_archived(conn), 2)
                meta = read_meta(conn)
                self.assertEqual(meta.get("mode"), "resumekey")
                self.assertEqual(meta.get("completed"), "1")
            finally:
                conn.close()
        finally:
            if os.path.exists(cache_path):
                os.unlink(cache_path)

    @patch("requests.Session")
    def test_num_pages_429_keeps_pagination(self, mock_session_cls):
        num_pages_responses = [_status_response(429), _json_response(1)]

        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return num_pages_responses.pop(0)
            if params.get("page") == 0:
                return _json_response([["original"], ["http://a.example/"]])
            raise AssertionError(f"unexpected params: {params}")

        mock_session_cls.return_value.get.side_effect = _route
        with tempfile.TemporaryDirectory() as tmp:
            cache_path = os.path.join(tmp, "cache.db")
            with patch("waygap._CDX_LIMITER"):
                ensure_archived_db(TARGET, cache_path, workers=1)

            conn = sqlite3.connect(cache_path)
            try:
                meta = read_meta(conn)
                self.assertEqual(meta.get("mode"), "pagination")
                self.assertEqual(meta.get("completed"), "1")
                self.assertEqual(count_archived(conn), 1)
            finally:
                conn.close()
        self.assertEqual(num_pages_responses, [])

    @patch("requests.Session")
    def test_num_pages_persistent_429_stops_before_resumekey(self, mock_session_cls):
        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _status_response(429)
            raise AssertionError(f"unexpected params: {params}")

        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = _route
        with tempfile.TemporaryDirectory() as tmp:
            cache_path = os.path.join(tmp, "cache.db")
            with (
                patch("waygap._CDX_LIMITER"),
                self.assertRaises(CDXAPIError) as cm,
            ):
                ensure_archived_db(TARGET, cache_path, workers=1)

            conn = sqlite3.connect(cache_path)
            try:
                meta = read_meta(conn)
            finally:
                conn.close()
        self.assertIn("429", str(cm.exception))
        self.assertEqual(mock_session.get.call_count, 4)
        self.assertNotEqual(meta.get("mode"), "resumekey")
        self.assertEqual(meta.get("completed"), "0")

    @staticmethod
    def _read_cache(cache_path):
        conn = sqlite3.connect(cache_path)
        try:
            meta = read_meta(conn)
            keys = {r[0] for r in conn.execute("SELECT key FROM archived;")}
            done = {r[0] for r in conn.execute("SELECT page FROM pages_done;")}
        finally:
            conn.close()
        return meta, keys, done

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_num_pages_persistent_404_exits_1_before_resumekey(
        self, mock_session_cls, mock_sleep
    ):
        sent = []

        def _route(url, params=None, headers=None, timeout=None):
            params = dict(params or {})
            sent.append(params)
            if "showNumPages" in params:
                return _status_response(404)
            # Recorded and checked below: an AssertionError raised here
            # would make main() return 1 for the wrong reason.
            return _resumekey_json_response([["original"]])

        mock_session_cls.return_value.get.side_effect = _route
        with tempfile.TemporaryDirectory() as tmp:
            input_file = Path(tmp) / "urls.txt"
            input_file.write_text("https://example.com/\n", encoding="utf-8")
            cache_path = os.path.join(tmp, "cache.db")
            argv = ["waygap.py", TARGET, "--input", str(input_file)]
            argv += ["--cache", cache_path]
            with (
                patch("sys.argv", argv),
                self.assertLogs("waygap", level="INFO") as logs,
            ):
                self.assertEqual(main(), 1)

            meta, _, _ = self._read_cache(cache_path)

        errors = [r.getMessage() for r in logs.records if r.levelname == "ERROR"]
        self.assertEqual(len(errors), 1)
        self.assertTrue(
            any(
                "showNumPages request failed (max retries reached)" in e for e in errors
            )
        )
        self.assertFalse(any("Unexpected error" in e for e in errors))
        self.assertEqual(len(sent), 3)
        self.assertTrue(all("showNumPages" in p for p in sent))
        self.assertEqual([c.args[0] for c in mock_sleep.call_args_list], [1, 2])
        self.assertNotIn("mode", meta)
        self.assertEqual(meta.get("completed"), "0")

    @patch("requests.Session")
    def test_num_pages_zero_falls_back_to_resumekey(self, mock_session_cls):
        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _resumekey_json_response(0)
            if "page" not in params and params.get("resumeKey") is None:
                return _resumekey_json_response([["original"], ["http://a.example/"]])
            raise AssertionError(f"unexpected params: {params}")

        mock_session_cls.return_value.get.side_effect = _route
        with tempfile.TemporaryDirectory() as tmp:
            cache_path = os.path.join(tmp, "cache.db")
            ensure_archived_db(TARGET, cache_path, workers=1)
            meta, keys, _ = self._read_cache(cache_path)

        self.assertEqual(meta.get("mode"), "resumekey")
        self.assertEqual(meta.get("completed"), "1")
        self.assertEqual(keys, {normalize_key("http://a.example/")})

    def _assert_page_400_stops(self, num_pages, mock_session_cls, mock_pause):
        """Page `num_pages - 1` keeps returning 400; earlier pages succeed."""
        failing = num_pages - 1
        requested_pages = []
        resumekey_requests = []

        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _json_response(num_pages)
            if "page" not in params:
                resumekey_requests.append(dict(params))
                return _json_response([["original"]])
            page = params["page"]
            requested_pages.append(page)
            if page == failing:
                return _status_response(400)
            return _json_response([["original"], [f"http://p{page}.example/"]])

        mock_session_cls.return_value.get.side_effect = _route
        with tempfile.TemporaryDirectory() as tmp:
            cache_path = os.path.join(tmp, "cache.db")
            with _join_new_threads(), self.assertRaises(CDXAPIError):
                ensure_archived_db(TARGET, cache_path, workers=1)
            meta, keys, done = self._read_cache(cache_path)

        self.assertEqual(requested_pages.count(failing), 3)
        self.assertEqual([c.args[0] for c in mock_pause.call_args_list], [1, 2])
        self.assertEqual(resumekey_requests, [])
        self.assertEqual(meta.get("mode"), "pagination")
        self.assertEqual(meta.get("completed"), "0")
        return keys, done

    @patch("waygap._pause")
    @patch("requests.Session")
    def test_page_400_on_only_page_stops_with_error(self, mock_session_cls, mock_pause):
        keys, done = self._assert_page_400_stops(1, mock_session_cls, mock_pause)

        self.assertEqual(keys, set())
        self.assertEqual(done, set())

    @patch("waygap._pause")
    @patch("requests.Session")
    def test_page_400_after_stored_page_stops_with_error(
        self, mock_session_cls, mock_pause
    ):
        keys, done = self._assert_page_400_stops(2, mock_session_cls, mock_pause)

        self.assertEqual(keys, {normalize_key("http://p0.example/")})
        self.assertEqual(done, {0})

    @patch("waygap.time.sleep")
    @patch("requests.Session")
    def test_resumekey_400_stops_with_error(self, mock_session_cls, _sleep):
        resumekey_requests = []

        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _no_pagination_response()
            resumekey_requests.append(dict(params))
            return _status_response(400)

        mock_session_cls.return_value.get.side_effect = _route
        with tempfile.TemporaryDirectory() as tmp:
            cache_path = os.path.join(tmp, "cache.db")
            with self.assertRaises(CDXAPIError):
                ensure_archived_db(TARGET, cache_path, workers=1)
            meta, _, _ = self._read_cache(cache_path)

        self.assertEqual(len(resumekey_requests), 3)
        self.assertEqual(meta.get("mode"), "resumekey")
        self.assertEqual(meta.get("completed"), "0")

    @patch("requests.Session")
    def test_stale_cache_rebuilds(self, mock_session_cls):
        def _route_a(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _json_response(1)
            return _json_response([["original"], ["http://a.example/"]])

        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = _route_a

        with tempfile.NamedTemporaryFile(delete=False, suffix=".db") as f:
            cache_path = f.name
        try:
            os.unlink(cache_path)
            ensure_archived_db("http://a.example/*", cache_path, workers=1)

            def _route_b(url, params=None, headers=None, timeout=None):
                params = params or {}
                if "showNumPages" in params:
                    return _json_response(1)
                return _json_response([["original"], ["http://b.example/"]])

            mock_session.get.side_effect = _route_b
            ensure_archived_db(
                "http://b.example/*", cache_path, workers=1, refresh=True
            )

            conn = sqlite3.connect(cache_path)
            try:
                keys = {r[0] for r in conn.execute("SELECT key FROM archived;")}
            finally:
                conn.close()
            self.assertEqual(keys, {normalize_key("http://b.example/")})
        finally:
            if os.path.exists(cache_path):
                os.unlink(cache_path)

    @patch("requests.Session")
    def test_strict_profile_switch_rebuilds(self, mock_session_cls):
        """Changing the key profile must rebuild the cache, not mix keys."""

        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _json_response(1)
            return _json_response([["original"], ["http://a.example/"]])

        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = _route

        with tempfile.NamedTemporaryFile(delete=False, suffix=".db") as f:
            cache_path = f.name
        try:
            os.unlink(cache_path)
            lenient_db = ensure_archived_db(
                "http://example.com/*", cache_path, workers=1
            )
            conn = sqlite3.connect(lenient_db)
            try:
                self.assertEqual(read_meta(conn).get("key_profile"), "surt-default")
            finally:
                conn.close()

            strict_db = ensure_archived_db(
                "http://example.com/*",
                cache_path,
                workers=1,
                key_opts=build_key_opts(True, False),
                refresh=True,
            )
            conn = sqlite3.connect(strict_db)
            try:
                meta = read_meta(conn)
                self.assertEqual(meta.get("key_profile"), "surt:host_massage=False")
                keys = {r[0] for r in conn.execute("SELECT key FROM archived;")}
                self.assertEqual(
                    keys,
                    {normalize_key("http://a.example/", {"host_massage": False})},
                )
            finally:
                conn.close()
        finally:
            if os.path.exists(cache_path):
                os.unlink(cache_path)

    @patch("requests.Session")
    def test_incompatible_shape_db_rebuilds(self, mock_session_cls):
        """A cache file whose archived table has an unexpected layout is
        replaced with explicit --refresh instead of using mismatched columns."""

        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _json_response(1)
            return _json_response([["original"], ["http://a.example/"]])

        mock_session = mock_session_cls.return_value
        mock_session.get.side_effect = _route

        with tempfile.NamedTemporaryFile(delete=False, suffix=".db") as f:
            cache_path = f.name
        try:
            os.unlink(cache_path)
            # Create a cache with an incompatible archived layout manually.
            conn = sqlite3.connect(cache_path)
            conn.execute("CREATE TABLE archived(url TEXT PRIMARY KEY);")
            conn.execute("CREATE TABLE meta(k TEXT PRIMARY KEY, v TEXT);")
            conn.execute("CREATE TABLE pages_done(page INTEGER PRIMARY KEY);")
            conn.execute(
                "INSERT INTO meta VALUES ('schema_v', ?);", (DB_SCHEMA_VERSION,)
            )
            conn.execute("INSERT INTO meta VALUES ('completed', '1');")
            conn.execute("INSERT INTO archived VALUES ('http://old.example/');")
            conn.commit()
            conn.close()

            db_path = ensure_archived_db(
                "http://example.com/*", cache_path, workers=1, refresh=True
            )
            conn = sqlite3.connect(db_path)
            try:
                self.assertEqual(archived_columns(conn), {"key"})
                self.assertEqual(count_archived(conn), 1)
                keys = {r[0] for r in conn.execute("SELECT key FROM archived;")}
                self.assertEqual(keys, {normalize_key("http://a.example/")})
                self.assertEqual(read_meta(conn).get("schema_v"), DB_SCHEMA_VERSION)
            finally:
                conn.close()
        finally:
            if os.path.exists(cache_path):
                os.unlink(cache_path)


class _ZipNumCdx:
    """Fake CDX server that pages a TARGET query like a ZipNum index.

    The whole index (rows of every domain, in SURT order) is cut into blocks
    of BLOCK_ROWS rows. Page i is block first + i, where first is the block
    holding the first row of the range, so rows added before a page move its
    boundaries, even rows of another domain.
    """

    BLOCK_ROWS = 3
    PREFIX = normalize_key("http://example.com/")

    def __init__(self, urls: list[str]):
        self.requested_pages: list[int] = []
        self.set_index(urls)

    def set_index(self, urls: list[str]) -> None:
        self.index = sorted(urls, key=normalize_key)

    def pages(self) -> list[list[str]]:
        size = self.BLOCK_ROWS
        blocks = [self.index[i : i + size] for i in range(0, len(self.index), size)]
        in_range = [
            [u for u in block if normalize_key(u).startswith(self.PREFIX)]
            for block in blocks
        ]
        used = [i for i, rows in enumerate(in_range) if rows]
        return in_range[used[0] : used[-1] + 1]

    def target_keys(self) -> set[str]:
        return {normalize_key(u) for rows in self.pages() for u in rows}

    def get(self, url, params=None, headers=None, timeout=None):
        params = params or {}
        pages = self.pages()
        if "showNumPages" in params:
            return _json_response(len(pages))
        page = params["page"]
        self.requested_pages.append(page)
        rows = pages[page] if page < len(pages) else []
        return _json_response([["original"], *([u] for u in rows)])


def _example_urls(*paths: str) -> list[str]:
    return [f"http://example.com/{p}" for p in paths]


def _numbered(count: int) -> list[str]:
    return [f"p{i:02d}" for i in range(1, count + 1)]


# Rows of another domain before the range; ADDED_BEFORE sorts before both.
_OTHER_DOMAIN = ["http://aaa.com/a1", "http://aaa.com/a2"]
_ADDED_BEFORE = "http://aaa.com/a0"


class TestPagedIndexChanges(unittest.TestCase):
    """Resuming a pagination fetch after the server's index has changed."""

    def setUp(self):
        self.cache = os.path.join(
            self.enterContext(tempfile.TemporaryDirectory()), "cache.db"
        )

    def _state(self) -> tuple[dict[str, str], set[str], set[int]]:
        conn = sqlite3.connect(self.cache)
        try:
            meta = read_meta(conn)
            keys = {r[0] for r in conn.execute("SELECT key FROM archived;")}
            done = {r[0] for r in conn.execute("SELECT page FROM pages_done;")}
        finally:
            conn.close()
        return meta, keys, done

    def _make_cache(self, server: _ZipNumCdx, done: set[int]) -> None:
        """Write the cache of a pagination fetch of `server` that stored `done`."""
        pages = server.pages()
        conn = open_db(self.cache)
        try:
            write_meta(
                conn,
                {
                    **expected_meta(TARGET, {}, None),
                    "completed": "0",
                    "mode": "pagination",
                    "num_pages": str(len(pages)),
                },
            )
            for page in sorted(done):
                insert_urls(conn, [normalize_key(u) for u in pages[page]])
                mark_page_done(conn, page)
        finally:
            conn.close()

    def _interrupt_on_insert(self, number: int):
        """Patch insert_urls to raise KeyboardInterrupt on call `number`."""
        calls = 0

        def _insert(conn, keys):
            nonlocal calls
            calls += 1
            if calls == number:
                raise KeyboardInterrupt
            return insert_urls(conn, keys)

        return patch("waygap.insert_urls", side_effect=_insert)

    def _resume_after_change(
        self,
        mock_session_cls,
        before: list[str],
        after: list[str],
        stored_pages: int,
        page_counts: tuple[int, int],
    ) -> list[int]:
        """Fetch `before` until `stored_pages` pages are stored, then resume on `after`.

        Checks that every URL of `before` is cached and the cache is complete,
        and returns the pages sent by the resume.
        """
        server = _ZipNumCdx(before)
        before_keys = server.target_keys()
        num_before = len(server.pages())
        mock_session_cls.return_value.get.side_effect = server.get
        with (
            _join_new_threads(),
            self._interrupt_on_insert(stored_pages + 1),
            self.assertRaises(KeyboardInterrupt),
        ):
            ensure_archived_db(TARGET, self.cache, workers=1)
        self.assertEqual(self._state()[2], set(range(stored_pages)))

        server.set_index(after)
        self.assertEqual((num_before, len(server.pages())), page_counts)
        server.requested_pages.clear()
        with _join_new_threads():
            ensure_archived_db(TARGET, self.cache, workers=1)

        meta, keys, _ = self._state()
        self.assertEqual(before_keys - keys, set())
        self.assertEqual(meta.get("completed"), "1")
        return server.requested_pages

    @patch("requests.Session")
    def test_resume_after_page_shift_same_page_count(self, mock_session_cls):
        before = _OTHER_DOMAIN + _example_urls(*_numbered(13))
        sent = self._resume_after_change(
            mock_session_cls,
            before,
            before + [_ADDED_BEFORE],
            stored_pages=2,
            page_counts=(5, 5),
        )
        self.assertEqual(sent, [1, 2, 3, 4])

    @patch("requests.Session")
    def test_resume_after_page_shift_more_pages(self, mock_session_cls):
        before = _OTHER_DOMAIN + _example_urls(*_numbered(13))
        sent = self._resume_after_change(
            mock_session_cls,
            before,
            before + [_ADDED_BEFORE] + _example_urls("p14", "p15", "p16"),
            stored_pages=2,
            page_counts=(5, 6),
        )
        self.assertEqual(sent, [1, 2, 3, 4, 5])

    @patch("requests.Session")
    def test_resume_after_page_shift_fewer_pages(self, mock_session_cls):
        before = _OTHER_DOMAIN + _example_urls(*_numbered(12))
        sent = self._resume_after_change(
            mock_session_cls,
            before,
            before + [_ADDED_BEFORE],
            stored_pages=4,
            page_counts=(5, 4),
        )
        self.assertEqual(sent, [3])

    @patch("requests.Session")
    def test_resume_after_page_shift_many_rows_before_resume_point(
        self, mock_session_cls
    ):
        before = _OTHER_DOMAIN + _example_urls(*_numbered(13))
        # Added inside page 1 (p02 to p04), before the resume point.
        added = _example_urls(*(f"p02{c}" for c in "abcdefg"))
        sent = self._resume_after_change(
            mock_session_cls,
            before,
            before + added,
            stored_pages=3,
            page_counts=(5, 8),
        )
        self.assertEqual(sent, [2, 3, 4, 5, 6, 7])

    @patch("requests.Session")
    def test_resume_after_out_of_order_pages(self, mock_session_cls):
        # Parallel workers can store page 3 before page 2 is done.
        server = _ZipNumCdx(_OTHER_DOMAIN + _example_urls(*_numbered(12)))
        before_keys = server.target_keys()
        self._make_cache(server, {0, 1, 3})
        # Added inside page 1 (p02 to p04).
        server.set_index(server.index + _example_urls("p02a"))
        self.assertEqual(len(server.pages()), 5)
        mock_session_cls.return_value.get.side_effect = server.get

        with _join_new_threads(), self.assertLogs("waygap", level="INFO") as logs:
            ensure_archived_db(TARGET, self.cache, workers=1)

        meta, keys, _ = self._state()
        self.assertEqual(before_keys - keys, set())
        self.assertEqual(meta.get("completed"), "1")
        self.assertEqual(server.requested_pages, [1, 2, 3, 4])
        self.assertIn(
            "Fetching data from CDX API: http://example.com/* (5 pages, 4 pending)",
            [r.getMessage() for r in logs.records],
        )

    @patch("requests.Session")
    def test_resume_forgets_pages_after_first_missing(self, mock_session_cls):
        server = _ZipNumCdx(_OTHER_DOMAIN + _example_urls(*_numbered(13)))
        page_4_keys = {normalize_key(u) for u in server.pages()[4]}
        self._make_cache(server, {0, 1, 2, 4})
        mock_session_cls.return_value.get.side_effect = server.get

        # Interrupted before the first fetched page is stored.
        with (
            _join_new_threads(),
            self._interrupt_on_insert(1),
            self.assertRaises(KeyboardInterrupt),
        ):
            ensure_archived_db(TARGET, self.cache, workers=1)

        _, keys, done = self._state()
        self.assertEqual(done, {0, 1, 2})
        self.assertEqual(page_4_keys - keys, set())

        server.requested_pages.clear()
        with _join_new_threads():
            ensure_archived_db(TARGET, self.cache, workers=1)
        meta, keys, _ = self._state()
        self.assertEqual(server.requested_pages, [2, 3, 4])
        self.assertEqual(server.target_keys() - keys, set())
        self.assertEqual(meta.get("completed"), "1")

    @patch("requests.Session")
    def test_resume_refetches_restart_page_after_later_page_stored(
        self, mock_session_cls
    ):
        server = _ZipNumCdx(_OTHER_DOMAIN + _example_urls(*_numbered(13)))
        before_keys = server.target_keys()
        self._make_cache(server, {0, 1})
        # Moves the range start into the next block, and rows of the unstored
        # page 2 into page 1.
        server.set_index(server.index + [_ADDED_BEFORE])
        mock_session_cls.return_value.get.side_effect = server.get

        def _later_page_first(target_url, pages, *args):
            # Workers can finish page 2 before the restart page (page 1).
            yield pages[1], [normalize_key(u) for u in server.pages()[pages[1]]]
            raise KeyboardInterrupt

        with (
            patch("waygap._fetch_pages_parallel", _later_page_first),
            self.assertRaises(KeyboardInterrupt),
        ):
            ensure_archived_db(TARGET, self.cache, workers=1)
        done_after_interrupt = self._state()[2]

        with _join_new_threads():
            ensure_archived_db(TARGET, self.cache, workers=1)
        meta, keys, _ = self._state()
        self.assertEqual(before_keys - keys, set())
        self.assertEqual(meta.get("completed"), "1")
        self.assertEqual(server.requested_pages, [1, 2, 3, 4])
        self.assertEqual(done_after_interrupt, {0, 1})


class TestParallelFetchMemory(unittest.TestCase):
    """Slow consumers must not retain every fetched page in memory."""

    def test_slow_consumer_bounds_submitted_pages(self):
        submitted: list[int] = []

        class TrackingExecutor(concurrent.futures.ThreadPoolExecutor):
            def submit(self, fn, /, *args, **kwargs):
                submitted.append(args[0])
                return super().submit(fn, *args, **kwargs)

        with (
            patch("waygap.concurrent.futures.ThreadPoolExecutor", TrackingExecutor),
            patch("waygap.fetch_page_rows", return_value=[]),
            _join_new_threads(),
        ):
            gen = TestParallelFetchStops._pages(100, 2)
            try:
                next(gen)
                # The caller is paused here, as during a slow SQLite insert.
                self.assertLessEqual(len(submitted), 4)
            finally:
                gen.close()

    def test_consumed_page_results_are_released(self):
        class Keys(list):
            pass

        def keys(rows, key_opts):
            return Keys(["a.example)/"])

        with (
            patch("waygap.fetch_page_rows", return_value=[]),
            patch("waygap._rows_to_keys", side_effect=keys),
            _join_new_threads(),
        ):
            gen = TestParallelFetchStops._pages(100, 2)
            try:
                consumed = []
                for _ in range(99):
                    _, result = next(gen)
                    consumed.append(weakref.ref(result))
                    del result
                next(gen)
                gc.collect()
                self.assertTrue(all(ref() is None for ref in consumed))
            finally:
                gen.close()

    def test_yields_completed_page_without_waiting_for_earlier_page(self):
        release = threading.Event()

        def fetch(target_url, page, *args, **kwargs):
            if page == 0:
                self.assertTrue(release.wait(3))
            return [[f"https://example.com/{page}"]]

        with patch("waygap.fetch_page_rows", fetch), _join_new_threads():
            gen = TestParallelFetchStops._pages(2, 2)
            try:
                self.assertEqual(
                    next(gen), (1, [normalize_key("https://example.com/1")])
                )
                release.set()
                self.assertEqual(
                    list(gen), [(0, [normalize_key("https://example.com/0")])]
                )
            finally:
                release.set()
                gen.close()

    def test_failed_batch_preserves_successes_without_submitting_more(self):
        wait = concurrent.futures.wait
        stops = []
        fetched = []

        def fetch(target_url, page, *args, **kwargs):
            fetched.append(page)
            stops.append(kwargs["stop"])
            if page in (1, 2):
                raise CDXAPIError(f"page {page} failed")
            return []

        def whole_batch(fs, **kwargs):
            return wait(fs, timeout=3)

        with (
            patch("waygap.fetch_page_rows", fetch),
            patch("waygap.concurrent.futures.wait", whole_batch),
            _join_new_threads(),
        ):
            gen = TestParallelFetchStops._pages(100, 2)
            try:
                self.assertEqual(next(gen), (0, []))
                self.assertTrue(all(stop.is_set() for stop in stops))
                self.assertEqual(next(gen), (3, []))
                with self.assertRaisesRegex(CDXAPIError, "page 1 failed"):
                    next(gen)
                self.assertEqual(sorted(fetched), [0, 1, 2, 3])
            finally:
                gen.close()

    def test_empty_and_small_inputs(self):
        with patch("waygap.fetch_page_rows", return_value=[]) as fetch:
            for workers in (-1, 0, 1, 3):
                for pages in ([], [8], [8, 3, 11]):
                    with self.subTest(workers=workers, pages=pages):
                        result = list(
                            waygap._fetch_pages_parallel(
                                TARGET, pages, None, None, workers, {}, None
                            )
                        )
                        self.assertEqual(
                            sorted(result), [(p, []) for p in sorted(pages)]
                        )
            self.assertEqual(fetch.call_count, 16)


class TestParallelFetchStops(unittest.TestCase):
    """A failed page, close() or Ctrl+C stops the remaining page fetches."""

    def setUp(self):
        self.release = threading.Event()
        self.lock = threading.Lock()
        self.started: list[int] = []
        self.stops: list[object] = []

    def _fake_fetch(self, page0: str):
        """Stand-in for fetch_page_rows that does not use `stop`.

        Page 0 fails ("fail"), returns one row ("ok") or blocks ("block");
        the other pages block until self.release is set (at most 3 s).
        """

        def fake(target_url, page, *args, **kwargs):
            with self.lock:
                self.started.append(page)
                self.stops.append(kwargs.get("stop"))
            if page == 0 and page0 == "fail":
                raise CDXAPIError("page 0 failed")
            if page == 0 and page0 == "ok":
                return [["http://a.example/"]]
            self.release.wait(3)
            return []

        return fake

    @staticmethod
    def _pages(count: int, workers: int):
        return waygap._fetch_pages_parallel(
            TARGET, list(range(count)), None, None, workers, {}, None
        )

    def _run_in_thread(self, consume):
        """Run consume() in a thread and wait for it for 1 s.

        Returns the outcome ({"result": ...} or {"error": ...}), or None if
        it did not finish in time, and whether each stop event seen by the
        fake fetch was set at that moment.
        """
        outcome: dict[str, object] = {}

        def target():
            try:
                outcome["result"] = consume()
            except BaseException as e:
                outcome["error"] = e

        thread = threading.Thread(target=target)
        thread.start()
        thread.join(1)
        finished = None if thread.is_alive() else dict(outcome)
        with self.lock:
            stops_set = [
                isinstance(s, threading.Event) and s.is_set() for s in self.stops
            ]
        return finished, stops_set

    def _fail_page_0(self):
        with (
            patch("waygap.fetch_page_rows", self._fake_fetch("fail")),
            _join_new_threads(),
        ):
            try:
                gen = self._pages(200, 4)
                return self._run_in_thread(lambda: list(gen))
            finally:
                self.release.set()

    def _close_after_first_page(self):
        with (
            patch("waygap.fetch_page_rows", self._fake_fetch("ok")),
            _join_new_threads(),
        ):
            try:
                gen = self._pages(200, 4)

                def consume():
                    first = next(gen)
                    gen.close()
                    return first

                return self._run_in_thread(consume)
            finally:
                self.release.set()

    def test_failed_page_stops_remaining_pages(self):
        finished, _ = self._fail_page_0()

        if finished is None:
            self.fail(
                f"error not reported within 1 s; pages started: {len(self.started)}"
            )
        self.assertIsInstance(finished.get("error"), CDXAPIError)
        self.assertLessEqual(len(self.started), 5)

    def test_close_stops_remaining_pages(self):
        finished, _ = self._close_after_first_page()

        if finished is None:
            self.fail(
                f"close() did not return within 1 s; pages started: {len(self.started)}"
            )
        self.assertEqual(
            finished.get("result"), (0, [normalize_key("http://a.example/")])
        )
        self.assertLessEqual(len(self.started), 5)

    def test_ctrl_c_stops_waiting_and_remaining_pages(self):
        with (
            patch("waygap.fetch_page_rows", self._fake_fetch("block")),
            _join_new_threads(),
        ):
            timer = threading.Timer(0.2, _thread.interrupt_main)
            try:
                gen = self._pages(8, 4)
                start = time.monotonic()
                with self.assertRaises(KeyboardInterrupt):
                    timer.start()
                    for _ in gen:
                        pass
                elapsed = time.monotonic() - start
            finally:
                timer.cancel()
                self.release.set()

        self.assertLess(
            elapsed, 2.0, f"interrupt took {elapsed:.1f} s; started: {self.started}"
        )
        self.assertLessEqual(len(self.started), 4)

    def test_failed_page_sets_stop(self):
        _, stops_set = self._fail_page_0()

        self.assertTrue(stops_set)
        self.assertTrue(all(stops_set), stops_set)

    def test_close_sets_stop(self):
        _, stops_set = self._close_after_first_page()

        self.assertTrue(stops_set)
        self.assertTrue(all(stops_set), stops_set)

    def test_failed_page_stops_workers_before_yielding_its_batch(self):
        """A failed page and a successful page that complete in the same
        wait: workers are stopped before the successful page is yielded."""
        go = threading.Event()
        changed = threading.Condition()

        def fake(target_url, page, *args, **kwargs):
            with changed:
                self.started.append(page)
                self.stops.append(kwargs.get("stop"))
                changed.notify_all()
            if page == 0:
                return [["http://a.example/"]]
            if page in (1, 2):
                go.wait(3)
                if page == 1:
                    raise CDXAPIError("page 1 failed")
                return [["http://c.example/"]]
            self.release.wait(3)
            return []

        with patch("waygap.fetch_page_rows", fake), _join_new_threads():
            try:
                gen = self._pages(10, 3)
                self.assertEqual(next(gen)[0], 0)
                # While the generator is suspended, let pages 1 and 2 finish.
                # A worker starts its next page (4 or 5) only after storing
                # the result of the previous one, so once both have started,
                # pages 1 and 2 are complete and land in the same wait.
                go.set()
                with changed:
                    both_done = changed.wait_for(
                        lambda: {4, 5} <= set(self.started), timeout=3
                    )
                self.assertTrue(both_done, self.started)

                page, _ = next(gen)
                with changed:
                    stops_set = [
                        isinstance(s, threading.Event) and s.is_set()
                        for s in self.stops
                    ]
                with self.assertRaises(CDXAPIError):
                    next(gen)
            finally:
                self.release.set()

        self.assertEqual(page, 2)
        self.assertTrue(stops_set)
        self.assertTrue(all(stops_set), stops_set)


BAD_PORT_URL = "http://example.com:99999/"
# A lone surrogate can come from a JSON escape in a CDX response; a UTF-8
# input file cannot contain one.
LONE_SURROGATE_URL = "http://a\udc80b.example/"


class TestUnparsableUrls(unittest.TestCase):
    """A URL that surt cannot parse must not stop the run (issue #14)."""

    def test_try_normalize_key_returns_none_for_unparsable_urls(self):
        for url in (BAD_PORT_URL, "http://example.com:abc/", LONE_SURROGATE_URL):
            with (
                self.subTest(url=url),
                self.assertLogs("waygap", level="WARNING") as logs,
            ):
                self.assertIsNone(waygap._try_normalize_key(url, None, "in a test"))
            self.assertIn(repr(url), "\n".join(logs.output))
        self.assertEqual(
            waygap._try_normalize_key("http://a.example/", None, "in a test"),
            normalize_key("http://a.example/"),
        )

    @patch("requests.Session")
    def test_pagination_completes_past_unparsable_rows(self, mock_session_cls):
        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _json_response(2)
            if params["page"] == 0:
                return _json_response([["original"], ["http://a.example/"]])
            return _json_response(
                [
                    ["original"],
                    [BAD_PORT_URL],
                    [LONE_SURROGATE_URL],
                    ["http://b.example/"],
                ]
            )

        mock_session_cls.return_value.get.side_effect = _route
        with tempfile.TemporaryDirectory() as tmp:
            cache_path = os.path.join(tmp, "cache.db")
            with (
                _join_new_threads(),
                self.assertLogs("waygap", level="WARNING") as logs,
            ):
                ensure_archived_db(TARGET, cache_path, workers=1)
            conn = sqlite3.connect(cache_path)
            try:
                done = {r[0] for r in conn.execute("SELECT page FROM pages_done;")}
                keys = {r[0] for r in conn.execute("SELECT key FROM archived;")}
                completed = read_meta(conn).get("completed")
            finally:
                conn.close()
        self.assertEqual(done, {0, 1})
        self.assertEqual(
            keys,
            {normalize_key("http://a.example/"), normalize_key("http://b.example/")},
        )
        self.assertEqual(completed, "1")
        self.assertIn(repr(BAD_PORT_URL), "\n".join(logs.output))

    @patch("requests.Session")
    def test_resumekey_fetch_completes_past_unparsable_rows(self, mock_session_cls):
        def _route(url, params=None, headers=None, timeout=None):
            params = params or {}
            if "showNumPages" in params:
                return _no_pagination_response()
            if params.get("resumeKey") is None:
                return _resumekey_json_response(
                    [["original"], ["http://a.example/"], [BAD_PORT_URL], [], ["KEY1"]]
                )
            return _resumekey_json_response(
                [["original"], [LONE_SURROGATE_URL], ["http://b.example/"]]
            )

        mock_session_cls.return_value.get.side_effect = _route
        with tempfile.TemporaryDirectory() as tmp:
            cache_path = os.path.join(tmp, "cache.db")
            with self.assertLogs("waygap", level="WARNING") as logs:
                ensure_archived_db(TARGET, cache_path, workers=1)
            conn = sqlite3.connect(cache_path)
            try:
                keys = {r[0] for r in conn.execute("SELECT key FROM archived;")}
                completed = read_meta(conn).get("completed")
            finally:
                conn.close()
        self.assertEqual(
            keys,
            {normalize_key("http://a.example/"), normalize_key("http://b.example/")},
        )
        self.assertEqual(completed, "1")
        self.assertIn(repr(BAD_PORT_URL), "\n".join(logs.output))

    def _write_input(self, directory: str) -> str:
        input_file = Path(directory) / "urls.txt"
        input_file.write_text(
            f"http://a.example/\n{BAD_PORT_URL}\nhttp://b.example/\n", encoding="utf-8"
        )
        return str(input_file)

    def _make_db(self, directory: str) -> str:
        db_path = os.path.join(directory, "cache.db")
        conn = open_db(db_path)
        try:
            insert_urls(conn, [normalize_key("http://a.example/")])
            waygap.write_meta(
                conn, {**waygap.expected_meta(TARGET, {}, None), "completed": "1"}
            )
        finally:
            conn.close()
        return db_path

    def test_scan_reports_unparsable_line_as_unarchived(self):
        with tempfile.TemporaryDirectory() as directory:
            input_file = self._write_input(directory)
            db_path = self._make_db(directory)
            out_file = Path(directory) / "not_archived.txt"
            arch_file = Path(directory) / "archived.txt"
            with self.assertLogs("waygap", level="WARNING") as logs:
                result = scan_input_against_db(
                    input_file,
                    db_path,
                    output_file=str(out_file),
                    output_archived=str(arch_file),
                )
            not_archived = out_file.read_text(encoding="utf-8").splitlines()
            archived = arch_file.read_text(encoding="utf-8").splitlines()
        self.assertEqual(result, (3, 2, 1))
        self.assertEqual(not_archived, [BAD_PORT_URL, "http://b.example/"])
        self.assertEqual(archived, ["http://a.example/"])
        text = "\n".join(logs.output)
        self.assertIn("line 2", text)
        self.assertIn(repr(BAD_PORT_URL), text)

    def test_main_finishes_with_unparsable_input_line(self):
        with tempfile.TemporaryDirectory() as directory:
            input_file = self._write_input(directory)
            db_path = self._make_db(directory)
            out_file = Path(directory) / "not_archived.txt"
            with (
                patch(
                    "sys.argv",
                    [
                        "waygap.py",
                        TARGET,
                        "--input",
                        input_file,
                        "--output",
                        str(out_file),
                    ],
                ),
                patch("waygap.ensure_archived_db", return_value=db_path),
                self.assertLogs("waygap", level="INFO"),
            ):
                self.assertEqual(main(), 0)
            not_archived = out_file.read_text(encoding="utf-8").splitlines()
        self.assertEqual(not_archived, [BAD_PORT_URL, "http://b.example/"])


class TestVersion(unittest.TestCase):
    """Tests for the version string and User-Agent."""

    def test_version_is_semver(self):
        parts = __version__.split(".")
        self.assertEqual(len(parts), 3)
        self.assertTrue(all(p.isdigit() for p in parts))

    def test_user_agent_contains_version(self):
        self.assertIn(f"Wayback-Gap-Detector/{__version__}", USER_AGENT)

    def test_version_output_names_the_program_waygap(self):
        stdout = io.StringIO()
        with (
            patch("sys.argv", ["waygap.py", "--version"]),
            contextlib.redirect_stdout(stdout),
        ):
            with self.assertRaises(SystemExit) as cm:
                main()
        self.assertEqual(cm.exception.code, 0)
        self.assertEqual(stdout.getvalue(), f"waygap {__version__}\n")


@pytest.mark.parametrize("mode", ["pagination", "fallback", "resume"])
def test_cache_completion_records_utc_build_time(tmp_path, mode):
    cache = str(tmp_path / "cache.db")
    if mode == "resume":
        conn = open_db(cache)
        write_meta(
            conn,
            {
                **expected_meta(TARGET, {}, None),
                "completed": "0",
                "mode": "resumekey",
                "resumekey_v": RESUMEKEY_FETCH_VERSION,
                "resume_key": "KEY1",
            },
        )
        conn.close()

    def route(url, params=None, headers=None, timeout=None):
        params = params or {}
        if "showNumPages" in params:
            return (
                _resumekey_json_response(1)
                if mode == "pagination"
                else _no_pagination_response()
            )
        return _resumekey_json_response([["original"], ["http://a.example/"]])

    before = datetime.now(UTC)
    with patch("requests.Session") as session:
        session.return_value.get.side_effect = route
        ensure_archived_db(TARGET, cache, workers=1)
    after = datetime.now(UTC)
    with sqlite3.connect(cache) as conn:
        meta = read_meta(conn)
    assert meta["completed"] == "1"
    built_at = datetime.fromisoformat(meta["built_at"])
    assert built_at.utcoffset() == timedelta(0)
    assert before <= built_at <= after


@pytest.mark.parametrize(
    ("built_at", "display_time", "refresh_hint"),
    [
        (None, "unknown", True),
        ("", "unknown", True),
        ("not-a-date", "unknown", True),
        ("2026-11-19", "unknown", True),
        ("2026-11-19T12:00:00", "unknown", True),
        ("2026-11-19T12:00:00+00:00", "2026-11-19T12:00:00+00:00", True),
        ("2026-11-19T11:59:59.999999+00:00", "2026-11-19T11:59:59.999999+00:00", True),
        ("2026-11-19T12:00:00.000001+00:00", "2026-11-19T12:00:00.000001+00:00", False),
        ("2026-11-26T11:00:00+00:00", "2026-11-26T11:00:00+00:00", False),
        ("2026-11-27T12:00:00+00:00", "2026-11-27T12:00:00+00:00", False),
        ("2026-11-19T17:30:00+05:30", "2026-11-19T12:00:00+00:00", True),
    ],
)
def test_cache_reuse_reports_build_time_and_refresh_hint(
    tmp_path, caplog, built_at, display_time, refresh_hint
):
    cache = str(tmp_path / "cache.db")
    conn = open_db(cache)
    meta = {**expected_meta(TARGET, {}, None), "completed": "1", "mode": "pagination"}
    if built_at is not None:
        meta["built_at"] = built_at
    write_meta(conn, meta)
    conn.close()
    with (
        patch("requests.Session") as session,
        patch("waygap.datetime", wraps=datetime) as clock,
        caplog.at_level("INFO", logger="waygap"),
    ):
        clock.now.return_value = datetime(2026, 11, 26, 12, tzinfo=UTC)
        session.return_value.get.side_effect = _no_network
        assert ensure_archived_db(TARGET, cache) == cache
    reuse = next(
        r.message for r in caplog.records if "Reusing completed cache" in r.message
    )
    assert f"built at: {display_time}" in reuse
    assert ("--refresh" in reuse) == refresh_hint
    assert ("different --cache" in reuse) == refresh_hint
    with sqlite3.connect(cache) as conn:
        assert read_meta(conn) == meta


def test_cache_reuse_with_null_build_time(tmp_path, caplog):
    cache = str(tmp_path / "cache.db")
    conn = open_db(cache)
    write_meta(conn, {**expected_meta(TARGET, {}, None), "completed": "1"})
    with conn:
        conn.execute("INSERT INTO meta(k, v) VALUES ('built_at', NULL)")
    conn.close()
    with patch("requests.Session") as session, caplog.at_level("INFO", logger="waygap"):
        session.return_value.get.side_effect = _no_network
        assert ensure_archived_db(TARGET, cache) == cache
    reuse = next(
        r.message for r in caplog.records if "Reusing completed cache" in r.message
    )
    assert "built at: unknown" in reuse
    assert "--refresh" in reuse and "different --cache" in reuse
    with sqlite3.connect(cache) as conn:
        assert read_meta(conn)["built_at"] is None


def test_cache_completion_timestamp_failure_rolls_back_completion(tmp_path):
    conn = open_db(str(tmp_path / "cache.db"))
    try:
        write_meta(conn, {"completed": "0"})
        conn.execute("""CREATE TRIGGER reject_built_at BEFORE INSERT ON meta
                        WHEN NEW.k = 'built_at'
                        BEGIN SELECT RAISE(ABORT, 'disk failure'); END;""")
        with pytest.raises(sqlite3.IntegrityError, match="disk failure"):
            waygap.set_completed(conn)
        assert read_meta(conn) == {"completed": "0"}
    finally:
        conn.close()


def test_cache_marked_incomplete_clears_build_time(tmp_path):
    conn = open_db(str(tmp_path / "cache.db"))
    try:
        write_meta(conn, {"completed": "1", "built_at": "2020-01-02T03:04:05+00:00"})
        waygap.set_completed(conn, False)
        assert read_meta(conn) == {"completed": "0"}
    finally:
        conn.close()


def test_cache_initialization_rechecks_the_target_before_writing(tmp_path):
    cache = str(tmp_path / "cache.db")
    other = "https://other.example/*"

    def claim_after_read(conn):
        meta = read_meta(conn)
        if not meta:
            with contextlib.closing(sqlite3.connect(cache, timeout=0)) as writer:
                write_meta(writer, expected_meta(other, {}, None))
                insert_urls(writer, ["other-key"])
                waygap.set_completed(writer)
        return meta

    with (
        patch.object(waygap, "read_meta", side_effect=claim_after_read),
        patch.object(waygap, "get_num_pages", side_effect=AssertionError("fetch")),
        pytest.raises(CacheError, match="target_url"),
    ):
        ensure_archived_db(TARGET, cache)

    with contextlib.closing(sqlite3.connect(cache)) as conn:
        assert read_meta(conn)["target_url"] == other
        assert waygap.is_completed(conn)
        assert conn.execute("SELECT key FROM archived").fetchall() == [("other-key",)]


def test_cache_initialization_holds_write_lock_only_until_settings_are_saved(tmp_path):
    cache = str(tmp_path / "cache.db")

    def assert_write_locked():
        with (
            contextlib.closing(sqlite3.connect(cache, timeout=0)) as other,
            pytest.raises(sqlite3.OperationalError, match="locked"),
        ):
            other.execute("BEGIN IMMEDIATE")

    def read_settings(conn):
        if mock_read.call_count == 2:
            assert_write_locked()
        return read_meta(conn)

    def save_settings(conn, values):
        assert mock_read.call_count >= 2
        assert_write_locked()
        write_meta(conn, values)

    def fetch(*args):
        with contextlib.closing(sqlite3.connect(cache, timeout=0)) as other:
            other.execute("BEGIN IMMEDIATE")
            assert read_meta(other)["target_url"] == TARGET
        raise KeyboardInterrupt

    with (
        patch.object(waygap, "read_meta", side_effect=read_settings) as mock_read,
        patch.object(waygap, "write_meta", side_effect=save_settings),
        patch.object(waygap, "get_num_pages", side_effect=fetch),
        pytest.raises(KeyboardInterrupt),
    ):
        ensure_archived_db(TARGET, cache)


@pytest.mark.parametrize("existing", [False, True])
def test_cache_initialization_marks_incomplete_once(tmp_path, existing):
    cache = str(tmp_path / "cache.db")
    conn = open_db(cache)
    if existing:
        write_meta(conn, expected_meta(TARGET, {}, None))
        waygap.set_completed(conn)
    conn.executescript("""
        CREATE TABLE completion_writes (value TEXT);
        CREATE TRIGGER count_completion AFTER INSERT ON meta WHEN NEW.k = 'completed'
        BEGIN INSERT INTO completion_writes VALUES (NEW.v); END;
    """)
    conn.close()

    # Exercise initialization even if a stale timestamp is present.
    with (
        patch.object(waygap, "read_meta", return_value={}),
        patch.object(waygap, "get_num_pages", side_effect=KeyboardInterrupt),
        pytest.raises(KeyboardInterrupt),
    ):
        ensure_archived_db(TARGET, cache, workers=1)

    with sqlite3.connect(cache) as conn:
        assert conn.execute("SELECT value FROM completion_writes").fetchall() == [
            ("0",)
        ]
        meta = read_meta(conn)
    assert meta["completed"] == "0"
    assert "built_at" not in meta


@pytest.mark.parametrize("mode", ["pagination", "fallback", "resume"])
def test_interrupted_cache_has_no_build_time(tmp_path, mode):
    cache = str(tmp_path / "cache.db")
    if mode == "resume":
        conn = open_db(cache)
        write_meta(
            conn,
            {
                **expected_meta(TARGET, {}, None),
                "completed": "0",
                "mode": "resumekey",
                "resumekey_v": RESUMEKEY_FETCH_VERSION,
                "resume_key": "KEY1",
            },
        )
        conn.close()

    def route(url, params=None, headers=None, timeout=None):
        params = params or {}
        if "showNumPages" in params:
            return (
                _json_response(1) if mode == "pagination" else _no_pagination_response()
            )
        raise KeyboardInterrupt

    with patch("requests.Session") as session:
        session.return_value.get.side_effect = route
        with pytest.raises(KeyboardInterrupt):
            ensure_archived_db(TARGET, cache, workers=1)
    with sqlite3.connect(cache) as conn:
        meta = read_meta(conn)
    assert meta["completed"] == "0"
    assert "built_at" not in meta


def test_failed_metadata_read_preserves_existing_cache(tmp_path):
    cache = str(tmp_path / "cache.db")
    conn = open_db(cache)
    write_meta(conn, expected_meta(TARGET, {}, None))
    conn.execute("INSERT INTO archived VALUES ('example.org/page')")
    conn.execute("INSERT INTO pages_done VALUES (1)")
    waygap.set_completed(conn)
    original = read_meta(conn)

    def deny_first_read(action, table, column, database, source):
        if action == sqlite3.SQLITE_READ and table == "meta":
            conn.set_authorizer(None)
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    conn.set_authorizer(deny_first_read)
    with (
        patch.object(waygap, "open_db", return_value=conn),
        patch.object(waygap, "get_num_pages", side_effect=AssertionError) as fetch,
        pytest.raises(CacheError) as caught,
    ):
        ensure_archived_db("https://other.example/", cache, workers=1)
    assert isinstance(caught.value.__cause__, sqlite3.Error)
    fetch.assert_not_called()
    with contextlib.closing(sqlite3.connect(cache)) as saved:
        assert read_meta(saved) == original
        assert saved.execute("SELECT key FROM archived").fetchall() == [
            ("example.org/page",)
        ]
        assert saved.execute("SELECT page FROM pages_done").fetchall() == [(1,)]


def test_corrupt_cache_raises_contextual_cache_error(tmp_path):
    cache = tmp_path / "corrupt.db"
    original = b"this is not a SQLite database" * 10
    cache.write_bytes(original)
    with pytest.raises(CacheError) as caught:
        open_db(str(cache))
    assert str(cache) in str(caught.value)
    assert "different --cache" in str(caught.value)
    assert "--refresh" not in str(caught.value)
    assert isinstance(caught.value.__cause__, sqlite3.Error)
    assert cache.read_bytes() == original


@pytest.mark.parametrize("no_cache", [False, True])
@pytest.mark.parametrize("stage", ["fetch", "count", "scan"])
def test_cli_sqlite_errors_name_cache_and_recovery(tmp_path, caplog, stage, no_cache):
    cache = tmp_path / "cache.db"
    input_file = tmp_path / "urls.txt"
    input_file.write_text("https://example.com/\n", encoding="utf-8")
    conn = open_db(str(cache))
    conn.close()
    failure = sqlite3.OperationalError("database is locked")
    failure.sqlite_errorcode = sqlite3.SQLITE_BUSY
    argv = ["waygap.py", TARGET, "--input", str(input_file), "--cache", str(cache)]
    if no_cache:
        argv.append("--no-cache")
    with (
        patch("sys.argv", argv),
        patch(
            "waygap.ensure_archived_db", side_effect=lambda target, path, **kw: path
        ) as fetch,
        patch("waygap.count_archived", return_value=0) as count,
        patch("waygap.scan_input_against_db", return_value=(1, 1, 0)) as scan,
        caplog.at_level("ERROR", logger="waygap"),
    ):
        {"fetch": fetch, "count": count, "scan": scan}[stage].side_effect = failure
        assert main() == 1
    assert "database is locked" in caplog.text
    if no_cache:
        temp = Path(fetch.call_args.args[1])
        assert str(temp) in caplog.text and not temp.exists()
        assert "Re-run the same command to start from the beginning." in caplog.text
        assert "same cache" not in caplog.text
    else:
        assert str(cache) in caplog.text
        assert "Retry with the same cache after the lock is released" in caplog.text
    assert "--refresh" not in caplog.text and "--cache" not in caplog.text
    assert "Unexpected error" not in caplog.text


@pytest.mark.parametrize("verbose", [False, True])
def test_unexpected_error_traceback_requires_verbose(tmp_path, caplog, verbose):
    input_file = tmp_path / "urls.txt"
    input_file.touch()
    with (
        patch(
            "sys.argv",
            [
                "waygap.py",
                TARGET,
                "--input",
                str(input_file),
                *(["-v"] if verbose else []),
            ],
        ),
        patch(
            "waygap.ensure_archived_db", side_effect=RuntimeError("unexpected failure")
        ),
        caplog.at_level("ERROR", logger="waygap"),
    ):
        assert main() == 1
    assert "Unexpected error: unexpected failure" in caplog.text
    assert ("Traceback (most recent call last)" in caplog.text) is verbose


def _write_unreadable_cache(cache, kind):
    if kind == "text":
        cache.write_bytes(b"not a database" * 32)
    else:
        open_db(str(cache)).close()
        cache.write_bytes(cache.read_bytes()[:100])


@pytest.mark.parametrize("kind", ["text", "truncated"])
def test_cli_corrupt_cache_fails_before_network_and_preserves_file(
    tmp_path, caplog, kind
):
    cache = tmp_path / "cache.db"
    _write_unreadable_cache(cache, kind)
    original = cache.read_bytes()
    input_file = tmp_path / "urls.txt"
    input_file.write_text("https://example.com/\n", encoding="utf-8")
    with (
        patch(
            "sys.argv",
            [
                "waygap.py",
                "https://example.com/*",
                "--input",
                str(input_file),
                "--cache",
                str(cache),
            ],
        ),
        patch("requests.Session") as session,
        caplog.at_level("ERROR", logger="waygap"),
    ):
        assert main() == 1
    session.assert_not_called()
    assert str(cache) in caplog.text
    assert "different --cache" in caplog.text
    assert "--refresh" not in caplog.text
    assert "Unexpected error" not in caplog.text
    assert "Traceback" not in caplog.text
    assert cache.read_bytes() == original


def test_cache_connection_failure_is_contextual(tmp_path):
    with pytest.raises(CacheError) as caught:
        open_db(str(tmp_path))
    assert str(tmp_path) in str(caught.value)
    assert isinstance(caught.value.__cause__, sqlite3.Error)


def test_existing_cache_connection_failure_preserves_file(completed_cache):
    before = completed_cache.read_bytes()
    failure = sqlite3.OperationalError("cannot open database")
    with (
        patch("sqlite3.connect", side_effect=failure),
        pytest.raises(CacheError) as caught,
    ):
        open_db(str(completed_cache))
    assert caught.value.__cause__ is failure
    assert "different --cache" in str(caught.value)
    assert "--refresh" not in str(caught.value)
    assert completed_cache.read_bytes() == before


@pytest.mark.parametrize("stage", ["request", "normalize", "insert"])
@pytest.mark.parametrize("resumed", [False, True])
def test_resumekey_interrupt_saves_safe_request_and_replays_partial_chunk(
    tmp_path, monkeypatch, stage, resumed
):
    cache = str(tmp_path / "cache.db")
    urls = [f"https://example.com/{letter}" for letter in "abcd"]
    if resumed:
        conn = open_db(cache)
        write_meta(
            conn,
            {
                **expected_meta(TARGET, {}, None),
                "completed": "0",
                "mode": "resumekey",
                "resumekey_v": RESUMEKEY_FETCH_VERSION,
                "resume_key": "KEY1",
            },
        )
        insert_urls(conn, [normalize_key(urls[0])])
        conn.close()
    interrupted = False
    requests_seen = []

    def request(_session, _url, params, _headers, **_kwargs):
        nonlocal interrupted
        if "showNumPages" in params:
            return _resumekey_json_response(0)
        key = params.get("resumeKey")
        requests_seen.append(key)
        if stage == "request" and key == "KEY2" and not interrupted:
            interrupted = True
            raise KeyboardInterrupt
        chunks = {
            None: [["original", "statuscode"], [urls[0], "200"], [], ["KEY1"]],
            "KEY1": [
                ["original", "statuscode"],
                [urls[1], "200"],
                [urls[2], "200"],
                [],
                ["KEY2"],
            ],
            "KEY2": [["original", "statuscode"], [urls[3], "200"]],
        }
        return _resumekey_json_response(chunks[key])

    normalize = waygap._try_normalize_key

    def normalize_row(url, options, context):
        nonlocal interrupted
        if stage == "normalize" and url == urls[2] and not interrupted:
            interrupted = True
            raise KeyboardInterrupt
        return normalize(url, options, context)

    insert = waygap.insert_urls

    def store(conn, keys):
        nonlocal interrupted
        if stage == "insert" and normalize_key(urls[1]) in keys and not interrupted:
            interrupted = True
            raise KeyboardInterrupt
        return insert(conn, keys)

    monkeypatch.setattr(waygap, "_get_with_retries", request)
    monkeypatch.setattr(waygap, "_try_normalize_key", normalize_row)
    monkeypatch.setattr(waygap, "insert_urls", store)
    monkeypatch.setattr(waygap, "INSERT_CHUNK_SIZE", 1 if stage == "insert" else 100)
    with pytest.raises(KeyboardInterrupt):
        ensure_archived_db(TARGET, cache)
    checkpoint = "KEY2" if stage == "request" else "KEY1"
    with sqlite3.connect(cache) as conn:
        meta = read_meta(conn)
        assert meta.get("resume_key") == checkpoint
        assert meta["completed"] == "0"
        assert "built_at" not in meta
    requests_seen.clear()
    ensure_archived_db(TARGET, cache)
    assert requests_seen[0] == checkpoint
    with sqlite3.connect(cache) as conn:
        assert count_archived(conn) == 4
        assert read_meta(conn)["completed"] == "1"


@pytest.mark.parametrize("option", ["normal", "refresh", "no_cache", "first_request"])
def test_cli_resumekey_interrupt_hint_matches_saved_checkpoint(
    tmp_path, monkeypatch, caplog, option
):
    cache = tmp_path / "cache.db"
    input_file = tmp_path / "urls.txt"
    input_file.write_text("https://example.com/a\n", encoding="utf-8")

    def request(_session, _url, params, _headers, **_kwargs):
        if "showNumPages" in params:
            return _resumekey_json_response(0)
        if option == "first_request" or params.get("resumeKey") == "KEY1":
            raise KeyboardInterrupt
        return _resumekey_json_response(
            [["original", "statuscode"], ["https://example.com/a", "200"], [], ["KEY1"]]
        )

    args = ["waygap.py", TARGET, "--input", str(input_file), "--cache", str(cache)]
    if option in ("refresh", "no_cache"):
        args.append("--" + option.replace("_", "-"))
    monkeypatch.setattr(waygap, "_get_with_retries", request)
    monkeypatch.setattr("sys.argv", args)
    with caplog.at_level(logging.INFO, logger="waygap"):
        assert main() == 130
    assert _error_messages(caplog.records) == [
        {
            "normal": "Interrupted. Re-run the same command to resume.",
            "refresh": "Interrupted. Remove --refresh and re-run the command to resume.",
            "no_cache": "Interrupted. Re-run the same command to start from the "
            "beginning. Omit --no-cache on future runs to retain progress.",
            "first_request": "Interrupted. Re-run the same command to start from "
            "the beginning.",
        }[option]
    ]
    if option != "no_cache":
        with sqlite3.connect(cache) as conn:
            assert read_meta(conn).get("resume_key") == (
                None if option == "first_request" else "KEY1"
            )
    else:
        assert not cache.exists()


@pytest.mark.parametrize(
    "failure", ["flush", "metadata", "flush_interrupt", "metadata_interrupt"]
)
def test_resumekey_interrupt_does_not_hint_after_checkpoint_write_failure(
    tmp_path, monkeypatch, caplog, failure
):
    cache = tmp_path / "cache.db"
    input_file = tmp_path / "urls.txt"
    input_file.write_text("https://example.com/a\n", encoding="utf-8")

    def request(_session, _url, params, _headers, **_kwargs):
        if "showNumPages" in params:
            return _resumekey_json_response(0)
        if params.get("resumeKey") == "KEY1":
            raise KeyboardInterrupt
        return _resumekey_json_response(
            [["original", "statuscode"], ["https://example.com/a", "200"], [], ["KEY1"]]
        )

    original_meta = waygap.write_meta

    def write_checkpoint(conn, meta):
        if "resume_key" in meta:
            if failure == "metadata_interrupt":
                raise KeyboardInterrupt
            raise sqlite3.OperationalError("checkpoint write failed")
        return original_meta(conn, meta)

    monkeypatch.setattr(waygap, "_get_with_retries", request)
    if failure in ("flush", "flush_interrupt"):
        monkeypatch.setattr(
            waygap,
            "insert_urls",
            MagicMock(
                side_effect=(
                    KeyboardInterrupt
                    if failure == "flush_interrupt"
                    else sqlite3.OperationalError("flush failed")
                )
            ),
        )
    else:
        monkeypatch.setattr(waygap, "write_meta", write_checkpoint)
    monkeypatch.setattr(
        "sys.argv",
        ["waygap.py", TARGET, "--input", str(input_file), "--cache", str(cache)],
    )
    with caplog.at_level(logging.INFO, logger="waygap"):
        assert main() == (130 if failure.endswith("interrupt") else 1)
    if failure == "flush_interrupt":
        expected = "Interrupted. Re-run the same command to start from the beginning."
    elif failure == "metadata_interrupt":
        expected = "Interrupted while saving progress. Re-run the same command."
    else:
        problem = "flush failed" if failure == "flush" else "checkpoint write failed"
        expected = (
            f"Cache database error for {cache}: {problem}. "
            "If you suspect corruption, use --refresh for a recognized cache or choose a different --cache path."
        )
    assert _error_messages(caplog.records) == [expected]
    with sqlite3.connect(cache) as conn:
        assert "resume_key" not in read_meta(conn)
        assert read_meta(conn)["completed"] == "0"


@pytest.mark.parametrize("ignore_protocol", [True, False])
@pytest.mark.parametrize("ignore_www", [True, False])
def test_case_sensitive_keys_preserve_paths_queries_and_other_controls(
    ignore_protocol, ignore_www
):
    opts = build_key_opts(ignore_protocol, ignore_www, ignore_case=False)
    assert opts["path_lowercase"] is False
    assert opts["query_lowercase"] is False
    original = "https://www.example.com/Page?Q=Value&b=2"
    key = normalize_key(original, opts)
    for different in (
        "https://www.example.com/page?Q=Value&b=2",
        "https://www.example.com/Page?q=Value&b=2",
        "https://www.example.com/Page?Q=value&b=2",
    ):
        assert key != normalize_key(different, opts)
    assert key == normalize_key("HTTPS://WWW.EXAMPLE.COM/%50age?b=2&Q=Value", opts)
    assert (
        key == normalize_key(original.replace("https:", "http:"), opts)
    ) is ignore_protocol
    assert (key == normalize_key(original.replace("www.", ""), opts)) is ignore_www
    assert build_key_opts(
        ignore_protocol, ignore_www, ignore_case=True
    ) == build_key_opts(ignore_protocol, ignore_www)


@pytest.mark.parametrize("fallback", [False, True])
@pytest.mark.parametrize(
    "options, sensitive",
    [
        ([], False),
        (["--ignore-case"], False),
        (["--no-ignore-case"], True),
        (["--no-ignore-case", "--ignore-case"], False),
    ],
)
def test_cli_case_matching_cache_profile_and_fetch_collapse(
    tmp_path, monkeypatch, fallback, options, sensitive
):
    source = tmp_path / "input.txt"
    output = tmp_path / "missing.txt"
    cache = tmp_path / "cache.db"
    archived = "https://example.com/Page?Q=Value"
    missing = ["https://example.com/page?Q=Value", "https://example.com/Page?Q=value"]
    source.write_text("\n".join([archived, *missing]) + "\n", encoding="utf-8")
    requests_seen = []

    def request(_session, _url, params, _headers, **_kwargs):
        requests_seen.append(dict(params))
        if "showNumPages" in params:
            return _resumekey_json_response(0 if fallback else 1)
        return _resumekey_json_response([["original", "statuscode"], [archived, "200"]])

    argv = [
        "waygap",
        TARGET,
        "--input",
        str(source),
        "--output",
        str(output),
        "--cache",
        str(cache),
        "--workers",
        "1",
    ]
    monkeypatch.setattr(waygap, "_get_with_retries", request)
    # Seed a default-profile cache first: default options must reuse it, whereas
    # case-sensitive matching must refetch original spellings rather than mix keys.
    monkeypatch.setattr("sys.argv", argv)
    assert main() == 0
    requests_seen.clear()
    monkeypatch.setattr("sys.argv", argv + options)
    if sensitive:
        assert main() == 1
        assert requests_seen == []
        monkeypatch.setattr("sys.argv", argv + options + ["--refresh"])
    assert main() == 0
    assert output.read_text(encoding="utf-8").splitlines() == (
        missing if sensitive else []
    )
    assert bool(requests_seen) is sensitive
    if sensitive:
        fetch_requests = [p for p in requests_seen if "showNumPages" not in p]
        if fallback:
            assert all("collapse" not in p for p in fetch_requests)
            assert all("filter" not in p for p in fetch_requests)
            assert all(p["fl"] == "original,statuscode" for p in fetch_requests)
        else:
            assert all(p["collapse"] == "original" for p in fetch_requests)
    with contextlib.closing(sqlite3.connect(cache)) as conn:
        assert read_meta(conn)["key_profile"] == (
            "surt:path_lowercase=False,query_lowercase=False"
            if sensitive
            else "surt-default"
        )
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        conn.execute("SELECT 1")
    if sensitive:
        requests_seen.clear()
        monkeypatch.setattr("sys.argv", argv + ["--refresh"])
        assert main() == 0
        fetch_requests = [p for p in requests_seen if "showNumPages" not in p]
        if fallback:
            assert fetch_requests and all("collapse" not in p for p in fetch_requests)
            assert all(p["fl"] == "original,statuscode" for p in fetch_requests)
        else:
            assert fetch_requests and all(
                p["collapse"] == "urlkey" for p in fetch_requests
            )
        assert output.read_text(encoding="utf-8") == ""


@pytest.mark.parametrize("matching_profile", [False, True])
def test_case_sensitive_resume_requires_matching_profile(
    tmp_path, monkeypatch, matching_profile
):
    cache = str(tmp_path / "cache.db")
    opts = build_key_opts(True, True, ignore_case=False)
    conn = open_db(cache)
    write_meta(
        conn,
        {
            **expected_meta(TARGET, opts if matching_profile else {}, None),
            "completed": "0",
            "mode": "resumekey",
            "resumekey_v": RESUMEKEY_FETCH_VERSION,
            "resume_key": "KEY1",
        },
    )
    conn.close()
    requests_seen = []

    def request(_session, _url, params, _headers, **_kwargs):
        requests_seen.append(dict(params))
        if "showNumPages" in params:
            return _json_response(0)
        return _resumekey_json_response(
            [["original", "statuscode"], ["https://example.com/Page", "200"]]
        )

    monkeypatch.setattr(waygap, "_get_with_retries", request)
    if not matching_profile:
        with pytest.raises(CacheError, match="--refresh"):
            ensure_archived_db(TARGET, cache, key_opts=opts)
        assert requests_seen == []
    ensure_archived_db(TARGET, cache, key_opts=opts, refresh=not matching_profile)
    if matching_profile:
        assert requests_seen[0]["resumeKey"] == "KEY1"
        assert "collapse" not in requests_seen[0]
        assert "filter" not in requests_seen[0]
        assert requests_seen[0]["fl"] == "original,statuscode"
    else:
        # Another key profile rebuilds the cache and fetches from the beginning.
        assert "showNumPages" in requests_seen[0]
        assert requests_seen[0]["collapse"] == "original"
        assert "resumeKey" not in requests_seen[1]
    with contextlib.closing(sqlite3.connect(cache)) as conn:
        assert conn.execute("SELECT key FROM archived").fetchall() == [
            ("com,example)/Page",)
        ]
        assert read_meta(conn)["key_profile"] == key_profile(opts)
        assert read_meta(conn)["completed"] == "1"


@pytest.mark.parametrize("mode", ["resumekey", "pagination", "matching"])
@pytest.mark.parametrize("fail", [False, True])
def test_progress_warnings_redraw_bar_and_restore_logging(
    tmp_path, monkeypatch, mode, fail
):
    import sys

    stream = io.StringIO()
    monkeypatch.setattr(sys, "stderr", stream)
    handler = logging.StreamHandler(stream)
    handler.setFormatter(logging.Formatter("%(levelname)s: %(message)s"))
    log_file = tmp_path / "warnings.log"
    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    handlers = [handler, file_handler]
    monkeypatch.setattr(logging.root, "handlers", handlers)
    snapshots = []
    warning_threads = []
    normalize = waygap._try_normalize_key

    def observe_warning(*args, **kwargs):
        result = normalize(*args, **kwargs)
        if args[0] == BAD_PORT_URL:
            assert file_handler in logging.root.handlers
            snapshots.append(stream.getvalue())
            warning_threads.append(threading.get_ident())
            if fail:
                raise RuntimeError("stop after warning")
        return result

    monkeypatch.setattr(waygap, "_try_normalize_key", observe_warning)

    def route(url, params=None, **kwargs):
        params = params or {}
        if "showNumPages" in params:
            return (
                _no_pagination_response()
                if mode == "resumekey"
                else _resumekey_json_response(1)
            )
        return _resumekey_json_response(
            [["original"], [BAD_PORT_URL], ["http://example.com/a"]]
        )

    cache = str(tmp_path / "cache.db")
    input_file = tmp_path / "input.txt"
    if mode == "matching":
        open_db(cache).close()
        input_file.write_text(BAD_PORT_URL + "\n", encoding="utf-8")

    with patch("requests.Session") as session, _join_new_threads():
        session.return_value.get.side_effect = route
        expected_error = (
            pytest.raises(RuntimeError, match="stop after warning")
            if fail
            else contextlib.nullcontext()
        )
        with expected_error:
            if mode == "matching":
                assert scan_input_against_db(str(input_file), cache) == (1, 1, 0)
            else:
                ensure_archived_db(TARGET, cache, workers=2)

    assert logging.root.handlers is handlers
    assert len(snapshots) == 1
    snapshot = snapshots[0]
    warning_lines = [line for line in snapshot.splitlines() if "WARNING:" in line]
    assert len(warning_lines) == 1
    assert warning_lines[0].startswith("WARNING: Cannot parse URL")
    assert repr(BAD_PORT_URL) in warning_lines[0]
    description = {
        "resumekey": "Fetching (resumeKey)",
        "pagination": "Fetching pages",
        "matching": "Checking URLs",
    }[mode]
    assert snapshot.rsplit("\r", 1)[-1].startswith(description + ":")
    assert snapshot.endswith("\n") is False
    assert (warning_threads[0] != threading.get_ident()) == (mode == "pagination")
    assert log_file.read_text(encoding="utf-8").count("Cannot parse URL") == 1
    assert description not in log_file.read_text(encoding="utf-8")
    handler.close()
    file_handler.close()


@pytest.mark.parametrize("stop", ["failure", "truncated_json", "interrupt"])
def test_checkpoint_keeps_server_resume_key(tmp_path, monkeypatch, caplog, stop):
    server = _ResumeKeyCdx(_one_capture_rows(5))
    server_key = server.key_for(2)
    sent: list[str] = []

    def get(url, params=None, headers=None, timeout=None):
        params = params or {}
        key = params.get("resumeKey")
        if key is None:
            return server.get(url, params)
        # Recorded, not asserted: main() would turn an AssertionError into exit 1.
        sent.append(key)
        if stop == "failure":
            raise requests.exceptions.ConnectionError("down")
        if stop == "truncated_json":
            return _truncated_json_response()
        raise KeyboardInterrupt

    session = MagicMock()
    session.get.side_effect = get
    monkeypatch.setattr("requests.Session", MagicMock(return_value=session))
    monkeypatch.setattr("waygap.time.sleep", MagicMock())
    input_file = tmp_path / "urls.txt"
    input_file.write_text("http://example.com/p1\n", encoding="utf-8")
    cache = tmp_path / "cache.db"
    monkeypatch.setattr(
        "sys.argv",
        [
            "waygap.py",
            TARGET,
            "--input",
            str(input_file),
            "--output",
            str(tmp_path / "not_archived.txt"),
            "--cache",
            str(cache),
            "--limit",
            "2",
        ],
    )

    with caplog.at_level(logging.INFO, logger="waygap"):
        assert main() == (130 if stop == "interrupt" else 1)

    assert sent
    if stop == "interrupt":
        expected = ["Interrupted. Re-run the same command to resume."]
    else:
        problem = {
            "failure": "CDX API fetch error (max retries reached): down",
            "truncated_json": "Invalid JSON response (max retries reached)",
        }[stop]
        expected = [
            "Fetched rows stored (2 unique URLs).",
            f"CDX API fetch error: {problem}",
            f"Failed at resumeKey={server_key}. Re-run the same command to resume.",
        ]
    assert _error_messages(caplog.records) == expected
    with sqlite3.connect(cache) as conn:
        meta = read_meta(conn)
    assert meta.get("resume_key") == server_key
    assert meta["completed"] == "0"


_P = [f"http://example.com/p{i}" for i in range(1, 6)]
_P12_THEN_KEY1 = [["original"], [_P[0]], [_P[1]], [], ["KEY1"]]
_P34_THEN_KEY1 = [["original"], [_P[2]], [_P[3]], [], ["KEY1"]]
_P34_LAST = [["original"], [_P[2]], [_P[3]]]


def _resumekey_route(responses):
    """Session.get for a resumeKey fetch: showNumPages gets HTTP 400, and a
    request with resumeKey K gets responses[K] (a payload or a response factory).
    """

    def get(url, params=None, headers=None, timeout=None):
        params = params or {}
        if "showNumPages" in params:
            return _no_pagination_response()
        response = responses[params.get("resumeKey")]
        return response() if callable(response) else _resumekey_json_response(response)

    return get


def _run_resumekey_cli(tmp_path, monkeypatch, get, *options, cache=None, urls=(_P[0],)):
    session = MagicMock()
    session.get.side_effect = get
    monkeypatch.setattr("requests.Session", MagicMock(return_value=session))
    input_file = tmp_path / "urls.txt"
    input_file.write_text("\n".join(urls) + "\n", encoding="utf-8")
    monkeypatch.setattr(
        "sys.argv",
        [
            "waygap.py",
            TARGET,
            "--input",
            str(input_file),
            "--output",
            str(tmp_path / "not_archived.txt"),
            "--cache",
            str(cache or tmp_path / "cache.db"),
            "--limit",
            "2",
            *options,
        ],
    )
    return main()


def _cache_state(cache):
    with contextlib.closing(sqlite3.connect(cache)) as conn:
        keys = {r[0] for r in conn.execute("SELECT key FROM archived;")}
        return keys, read_meta(conn)


def _make_resumekey_cache(cache, resume_key, urls):
    """A cache left by an earlier resumeKey fetch that stopped at `resume_key`."""
    conn = open_db(str(cache))
    try:
        write_meta(
            conn,
            {
                **expected_meta(TARGET, {}, None),
                "completed": "0",
                "mode": "resumekey",
                "resumekey_v": RESUMEKEY_FETCH_VERSION,
                "resume_key": resume_key,
            },
        )
        insert_urls(conn, [normalize_key(u) for u in urls])
    finally:
        conn.close()


class _Killed(BaseException):
    """Ends a run without its error handling, as a killed process would."""


@pytest.mark.parametrize("stop", ["request_failure", "interrupt", "kill", "refresh"])
def test_resumekey_rerun_resumes_from_saved_key(tmp_path, monkeypatch, caplog, stop):
    server = _ResumeKeyCdx(_one_capture_rows(4))
    key1 = server.key_for(2)
    cache = tmp_path / "cache.db"
    killed = tmp_path / "killed.db"
    states = []
    failing = True
    sent: list[str | None] = []

    def get(url, params=None, headers=None, timeout=None):
        params = params or {}
        sent.append(
            "showNumPages" if "showNumPages" in params else params.get("resumeKey")
        )
        if failing and params.get("resumeKey") is not None:
            # The second request: read the cache from another connection, then stop.
            if not states:
                states.append(_cache_state(cache))
            if stop == "kill":
                # Keep the file as it is, before any cleanup of the run.
                shutil.copyfile(cache, killed)
                raise _Killed
            if stop == "interrupt":
                raise KeyboardInterrupt
            raise requests.exceptions.ConnectionError("down")
        return server.get(url, params)

    monkeypatch.setattr("waygap.time.sleep", MagicMock())
    if stop == "kill":
        with pytest.raises(_Killed):
            _run_resumekey_cli(tmp_path, monkeypatch, get)
    else:
        code = _run_resumekey_cli(tmp_path, monkeypatch, get)
        assert code == (130 if stop == "interrupt" else 1)
    keys, meta = states[0]
    assert meta.get("resume_key") == key1
    assert keys == {normalize_key(u) for u in _P[:2]}

    failing = False
    sent.clear()
    caplog.clear()
    rerun_cache = killed if stop == "kill" else cache
    options = ["--refresh"] if stop == "refresh" else []
    with caplog.at_level(logging.INFO, logger="waygap"):
        assert (
            _run_resumekey_cli(tmp_path, monkeypatch, get, *options, cache=rerun_cache)
            == 0
        )
    if stop == "refresh":
        assert sent[:2] == ["showNumPages", None]
        assert not any("Resuming from resumeKey" in m for m in caplog.messages)
    else:
        assert f"Resuming from resumeKey: {key1}" in caplog.messages
        assert "showNumPages" not in sent
        urlkey, _, _ = server.rows[2]
        assert _read_cdx_resume_key(sent[0]) == (urlkey, "20240102235959")
    assert server.bad_keys == []
    keys, meta = _cache_state(rerun_cache)
    assert keys == server.keys()
    assert meta["completed"] == "1"


@pytest.mark.parametrize("second_interrupt", ["flush", "key_write"])
def test_resumekey_second_interrupt_keeps_boundary_key(
    tmp_path, monkeypatch, caplog, second_interrupt
):
    if second_interrupt == "flush":
        # Ctrl+C while p4 is processed, then again while the rows are saved.
        responses = {None: _P12_THEN_KEY1, "KEY1": _P34_LAST}
        normalize = waygap._try_normalize_key
        insert = waygap.insert_urls

        def normalize_row(url, options, context):
            if url == _P[3]:
                raise KeyboardInterrupt
            return normalize(url, options, context)

        def store(conn, keys):
            if normalize_key(_P[2]) in keys:
                raise KeyboardInterrupt
            return insert(conn, keys)

        monkeypatch.setattr(waygap, "_try_normalize_key", normalize_row)
        monkeypatch.setattr(waygap, "insert_urls", store)
    else:
        responses = {
            None: _P12_THEN_KEY1,
            "KEY1": [["original"], [_P[2]], [_P[3]], [], ["KEY2"]],
            "KEY2": [["original"], [_P[4]]],
        }
        write = waygap.write_meta

        def write_checkpoint(conn, values):
            if values == {"resume_key": "KEY2"}:
                raise KeyboardInterrupt
            return write(conn, values)

        monkeypatch.setattr(waygap, "write_meta", write_checkpoint)

    with caplog.at_level(logging.INFO, logger="waygap"):
        assert (
            _run_resumekey_cli(tmp_path, monkeypatch, _resumekey_route(responses))
            == 130
        )
    assert _error_messages(caplog.records) == [
        "Interrupted. Re-run the same command to resume."
    ]
    _, meta = _cache_state(tmp_path / "cache.db")
    assert meta.get("resume_key") == "KEY1"


@pytest.mark.parametrize(
    "written, refresh", [(True, False), (True, True), (False, True)]
)
def test_resumekey_interrupt_while_saving_first_key_gives_neutral_hint(
    tmp_path, monkeypatch, caplog, written, refresh
):
    server = _ResumeKeyCdx(_one_capture_rows(4))
    key1 = server.key_for(2)
    cache = tmp_path / "cache.db"
    sent: list[str | None] = []
    stopping = True
    write = waygap.write_meta

    def write_checkpoint(conn, values):
        if stopping and "resume_key" in values:
            if written:
                # The key is committed, and Ctrl+C arrives before it is tracked.
                write(conn, values)
            raise KeyboardInterrupt
        return write(conn, values)

    def get(url, params=None, headers=None, timeout=None):
        params = params or {}
        sent.append(
            "showNumPages" if "showNumPages" in params else params.get("resumeKey")
        )
        return server.get(url, params)

    monkeypatch.setattr(waygap, "write_meta", write_checkpoint)
    options = ["--refresh"] if refresh else []
    with caplog.at_level(logging.INFO, logger="waygap"):
        assert _run_resumekey_cli(tmp_path, monkeypatch, get, *options) == 130
    assert _error_messages(caplog.records) == [
        "Interrupted while saving progress. Remove --refresh and re-run the command."
        if refresh
        else "Interrupted while saving progress. Re-run the same command."
    ]
    _, meta = _cache_state(cache)
    assert meta.get("resume_key") == (key1 if written else None)
    if not written:
        return

    # Re-run as the hint says: without --refresh.
    stopping = False
    sent.clear()
    caplog.clear()
    with caplog.at_level(logging.INFO, logger="waygap"):
        assert _run_resumekey_cli(tmp_path, monkeypatch, get) == 0
    assert f"Resuming from resumeKey: {key1}" in caplog.messages
    assert "showNumPages" not in sent
    urlkey, _, _ = server.rows[2]
    assert _read_cdx_resume_key(sent[0]) == (urlkey, "20240102235959")
    assert server.bad_keys == []
    keys, meta = _cache_state(cache)
    assert keys == server.keys()
    assert meta["completed"] == "1"


_NON_REQUEST_ERRORS = {
    "repeated_key": {None: _P12_THEN_KEY1, "KEY1": _P34_THEN_KEY1},
    "dict": {None: _P12_THEN_KEY1, "KEY1": {"error": "unexpected"}},
    # A lambda, as _truncated_json_response is defined further down.
    "truncated_json": {
        None: _P12_THEN_KEY1,
        "KEY1": lambda: _truncated_json_response(),
    },
    "first_dict": {None: {"error": "unexpected"}},
    # Resumed from the saved KEY1, and the server returns KEY1 again.
    "resumed_repeated_key": {"KEY1": _P34_THEN_KEY1},
}

_NON_REQUEST_ERROR_MESSAGES = {
    "repeated_key": (
        2,
        "Previously seen resumeKey returned again: KEY1. The fetch was aborted.",
    ),
    "dict": (2, "CDX API returned unexpected type: dict"),
    "truncated_json": (
        2,
        "CDX API fetch error: Invalid JSON response (max retries reached)",
    ),
    "first_dict": (0, "CDX API returned unexpected type: dict"),
    "resumed_repeated_key": (
        4,
        "resumeKey cycle detected (request side): KEY1. The fetch was aborted.",
    ),
}


@pytest.mark.parametrize(
    "case, no_cache",
    [
        ("repeated_key", False),
        ("repeated_key", True),
        ("dict", False),
        ("dict", True),
        ("truncated_json", False),
        ("truncated_json", True),
        ("first_dict", False),
        ("resumed_repeated_key", False),
    ],
)
def test_resumekey_non_request_error_hints_kept_key(
    tmp_path, monkeypatch, caplog, case, no_cache
):
    cache = tmp_path / "cache.db"
    options = ["--no-cache"] if no_cache else []
    if case == "resumed_repeated_key":
        _make_resumekey_cache(cache, "KEY1", _P[:2])
    monkeypatch.setattr("waygap.time.sleep", MagicMock())

    route = _resumekey_route(_NON_REQUEST_ERRORS[case])
    with caplog.at_level(logging.INFO, logger="waygap"):
        assert _run_resumekey_cli(tmp_path, monkeypatch, route, *options) == 1

    stored, message = _NON_REQUEST_ERROR_MESSAGES[case]
    if no_cache:
        hint = (
            "Re-run the same command to start from the beginning. "
            "Omit --no-cache on future runs to retain progress."
        )
    elif case == "first_dict":
        hint = "Re-run the same command to start from the beginning."
    else:
        hint = "Failed at resumeKey=KEY1. Re-run the same command to resume."
        _, meta = _cache_state(cache)
        assert meta.get("resume_key") == "KEY1"
    assert _error_messages(caplog.records) == [
        f"Fetched rows stored ({stored} unique URLs).",
        message,
        hint,
    ]


@pytest.mark.parametrize("option", ["normal", "refresh", "no_cache"])
@pytest.mark.parametrize("failure", ["rows", "completed", "locked"])
def test_resumekey_cache_write_failure_hints_kept_key(
    tmp_path, monkeypatch, caplog, failure, option
):
    cache = tmp_path / "cache.db"
    temp_dbs = []
    mkstemp = tempfile.mkstemp

    def record_temp_db(**kwargs):
        fd, path = mkstemp(**kwargs)
        temp_dbs.append(path)
        return fd, path

    monkeypatch.setattr(waygap.tempfile, "mkstemp", record_temp_db)
    if failure == "rows":
        insert = waygap.insert_urls

        def store(conn, keys):
            if normalize_key(_P[2]) in keys:
                raise sqlite3.OperationalError("disk full")
            return insert(conn, keys)

        monkeypatch.setattr(waygap, "insert_urls", store)
    else:
        complete = waygap.set_completed

        def set_completed(conn, done=True):
            if done:
                if failure == "locked":
                    error = sqlite3.OperationalError("database table is locked")
                    error.sqlite_errorcode = sqlite3.SQLITE_LOCKED_SHAREDCACHE
                    raise error
                raise sqlite3.OperationalError("disk full")
            complete(conn, done)

        monkeypatch.setattr(waygap, "set_completed", set_completed)

    route = _resumekey_route({None: _P12_THEN_KEY1, "KEY1": _P34_LAST})
    options = [] if option == "normal" else ["--" + option.replace("_", "-")]
    with caplog.at_level(logging.INFO, logger="waygap"):
        assert _run_resumekey_cli(tmp_path, monkeypatch, route, *options) == 1

    used = temp_dbs[0] if option == "no_cache" else cache
    expected = [
        f"Cache database error for {used}: disk full. "
        "If you suspect corruption, use --refresh for a recognized cache or choose a different --cache path."
    ]
    if failure == "locked":
        hint = (
            "Re-run the same command to start from the beginning."
            if option == "no_cache"
            else "Retry with the same cache after the lock is released."
        )
        expected = [
            f"Cache database error for {used}: database table is locked. {hint}"
        ]
    if option == "normal":
        expected.append("To resume, re-run the same command.")
    elif option == "refresh":
        expected.append("To resume, remove --refresh and re-run the command.")
    assert _error_messages(caplog.records) == expected
    if option != "no_cache":
        keys, meta = _cache_state(cache)
        assert meta.get("resume_key") == "KEY1"
        stored = _P[:2] if failure == "rows" else _P[:4]
        assert keys == {normalize_key(u) for u in stored}


@pytest.mark.parametrize(
    "resumekey_v, resume_key",
    [
        (None, None),
        (RESUMEKEY_FETCH_VERSION, None),
        ("2", "KEY1"),
        ("3", "KEY1"),
        ("4", "KEY1"),
        ("5", "KEY1"),
    ],
)
def test_rerun_without_verified_key_starts_from_beginning(
    tmp_path, monkeypatch, resumekey_v, resume_key
):
    cache = tmp_path / "cache.db"
    conn = open_db(str(cache))
    try:
        meta = {
            **expected_meta(TARGET, {}, None),
            "completed": "0",
            "mode": "resumekey",
        }
        if resumekey_v is not None:
            meta["resumekey_v"] = resumekey_v
        if resume_key is not None:
            meta["resume_key"] = resume_key
        write_meta(conn, meta)
        insert_urls(conn, [normalize_key("http://example.com/old")])
    finally:
        conn.close()
    sent: list[str | None] = []

    def get(url, params=None, headers=None, timeout=None):
        params = params or {}
        if "showNumPages" in params:
            sent.append("showNumPages")
            return _no_pagination_response()
        sent.append(params.get("resumeKey"))
        return _resumekey_json_response([["original"], [_P[2]]])

    assert _run_resumekey_cli(tmp_path, monkeypatch, get) == 0

    assert sent == ["showNumPages", None]
    keys, meta = _cache_state(cache)
    assert keys == {normalize_key(u) for u in ["http://example.com/old", _P[2]]}
    assert meta["completed"] == "1"
    assert meta["resumekey_v"] == RESUMEKEY_FETCH_VERSION


@pytest.mark.parametrize("fail", [False, True])
@pytest.mark.parametrize("resumed", [False, True])
def test_resumekey_progress_and_logs_count_unique_urls(
    tmp_path, monkeypatch, caplog, resumed, fail
):
    cache = tmp_path / "cache.db"
    if resumed:
        _make_resumekey_cache(cache, "KEY1", _P[:2])
    # Each HTTP 200 capture of a URL comes back as its own row.
    after_key1 = [["original"], [_P[1]], [_P[2]], [_P[2]], [_P[2]], [_P[3]]]
    responses: dict[str | None, object] = {
        None: [["original"], [_P[0]], [_P[0]], [_P[1]], [], ["KEY1"]],
        "KEY1": after_key1,
    }
    if fail:
        responses["KEY1"] = [*after_key1, [], ["KEY2"]]
        responses["KEY2"] = {"error": "unexpected"}
    session = MagicMock()
    session.get.side_effect = _resumekey_route(responses)
    monkeypatch.setattr("requests.Session", MagicMock(return_value=session))

    with (
        patch("waygap.tqdm") as progress,
        caplog.at_level(logging.INFO, logger="waygap"),
    ):
        if fail:
            with pytest.raises(CDXAPIError):
                ensure_archived_db(TARGET, str(cache))
        else:
            ensure_archived_db(TARGET, str(cache))

    bar_options = progress.call_args.kwargs
    bar = progress.return_value.__enter__.return_value
    updates = sum(call.args[0] for call in bar.update.call_args_list)
    assert bar_options.get("initial", 0) + updates == 4
    assert bar_options["unit"] == "url"
    if fail:
        assert "Fetched rows stored (4 unique URLs)." in caplog.messages
    else:
        assert "All chunks fetched successfully (4 unique URLs)" in caplog.messages


def _run_failed_page_cli(tmp_path, monkeypatch, failed_page, *options, in_page=False):
    def get(url, params, **kwargs):
        if "showNumPages" in params:
            return _json_response(failed_page + 1)
        page = params["page"]
        if page < failed_page:
            return _json_response([["original"], [_P[page]]])
        if in_page and "resumeKey" not in params:
            return _json_response([["original"], [_P[page]], [], ["K1"]])
        raise requests.ConnectionError("down")

    with (
        patch("waygap._pause"),
        patch("waygap.mark_page_done", wraps=mark_page_done) as saved,
        _join_new_threads(),
    ):
        code = _run_resumekey_cli(
            tmp_path, monkeypatch, get, "--workers", "1", *options
        )
    assert code == 1
    assert [c.args[1] for c in saved.call_args_list] == list(range(failed_page))


@pytest.mark.parametrize("failed_page", [0, 1])
def test_page_request_hint_normal(tmp_path, monkeypatch, caplog, failed_page):
    _run_failed_page_cli(tmp_path, monkeypatch, failed_page)
    assert _error_messages(caplog.records) == [
        "CDX API fetch error (max retries reached): down",
        "Re-run the same command. If any progress was saved, the fetch will resume from there.",
    ]


def test_page_request_hint_refresh(tmp_path, monkeypatch, caplog):
    _run_failed_page_cli(tmp_path, monkeypatch, 1, "--refresh", in_page=True)
    assert _error_messages(caplog.records) == [
        "CDX API fetch error (max retries reached): down",
        "Remove --refresh and re-run the command. "
        "If any progress was saved, the fetch will resume from there.",
    ]


@pytest.mark.parametrize("options", [("--no-cache",), ("--no-cache", "--refresh")])
def test_page_request_hint_no_cache(tmp_path, monkeypatch, caplog, options):
    _run_failed_page_cli(tmp_path, monkeypatch, 1, *options)
    assert _error_messages(caplog.records) == [
        "CDX API fetch error (max retries reached): down",
        "No progress was saved because you used --no-cache. "
        "Re-run the same command to start from the beginning.",
    ]


def test_pagination_cache_error_ignores_old_resume_key(tmp_path, monkeypatch, caplog):
    cache = tmp_path / "cache.db"
    _make_resumekey_cache(cache, "KEY1", _P[:2])
    conn = open_db(str(cache))
    try:
        write_meta(conn, {"mode": "pagination", "num_pages": "1"})
    finally:
        conn.close()
    sent = []

    def get(url, params=None, headers=None, timeout=None):
        params = params or {}
        sent.append(dict(params))
        if "showNumPages" in params:
            return _json_response(1)
        return _json_response([["original"], [_P[2]]])

    monkeypatch.setattr(
        waygap,
        "insert_urls",
        MagicMock(side_effect=sqlite3.OperationalError("disk full")),
    )
    with _join_new_threads(), caplog.at_level(logging.INFO, logger="waygap"):
        assert _run_resumekey_cli(tmp_path, monkeypatch, get, "--workers", "1") == 1

    assert "showNumPages" in sent[0]
    assert [p.get("page") for p in sent[1:]] == [0]
    assert not any("resumeKey" in p for p in sent)
    assert _error_messages(caplog.records) == [
        f"Cache database error for {cache}: disk full. "
        "If you suspect corruption, use --refresh for a recognized cache or choose a different --cache path."
    ]
    _, meta = _cache_state(cache)
    assert meta.get("resume_key") == "KEY1"
    assert meta["mode"] == "pagination"


def test_mixed_case_json_content_type_needs_no_retry():
    response = _json_response([["original"]])
    response.headers["Content-Type"] = "Application/JSON; charset=utf-8"
    session = MagicMock()
    session.get.return_value = response

    with patch("waygap._CDX_LIMITER"), patch("waygap.time.sleep") as sleep:
        result = _get_with_retries(session, "https://example.invalid/", {}, {})

    assert result is response
    session.get.assert_called_once()
    sleep.assert_not_called()


def test_whitespace_only_json_body_is_treated_as_empty():
    text = " \t\n"
    response = MagicMock()
    response.headers = {"Content-Type": "application/json"}
    response.content = text.encode("utf-8")
    response.text = text
    response.json.side_effect = requests.exceptions.JSONDecodeError(
        "Expecting value", text, len(text)
    )

    assert waygap._json_body_problem(response) == "Non-JSON or empty response"


def _empty_200_response():
    """A 200 JSON response with an empty body."""
    m = MagicMock()
    m.status_code = 200
    m.headers = {"Content-Type": "application/json"}
    m.content = b""
    m.text = ""
    m.raise_for_status.return_value = None
    return m


def _truncated_json_response():
    """A 200 JSON response whose body was cut off partway."""
    text = '[["original"],["http://a.example/"'
    m = MagicMock()
    m.status_code = 200
    m.headers = {"Content-Type": "application/json"}
    m.content = text.encode("utf-8")
    m.text = text
    m.json.side_effect = requests.exceptions.JSONDecodeError(
        "Expecting ',' delimiter", text, 34
    )
    m.raise_for_status.return_value = None
    return m


_TEMPORARY_FAILURES = {
    "500": lambda: _status_response(500),
    "502": lambda: _status_response(502),
    "503": lambda: _status_response(503),
    "504": lambda: _status_response(504),
    "connection_error": lambda: requests.exceptions.ConnectionError("refused"),
    "timeout": lambda: requests.exceptions.ReadTimeout("timed out"),
    "dropped": lambda: requests.exceptions.ChunkedEncodingError("Connection broken"),
    "empty_200": _empty_200_response,
    "html_200": _html_response,
    "truncated_json_200": _truncated_json_response,
}


@pytest.mark.parametrize("failure", list(_TEMPORARY_FAILURES))
@pytest.mark.parametrize("failures", [5, 6], ids=["5_failures", "6_failures"])
def test_temporary_failure_retried_5_times(monkeypatch, caplog, failure, failures):
    ok = _json_response([["original"]])
    session = MagicMock()
    session.get.side_effect = [
        _TEMPORARY_FAILURES[failure]() for _ in range(failures)
    ] + [ok]
    sleep = MagicMock()
    limiter = MagicMock()
    monkeypatch.setattr("waygap.time.sleep", sleep)
    monkeypatch.setattr(waygap, "_CDX_LIMITER", limiter)

    with caplog.at_level(logging.INFO, logger="waygap"):
        if failures == 5:
            assert _get_with_retries(session, "https://example.invalid/", {}, {}) is ok
        else:
            with pytest.raises(CDXAPIError, match=re.escape("(max retries reached)")):
                _get_with_retries(session, "https://example.invalid/", {}, {})

    assert session.get.call_count == 6
    assert [c.args[0] for c in sleep.call_args_list] == [10, 20, 40, 80, 160]
    limiter.pause.assert_not_called()
    events = []
    for record in caplog.records:
        message = record.getMessage()
        events += [
            f"attempt {n}" for n in re.findall(r"\(attempt (\d+/\d+)\)", message)
        ]
        if message.startswith("Retrying in"):
            events.append(f"{record.levelname}: {message}")
    expected = []
    for n, wait in zip(range(1, 6), (10, 20, 40, 80, 160), strict=True):
        expected += [f"attempt {n}/6", f"INFO: Retrying in {wait} s"]
    if failures == 6:
        expected.append("attempt 6/6")
    assert events == expected


@pytest.mark.parametrize(
    ("failing", "failure"),
    [
        ("showNumPages", lambda: _status_response(503)),
        ("page", lambda: _status_response(504)),
        (
            "resumeKey",
            lambda: requests.exceptions.ChunkedEncodingError("Connection broken"),
        ),
        ("page", _truncated_json_response),
        ("resumeKey", _truncated_json_response),
    ],
    ids=[
        "showNumPages_503",
        "page_504",
        "resumeKey_dropped",
        "page_truncated_json",
        "resumeKey_truncated_json",
    ],
)
def test_fetch_completes_after_5_failures(tmp_path, monkeypatch, failing, failure):
    archived = "http://example.com/a"
    missing = "http://example.com/b"
    sent = []

    def get(url, params=None, headers=None, timeout=None):
        params = params or {}
        if "showNumPages" in params:
            kind = "showNumPages"
        elif "page" in params:
            kind = "page"
        else:
            kind = "resumeKey"
        sent.append(kind)
        if kind == failing and sent.count(kind) <= 5:
            outcome = failure()
            if isinstance(outcome, Exception):
                raise outcome
            return outcome
        if kind == "showNumPages":
            if failing == "resumeKey":
                return _no_pagination_response()
            return _json_response(1)
        if kind == "resumeKey":
            return _resumekey_json_response([["original"], [archived]])
        return _json_response([["original"], [archived]])

    session = MagicMock()
    session.get.side_effect = get
    monkeypatch.setattr("requests.Session", MagicMock(return_value=session))
    monkeypatch.setattr(waygap, "_pause", MagicMock())
    input_file = tmp_path / "urls.txt"
    input_file.write_text(f"{archived}\n{missing}\n", encoding="utf-8")
    output = tmp_path / "not_archived.txt"
    cache = tmp_path / "cache.db"
    monkeypatch.setattr(
        "sys.argv",
        [
            "waygap.py",
            TARGET,
            "--input",
            str(input_file),
            "--output",
            str(output),
            "--cache",
            str(cache),
        ],
    )

    assert main() == 0

    assert sent.count(failing) == 6
    with contextlib.closing(sqlite3.connect(cache)) as conn:
        assert read_meta(conn)["completed"] == "1"
    assert output.read_text(encoding="utf-8").splitlines() == [missing]


@pytest.mark.parametrize("status", [403, 404, 501])
@pytest.mark.parametrize(
    ("outages", "sends", "sleeps", "attempts"),
    [
        (0, 3, [1, 2], ["1/3", "2/3", "3/3"]),
        (1, 3, [10, 2], ["2/3", "3/3"]),
        (3, 4, [10, 20, 40], ["4/4"]),
    ],
    ids=["no_503", "one_503", "three_503"],
)
def test_other_errors_keep_2_retries(
    monkeypatch, caplog, status, outages, sends, sleeps, attempts
):
    session = MagicMock()
    session.get.side_effect = (
        [_status_response(503) for _ in range(outages)]
        + [_status_response(status) for _ in range(3)]
        + [_json_response([["original"]])]
    )
    sleep = MagicMock()
    monkeypatch.setattr("waygap.time.sleep", sleep)

    with (
        caplog.at_level(logging.WARNING, logger="waygap"),
        pytest.raises(CDXAPIError, match=re.escape("(max retries reached)")),
    ):
        _get_with_retries(session, "https://example.invalid/", {}, {})

    assert session.get.call_count == sends
    assert [c.args[0] for c in sleep.call_args_list] == sleeps
    assert [
        n
        for record in caplog.records
        if f"{status} Client Error" in record.getMessage()
        for n in re.findall(r"\(attempt (\d+/\d+)\)", record.getMessage())
    ] == attempts


@pytest.mark.parametrize(
    "options",
    [
        ["--ref"],
        ["--no-c"],
        ["--work", "1"],
        ["--lim", "10"],
        ["--batch-s", "1"],
    ],
)
def test_long_option_prefixes_stop_before_cache_work(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], options: list[str]
):
    input_file = tmp_path / "urls.txt"
    input_file.write_text("https://example.com/a\n", encoding="utf-8")
    cache_file = tmp_path / "cache.db"
    cache_file.write_bytes(b"existing cache")
    output_file = tmp_path / "missing.txt"
    arguments = [
        "waygap",
        "https://example.com/*",
        "--input",
        str(input_file),
        "--cache",
        str(cache_file),
        "--output",
        str(output_file),
        *options,
    ]
    with (
        patch("sys.argv", arguments),
        patch(
            "waygap.ensure_archived_db", side_effect=AssertionError("fetch started")
        ) as fetch,
        patch(
            "waygap.tempfile.mkstemp",
            side_effect=AssertionError("temporary cache created"),
        ) as temporary,
        pytest.raises(SystemExit) as caught,
    ):
        waygap.main()
    assert caught.value.code == 2
    assert "unrecognized arguments" in capsys.readouterr().err
    fetch.assert_not_called()
    temporary.assert_not_called()
    assert cache_file.read_bytes() == b"existing cache"
    assert not output_file.exists()


@pytest.mark.parametrize("option", ["--refresh", "--no-cache"])
def test_exact_cache_options_still_reach_fetch(tmp_path: Path, option: str):
    input_file = tmp_path / "urls.txt"
    input_file.write_text("https://example.com/a\n", encoding="utf-8")
    with (
        patch(
            "sys.argv",
            ["waygap", "https://example.com/*", "--input", str(input_file), option],
        ),
        patch(
            "waygap.ensure_archived_db", side_effect=CacheError("offline stop")
        ) as fetch,
    ):
        assert waygap.main() == 1
    fetch.assert_called_once()


@pytest.mark.parametrize("resumed", [False, True])
@pytest.mark.parametrize(
    ("options", "limit"), [([], 100000), (["--limit", "500"], 500)]
)
def test_resumekey_requests_send_limit(tmp_path, resumed, options, limit):
    cache = tmp_path / "cache.db"
    input_file = tmp_path / "urls.txt"
    input_file.write_text("http://a.example/\n", encoding="utf-8")
    argv = [
        "waygap.py",
        TARGET,
        "--input",
        str(input_file),
        "--output",
        str(tmp_path / "not_archived.txt"),
        "--cache",
        str(cache),
        *options,
    ]
    if resumed:
        _make_resumekey_cache(cache, "KEY1", [])
    chunks = [
        [["original"], ["http://a.example/"], [], ["KEY2"]],
        [["original"], ["http://b.example/"]],
    ]
    sent: list[tuple[str | None, int | None]] = []

    def route(url, params=None, headers=None, timeout=None):
        params = params or {}
        if "showNumPages" in params:
            return _no_pagination_response()
        sent.append((params.get("resumeKey"), params.get("limit")))
        return _resumekey_json_response(chunks[len(sent) - 1])

    with patch("requests.Session") as session, patch("sys.argv", argv):
        session.return_value.get.side_effect = route
        assert main() == 0
    assert sent == [("KEY1" if resumed else None, limit), ("KEY2", limit)]


@pytest.mark.parametrize("mode", ["pagination", "resumekey"])
@pytest.mark.parametrize(("saved", "requested"), [(None, 5), (5, None), (5, 10)])
def test_completed_cache_ignores_page_size(
    tmp_path, monkeypatch, mode, saved, requested
):
    cache = tmp_path / "cache.db"
    with contextlib.closing(open_db(str(cache))) as conn:
        write_meta(conn, {**expected_meta(TARGET, {}, saved), "mode": mode})
        if mode == "resumekey":
            write_meta(conn, {"resumekey_v": RESUMEKEY_FETCH_VERSION})
        else:
            mark_page_done(conn, 0)
        insert_urls(conn, [normalize_key(_P[0])])
        waygap.set_completed(conn)
    before = cache.read_bytes()
    options = [] if requested is None else ["--page-size", str(requested)]
    get = MagicMock()
    assert _run_resumekey_cli(tmp_path, monkeypatch, get, *options, urls=_P[:2]) == 0
    get.assert_not_called()
    output = (tmp_path / "not_archived.txt").read_text(encoding="utf-8")
    assert output.splitlines() == [_P[1]]
    assert cache.read_bytes() == before


@pytest.mark.parametrize("has_pages", [False, True])
@pytest.mark.parametrize(
    ("mode", "completed", "version"),
    [
        ("pagination", False, None),
        ("resumekey", False, RESUMEKEY_FETCH_VERSION),
        ("resumekey", True, "old"),
        ("resumekey", True, None),
    ],
)
def test_page_size_mismatch_blocks_fetch(
    tmp_path, monkeypatch, caplog, has_pages, mode, completed, version
):
    cache = tmp_path / "cache.db"
    with contextlib.closing(open_db(str(cache))) as conn:
        write_meta(
            conn,
            {
                **expected_meta(TARGET, {}, 5),
                "mode": mode,
                "completed": str(int(completed)),
            },
        )
        if version is not None:
            write_meta(conn, {"resumekey_v": version})
        if has_pages:
            mark_page_done(conn, 0)
        insert_urls(conn, [normalize_key(_P[0])])
    before = cache.read_bytes()
    get = MagicMock()
    assert _run_resumekey_cli(tmp_path, monkeypatch, get, "--page-size", "10") == 1
    assert "different settings" in caplog.text
    get.assert_not_called()
    assert cache.read_bytes() == before


@pytest.mark.parametrize("completed", [False, True])
@pytest.mark.parametrize(
    "change", ["target", "profile", "missing_size", "schema", "filter", "fl", "shape"]
)
@pytest.mark.parametrize("size", [None, 10])
def test_incompatible_cache_requires_refresh(
    tmp_path, monkeypatch, completed, change, size
):
    cache = tmp_path / "cache.db"
    conn = open_db(str(cache))
    write_meta(
        conn,
        {
            **expected_meta(TARGET, {}, None),
            "completed": str(int(completed)),
            "mode": "resumekey",
            "resume_key": "saved-key",
            "resumekey_v": RESUMEKEY_FETCH_VERSION,
        },
    )
    insert_urls(conn, [normalize_key("https://example.com/retained")])
    mark_page_done(conn, 0)
    if change in {"schema", "filter", "fl"}:
        write_meta(conn, {"schema_v" if change == "schema" else change: "old"})
    if change == "missing_size":
        with conn:
            conn.execute("DELETE FROM meta WHERE k='page_size'")
    if change == "shape":
        conn.execute("ALTER TABLE archived RENAME COLUMN key TO url")
        conn.commit()
    conn.close()
    before = cache.read_bytes()
    session = MagicMock()
    monkeypatch.setattr(waygap, "make_session", session)
    monkeypatch.setattr(waygap, "get_num_pages", MagicMock(return_value=None))
    monkeypatch.setattr(
        waygap, "fetch_resumekey_rows", MagicMock(return_value=iter(()))
    )
    target = "https://other.example/*" if change == "target" else TARGET
    opts = build_key_opts(True, False) if change == "profile" else {}
    with pytest.raises(CacheError, match="--refresh") as error:
        ensure_archived_db(target, str(cache), key_opts=opts, page_size=size)
    message = str(error.value)
    assert "different --cache" in message and "recognized" in message
    if change in {"target", "profile", "missing_size"}:
        assert "different settings" in message
        assert message.index("same settings") < message.index("--refresh")
        if change == "target" and size is None:
            assert f"target_url: saved={TARGET!r}, requested={target!r}" in message
            assert "key_profile:" not in message
            assert "page_size:" not in message
    else:
        assert "different format" in message
        assert "cannot use" in message
    assert "--cache" in message
    session.assert_not_called()
    assert cache.read_bytes() == before


def _assert_rejected_cache(tmp_path, monkeypatch, caplog, journal_mode):
    cache = tmp_path / "cache.db"
    output = tmp_path / "not_archived.txt"
    archived = tmp_path / "archived.txt"
    before = cache.read_bytes()
    previous = output.read_bytes() if output.exists() else None
    get = MagicMock(side_effect=_resumekey_route({None: [["original"], [_P[0]]]}))
    with caplog.at_level(logging.ERROR, logger="waygap"):
        rc = _run_resumekey_cli(
            tmp_path, monkeypatch, get, "--output-archived", str(archived)
        )
    assert rc == 1
    assert str(cache) in caplog.text
    assert "missing required" in caplog.text
    assert "different --cache" in caplog.text
    assert "--refresh" not in caplog.text
    get.assert_not_called()
    assert not archived.exists()
    if previous is None:
        assert not output.exists()
    else:
        assert output.read_bytes() == previous
    assert cache.read_bytes() == before
    with contextlib.closing(sqlite3.connect(cache)) as conn:
        assert conn.execute("PRAGMA journal_mode").fetchone() == (journal_mode,)


@pytest.mark.parametrize("journal_mode", ["delete", "wal"])
def test_cli_unrelated_sqlite(tmp_path, monkeypatch, caplog, journal_mode):
    with contextlib.closing(sqlite3.connect(tmp_path / "cache.db")) as conn:
        assert conn.execute(f"PRAGMA journal_mode={journal_mode}").fetchone() == (
            journal_mode,
        )
        conn.execute("CREATE TABLE items(id INTEGER)")
    _assert_rejected_cache(tmp_path, monkeypatch, caplog, journal_mode)


@pytest.fixture
def completed_cache(tmp_path):
    cache = tmp_path / "cache.db"
    with contextlib.closing(open_db(str(cache))) as conn:
        write_meta(conn, {**expected_meta(TARGET, {}, None), "mode": "pagination"})
        mark_page_done(conn, 0)
        insert_urls(conn, [normalize_key(_P[0])])
        waygap.set_completed(conn)
    return cache


@pytest.mark.parametrize("table", ["meta", "archived", "pages_done"])
def test_cli_missing_cache_table(tmp_path, monkeypatch, caplog, completed_cache, table):
    with contextlib.closing(sqlite3.connect(completed_cache)) as conn:
        conn.execute(f"DROP TABLE {table}")
    (tmp_path / "not_archived.txt").write_bytes(b"previous result\n")
    _assert_rejected_cache(tmp_path, monkeypatch, caplog, "delete")


def test_cli_reuse_intact_cache(tmp_path, monkeypatch, completed_cache):
    get = MagicMock()
    assert _run_resumekey_cli(tmp_path, monkeypatch, get, cache=completed_cache) == 0
    get.assert_not_called()
    assert (tmp_path / "not_archived.txt").read_bytes() == b""


_CACHE_TARGET = "https://example.com/*"


@pytest.fixture
def refresh_cli(tmp_path, monkeypatch, caplog):
    monkeypatch.chdir(tmp_path)
    Path("urls.txt").write_text("https://example.com/\n", encoding="utf-8")

    def snapshot():
        return {
            p: p.readlink() if p.is_symlink() else p.read_bytes()
            for p in tmp_path.iterdir()
        }

    def run(cache, *options, refresh=True, reject=None, get=None, status=0):
        caplog.clear()
        argv = ["waygap", _CACHE_TARGET, "--input", "urls.txt"]
        if cache is None:
            cache = Path("archived_cdx.db")
        else:
            argv.extend(["--cache", str(cache)])
        if refresh:
            argv.append("--refresh")
        monkeypatch.setattr("sys.argv", [*argv, *options])
        if get is None:
            get = MagicMock(
                side_effect=_resumekey_route({None: [["original"], [_P[1]]]})
            )
        monkeypatch.setattr(
            "requests.Session", MagicMock(return_value=MagicMock(get=get))
        )
        before = snapshot() if reject else {}
        with (
            caplog.at_level(logging.INFO, logger="waygap"),
            patch("os.remove", wraps=os.remove) as remove,
        ):
            assert main() == (1 if reject else status)
        if reject:
            get.assert_not_called()
            assert snapshot() == before
            assert not any(
                Path(c.args[0]).absolute() in before for c in remove.call_args_list
            )
            assert "Removing existing cache" not in caplog.text
            assert str(cache) in caplog.text
            assert reject in caplog.text
            assert "different --cache" in caplog.text
            assert "--refresh" not in caplog.text
            assert "retry" not in caplog.text.lower()
        elif refresh:
            get.assert_called()
            if "--no-cache" not in options:
                keys, meta = _cache_state(cache)
                assert keys == {normalize_key(_P[1])}
                assert meta["completed"] == "1"
                assert "resume_key" not in meta
        return get

    return run


@pytest.mark.parametrize("default", [False, True])
@pytest.mark.parametrize(
    "kind",
    ["text", "delete", "wal", "meta", "archived", "pages_done", "truncated", "denied"],
)
def test_refresh_rejects_unrecognized_file(refresh_cli, kind, default):
    cache = Path("archived_cdx.db" if default else "other.txt")
    reason = "missing required tables"
    if kind in {"text", "truncated"}:
        _write_unreadable_cache(cache, kind)
        reason = "cannot read"
    elif kind in {"delete", "wal"}:
        with contextlib.closing(sqlite3.connect(cache)) as conn:
            assert conn.execute(f"PRAGMA journal_mode={kind}").fetchone() == (kind,)
            conn.execute("CREATE TABLE items(id)")
    elif kind == "denied":
        open_db(str(cache)).close()
        reason = "access denied"
    else:
        with contextlib.closing(open_db(str(cache))) as conn:
            conn.execute(f"DROP TABLE {kind}")

    options = []
    if kind != "text":
        Path("not_archived.txt").write_bytes(b"previous result\n")
        options = ["--output-archived", "archived.txt"]
    sidecars_at_close = []

    class InspectionConnection(sqlite3.Connection):
        def close(self):
            sidecars_at_close.append(list(cache.parent.glob(f"{cache.name}-*")))
            super().close()

    connect = sqlite3.connect
    with patch("sqlite3.connect", wraps=connect) as mocked:
        if kind == "denied":
            mocked.side_effect = sqlite3.OperationalError("access denied")
        elif kind == "wal":
            mocked.side_effect = lambda *a, **kw: connect(
                *a, factory=InspectionConnection, **kw
            )
        refresh_cli(None if default else cache, *options, reject=reason)
    if kind == "wal":
        assert sidecars_at_close == [[]]


@pytest.mark.parametrize(
    "kind", ["different", "extra_column", "internal", "extra_table"]
)
def test_refresh_table_set(refresh_cli, kind):
    cache = Path("other #%.db")
    with contextlib.closing(sqlite3.connect(cache)) as conn:
        if kind == "different":
            for table in ("meta", "archived", "pages_done"):
                conn.execute(f"CREATE TABLE {table}(id)")
        else:
            conn.execute("CREATE TABLE MeTa(k, v, extra)")
            conn.execute("CREATE TABLE ARCHIVED(key, extra)")
            conn.execute("CREATE TABLE Pages_Done(page, extra)")
        if kind == "internal":
            conn.execute("ANALYZE")
            assert conn.execute("SELECT * FROM sqlite_stat1").fetchall() == []
        elif kind == "extra_table":
            conn.execute("CREATE TABLE items(id)")
    refresh_cli(cache, reject="items" if kind == "extra_table" else None)


def test_refresh_preserves_empty_file(refresh_cli):
    cache = Path("empty.db")
    cache.touch()
    refresh_cli(cache, reject="empty file")


def _cache_pages(url, params, **kwargs):
    if "showNumPages" in params:
        return _json_response(3)
    return _json_response([["original"], [_P[1]]])


@pytest.mark.parametrize(
    "kind",
    [
        "absent",
        "initialized",
        "pagination",
        "resumekey",
        "completed",
        "target",
        "settings",
        "version",
        "legacy",
    ],
)
def test_refresh_supported_paths(refresh_cli, kind):
    cache = Path("cache.db")
    if kind == "initialized":
        open_db(str(cache)).close()
    elif kind != "absent":
        with contextlib.closing(open_db(str(cache))) as conn:
            meta = expected_meta(_CACHE_TARGET, {}, None)
            if kind == "target":
                meta["target_url"] = "https://other.example/*"
            elif kind == "settings":
                meta["key_profile"] = key_profile(build_key_opts(True, False))
            elif kind == "version":
                meta["schema_v"] = "old"
            elif kind == "pagination":
                meta.update(mode=kind, num_pages="3")
                mark_page_done(conn, 0)
                mark_page_done(conn, 1)
            elif kind == "resumekey":
                meta.update(
                    mode=kind, resume_key="KEY1", resumekey_v=RESUMEKEY_FETCH_VERSION
                )
            write_meta(conn, meta)
            insert_urls(conn, [normalize_key(_P[0])])
            waygap.set_completed(conn, kind not in {"pagination", "resumekey"})
            if kind == "legacy":
                conn.execute("ALTER TABLE archived RENAME COLUMN key TO url")
    pages = MagicMock(side_effect=_cache_pages) if kind == "pagination" else None
    get = refresh_cli(cache, get=pages)
    requests_sent = [call.kwargs["params"] for call in get.call_args_list]
    assert "showNumPages" in requests_sent[0]
    assert all("resumeKey" not in params for params in requests_sent)
    if kind == "pagination":
        assert sorted(p["page"] for p in requests_sent[1:]) == [0, 1, 2]


def test_cache_text_with_and_without_no_cache(refresh_cli):
    cache = Path("other.txt")
    cache.write_bytes(b"keep me\n")
    with patch("waygap.ensure_archived_db", wraps=ensure_archived_db) as ensure:
        refresh_cli(cache, "--no-cache")
    temp = Path(ensure.call_args.args[1])
    assert temp != cache and not temp.exists()
    assert cache.read_bytes() == b"keep me\n"
    refresh_cli(cache, refresh=False, reject="cannot read")


def test_refresh_after_damaged_cache_backup(refresh_cli):
    cache = Path("damaged.db")
    open_db(str(cache)).close()
    damaged = b"X" * 16 + cache.read_bytes()[16:]
    cache.write_bytes(damaged)
    refresh_cli(cache, reject="cannot read")
    backup = cache.rename("damaged.db.bak")
    refresh_cli(cache)
    assert backup.read_bytes() == damaged


def _cache_link(target):
    link = Path("link.db")
    try:
        link.symlink_to(target)
    except OSError as error:
        pytest.skip(f"cannot create symlinks: {error}")
    return link


@pytest.mark.parametrize("suffix", ["-wal", "-journal", "-shm"])
@pytest.mark.parametrize("content", [b"", b"pending"])
@pytest.mark.parametrize("kind", ["current", "empty", "absent"])
@pytest.mark.parametrize("location", ["direct", "link", "target"])
def test_refresh_preserves_sidecars(refresh_cli, suffix, content, kind, location):
    cache = Path("cache.db")
    if kind == "current":
        open_db(str(cache)).close()
    elif kind == "empty":
        cache.touch()
    path = cache if location == "direct" else _cache_link(cache)
    base = path if location == "link" else cache
    Path(f"{base}{suffix}").write_bytes(content)
    reason = (
        "broken symbolic link" if location != "direct" and kind == "absent" else suffix
    )
    with patch("sqlite3.connect", wraps=sqlite3.connect) as connect:
        refresh_cli(path, reject=reason)
    connect.assert_not_called()


@pytest.mark.parametrize("kind", ["fifo", "current", "empty", "text", "dangling"])
def test_refresh_special_and_symlink_paths(refresh_cli, kind):
    if kind == "fifo":
        cache = Path("link.db")
        cache.touch()
        fifo = os.stat_result((stat.S_IFIFO, *cache.stat()[1:]))

        def mock_fifo(original):
            def check(path, *args, **kwargs):
                if path == str(cache) or path == cache:
                    return fifo
                return original(path, *args, **kwargs)

            return check

        with (
            patch("os.stat", mock_fifo(os.stat)),
            patch("os.lstat", mock_fifo(os.lstat)),
            patch(
                "sqlite3.connect", side_effect=sqlite3.OperationalError("opened FIFO")
            ) as connect,
        ):
            refresh_cli(cache, reject="regular file")
        connect.assert_not_called()
        return

    target = Path("target.db")
    if kind == "current":
        open_db(str(target)).close()
    elif kind == "empty":
        target.touch()
    elif kind == "text":
        target.write_bytes(b"keep me\n")
    link = _cache_link(target)
    before = target.read_bytes() if target.exists() else None
    reasons = {
        "empty": "empty file",
        "text": "cannot read",
        "dangling": "broken symbolic link",
    }
    refresh_cli(link, reject=reasons.get(kind))
    if kind == "current":
        assert not link.is_symlink()
    else:
        assert link.is_symlink() and link.readlink() == target
    assert (target.read_bytes() if target.exists() else None) == before


@pytest.mark.parametrize(
    ("prefix", "uri_prefix"),
    [
        (r"\\server\share", "file:////server/share/"),
        (r"\\?\UNC\server\share", "file:////%3F/UNC/server/share/"),
    ],
)
@pytest.mark.parametrize("result", ["match", "mismatch", "missing", "empty", "error"])
def test_refresh_unc_target(refresh_cli, prefix, uri_prefix, result):
    cache = Path("cache.db")
    open_db(str(cache)).close()
    other = Path("other.db")
    open_db(str(other)).close()
    target = PureWindowsPath(prefix, "保存 #%.db")
    resolve = Path.resolve
    connect = sqlite3.connect
    inspection = MagicMock(spec=sqlite3.Connection)
    uris = []

    def resolve_cache(path, strict=False):
        if path == cache and strict:
            return target
        return resolve(path, strict=strict)

    def open_local(path, **kwargs):
        if not kwargs.get("uri"):
            return connect(path, **kwargs)
        uris.append(path)
        local = connect(other if result == "mismatch" else cache)

        def execute(sql):
            if sql.lower().startswith("pragma database_list"):
                if result == "missing":
                    return iter([])
                if result == "empty":
                    return iter([(0, "main", "")])
            return local.execute(sql)

        inspection.execute.side_effect = execute
        inspection.close.side_effect = local.close
        return inspection

    with (
        patch.object(Path, "resolve", resolve_cache),
        patch("waygap._lstat_if_present", return_value=None) as inspect,
        patch("sqlite3.connect", side_effect=open_local),
        patch("os.path.samefile", wraps=os.path.samefile) as samefile,
    ):
        info = cache.lstat()
        inspect.side_effect = lambda path: info if path == str(cache) else None
        if result == "error":
            samefile.side_effect = PermissionError("access denied")
        reason = {"match": None, "error": "access denied"}.get(
            result, "inspection target"
        )
        refresh_cli(cache, reject=reason)
    inspection.close.assert_called_once()
    (uri,) = uris
    assert uri == f"{uri_prefix}%E4%BF%9D%E5%AD%98%20%23%25.db?mode=ro&immutable=1"
    assert unquote(uri.removeprefix("file://").split("?")[0]) == target.as_posix()


@pytest.mark.skipif(os.name != "nt", reason="Windows extended drive path")
@pytest.mark.parametrize("kind", ["cache", "extra_table", "sidecar", "text"])
def test_refresh_extended_local_path(tmp_path, refresh_cli, kind):
    cache = tmp_path / "保存 #%.db"
    target = Path("\\\\?\\" + str(cache))
    if kind == "text":
        cache.write_bytes(b"keep me\n")
    else:
        with contextlib.closing(open_db(str(cache))) as conn:
            insert_urls(conn, [normalize_key(_P[0])])
            if kind == "extra_table":
                conn.execute("CREATE TABLE items(id)")
        if kind == "sidecar":
            Path(f"{cache}-shm").touch()
    reasons = {"extra_table": "items", "sidecar": "-shm", "text": "cannot read"}
    refresh_cli(target, reject=reasons.get(kind))


@pytest.fixture
def https_cache(refresh_cli):
    cache = Path("cache.db")
    with contextlib.closing(open_db(str(cache))) as conn:
        write_meta(
            conn,
            {
                **expected_meta(_CACHE_TARGET, {}, None),
                "mode": "pagination",
                "num_pages": "2",
                "completed": "0",
            },
        )
        insert_urls(conn, [normalize_key("https://example.com/")])
        mark_page_done(conn, 0)
        mark_page_done(conn, 1)
    return cache


@pytest.mark.parametrize("completed", [False, True])
def test_cache_without_page_column(https_cache, refresh_cli, caplog, completed):
    with contextlib.closing(sqlite3.connect(https_cache)) as conn:
        waygap.set_completed(conn, completed)
        conn.execute("ALTER TABLE pages_done RENAME COLUMN page TO id")
    before = https_cache.read_bytes()
    get = refresh_cli(
        https_cache,
        refresh=False,
        get=MagicMock(side_effect=_cache_pages),
        status=0 if completed else 1,
    )
    if completed:
        get.assert_not_called()
        assert Path("not_archived.txt").read_bytes() == b""
    else:
        get.assert_called_once()
        assert "showNumPages" in get.call_args.kwargs["params"]
        assert "pages_done" in caplog.text
        assert "--refresh" in caplog.text
        assert "different --cache" in caplog.text
    assert https_cache.read_bytes() == before


@pytest.mark.parametrize(
    "stage", ["tables", "meta", "columns", "progress", "read_only"]
)
def test_cache_lock_retry_hint(https_cache, refresh_cli, caplog, stage):
    query = {
        "tables": "FROM sqlite_master",
        "meta": "SELECT k, v FROM meta",
        "columns": "PRAGMA table_info(archived)",
        "progress": "SELECT page FROM pages_done",
        "read_only": "SELECT page FROM pages_done",
    }[stage]
    locked = False
    probes = []

    class LockedConnection(sqlite3.Connection):
        def execute(self, sql, parameters=(), /):
            nonlocal locked
            if locked and "table_info" in sql:
                probes.append(sql)
            if not locked and query in sql:
                locked = True
                super().execute("PRAGMA busy_timeout=0")
                writer.execute("BEGIN EXCLUSIVE")
                try:
                    return super().execute(sql, parameters)
                finally:
                    if stage == "read_only":
                        writer.rollback()
            return super().execute(sql, parameters)

    connect = sqlite3.connect

    def open_locked(path, **kwargs):
        if locked:
            return connect(path, **kwargs)
        return connect(path, factory=LockedConnection, timeout=0)

    with (
        contextlib.closing(connect(https_cache)) as writer,
        patch("sqlite3.connect", side_effect=open_locked),
    ):
        get = refresh_cli(
            https_cache,
            refresh=False,
            get=MagicMock(side_effect=_cache_pages),
            status=0 if stage == "read_only" else 1,
        )
    assert locked
    assert probes == []
    if stage == "read_only":
        assert sorted(c.kwargs["params"]["page"] for c in get.call_args_list[1:]) == [
            0,
            1,
            2,
        ]
        assert _cache_state(https_cache)[1]["completed"] == "1"
    else:
        assert str(https_cache) in caplog.text
        assert "database is locked" in caplog.text
        assert "Retry with the same cache after the lock is released" in caplog.text
        assert "--cache" not in caplog.text
        assert "--refresh" not in caplog.text


def test_stale_cache_with_extra_table(https_cache, refresh_cli, caplog):
    with contextlib.closing(sqlite3.connect(https_cache)) as conn:
        conn.execute("CREATE TABLE items(id)")
        write_meta(conn, {"completed": "1", "built_at": "2000-01-01T00:00:00+00:00"})
    get = refresh_cli(https_cache, refresh=False)
    get.assert_not_called()
    assert Path("not_archived.txt").read_bytes() == b""
    assert "--refresh" in caplog.text and "different --cache" in caplog.text
    refresh_cli(https_cache, reject="items")


def test_refresh_help(monkeypatch, capsys):
    monkeypatch.setattr("sys.argv", ["waygap", "--help"])
    with pytest.raises(SystemExit) as exit_info:
        main()
    assert exit_info.value.code == 0
    help_text = " ".join(capsys.readouterr().out.split())
    assert "Only recognized caches can be replaced" in help_text
    assert "different --cache path" in help_text


@pytest.mark.parametrize("suffix", ["", "-wal"])
def test_refresh_refuses_unknown_file_state(completed_cache, suffix):
    before = completed_cache.read_bytes()
    failure = PermissionError("access denied")
    lstat = os.lstat

    def deny(path, *args, **kwargs):
        if str(path) == f"{completed_cache}{suffix}":
            raise failure
        return lstat(path, *args, **kwargs)

    with (
        patch("os.lstat", deny),
        patch("requests.Session") as session,
        patch("waygap.get_num_pages", return_value=None),
        patch("waygap.fetch_resumekey_rows", return_value=iter(())),
        pytest.raises(CacheError) as caught,
    ):
        ensure_archived_db(TARGET, str(completed_cache), refresh=True)
    session.assert_not_called()
    assert caught.value.__cause__ is failure
    assert "different --cache" in str(caught.value)
    assert completed_cache.read_bytes() == before


@pytest.mark.parametrize("table", ["meta", "archived"])
def test_cli_cache_column_mismatch_offers_refresh(
    tmp_path, monkeypatch, caplog, completed_cache, table
):
    with contextlib.closing(sqlite3.connect(completed_cache)) as conn:
        conn.execute(f"DROP TABLE {table}")
        conn.execute(f"CREATE TABLE {table}(id)")
    before = completed_cache.read_bytes()
    get = MagicMock()
    assert _run_resumekey_cli(tmp_path, monkeypatch, get) == 1
    get.assert_not_called()
    assert str(completed_cache) in caplog.text
    assert "different --cache" in caplog.text
    assert "--refresh" in caplog.text
    assert completed_cache.read_bytes() == before


@pytest.mark.parametrize("stage", ["connect", "tables"])
def test_refresh_read_error_preserves_cache(completed_cache, stage):
    before = completed_cache.read_bytes()
    failure = sqlite3.OperationalError("read failed")
    conn = MagicMock(spec=sqlite3.Connection)

    def read_tables(sql):
        if sql.lower().startswith("pragma database_list"):
            return [(0, "main", str(completed_cache))]
        assert "sqlite_master" in sql
        raise failure

    conn.execute.side_effect = read_tables
    with (
        patch(
            "sqlite3.connect",
            return_value=conn,
            side_effect=failure if stage == "connect" else None,
        ),
        patch("requests.Session") as session,
        pytest.raises(CacheError) as caught,
    ):
        ensure_archived_db(TARGET, str(completed_cache), refresh=True)
    if stage == "tables":
        conn.close.assert_called_once()
    session.assert_not_called()
    assert caught.value.__cause__ is failure
    assert "different --cache" in str(caught.value)
    assert completed_cache.read_bytes() == before


@pytest.mark.parametrize("interrupt_after", [1, 2])
def test_cli_retry_interrupted_cache_creation(tmp_path, monkeypatch, interrupt_after):
    class InterruptedConnection(sqlite3.Connection):
        created = 0

        def execute(self, sql, parameters=(), /):
            cursor = super().execute(sql, parameters)
            if sql.startswith("CREATE TABLE"):
                self.created += 1
                if self.created == interrupt_after:
                    raise KeyboardInterrupt
            return cursor

    get = MagicMock(side_effect=_resumekey_route({None: [["original"], [_P[0]]]}))
    with patch("sqlite3.connect", InterruptedConnection):
        assert _run_resumekey_cli(tmp_path, monkeypatch, get) == 130
    get.assert_not_called()
    assert _run_resumekey_cli(tmp_path, monkeypatch, get) == 0
    assert (tmp_path / "not_archived.txt").read_bytes() == b""


@pytest.mark.parametrize("state", ["absent", "zero-byte", "initialized"])
def test_fresh_cache_needs_no_confirmation(tmp_path, monkeypatch, state):
    cache = tmp_path / "cache.db"
    if state == "zero-byte":
        cache.touch()
    elif state == "initialized":
        open_db(str(cache)).close()
    monkeypatch.setattr(waygap, "make_session", MagicMock())
    monkeypatch.setattr(waygap, "get_num_pages", MagicMock(return_value=None))
    monkeypatch.setattr(
        waygap, "fetch_resumekey_rows", MagicMock(return_value=iter(()))
    )
    assert ensure_archived_db(TARGET, str(cache)) == str(cache)
    with contextlib.closing(sqlite3.connect(cache)) as conn:
        assert read_meta(conn)["completed"] == "1"


@pytest.mark.parametrize("saved_size", ["5", None])
def test_cache_mismatch_identifies_saved_and_requested_values(
    tmp_path, monkeypatch, saved_size
):
    cache = tmp_path / "cache.db"
    conn = open_db(str(cache))
    saved_target = "https://old.example/*"
    saved_opts = build_key_opts(True, False)
    meta = expected_meta(saved_target, saved_opts, 5)
    write_meta(conn, meta)
    if saved_size is None:
        with conn:
            conn.execute("DELETE FROM meta WHERE k='page_size'")
    insert_urls(conn, [normalize_key("https://old.example/retained")])
    conn.close()
    before = cache.read_bytes()
    session = MagicMock()
    monkeypatch.setattr(waygap, "make_session", session)

    with pytest.raises(CacheError) as error:
        ensure_archived_db(TARGET, str(cache), key_opts={}, page_size=10)

    message = str(error.value)
    assert f"target_url: saved={saved_target!r}, requested={TARGET!r}" in message
    assert (
        f"key_profile: saved={meta['key_profile']!r} (--no-ignore-www), "
        f"requested={key_profile({})!r} (default)" in message
    )
    saved_display = repr(saved_size) if saved_size is not None else "<missing>"
    assert f"page_size: saved={saved_display}, requested='10'" in message
    assert "schema_v:" not in message
    assert "same settings" in message
    session.assert_not_called()
    assert cache.read_bytes() == before


@pytest.mark.parametrize(
    ("saved_profile", "saved_display"),
    [
        ("surt-default", "'surt-default' (default)"),
        (
            "surt:host_massage=False,unknown=True",
            "'surt:host_massage=False,unknown=True'",
        ),
        (None, "<missing>"),
    ],
)
def test_cache_mismatch_profile_options(
    tmp_path, monkeypatch, saved_profile, saved_display
):
    cache = tmp_path / "cache.db"
    meta = expected_meta(TARGET, {}, None)
    if saved_profile is None:
        del meta["key_profile"]
    else:
        meta["key_profile"] = saved_profile
    with contextlib.closing(open_db(str(cache))) as conn:
        write_meta(conn, meta)
    session = MagicMock()
    monkeypatch.setattr(waygap, "make_session", session)
    opts = build_key_opts(ignore_protocol=False, ignore_www=True, ignore_case=False)

    with pytest.raises(CacheError) as error:
        ensure_archived_db(TARGET, str(cache), key_opts=opts)

    assert (
        f"key_profile: saved={saved_display}, "
        f"requested={key_profile(opts)!r} (--no-ignore-protocol --no-ignore-case)"
        in str(error.value)
    )
    session.assert_not_called()


@pytest.mark.parametrize(
    "change",
    [
        "UPDATE meta SET v='other.org/*' WHERE k='target_url'",
        "UPDATE meta SET v='0' WHERE k='completed'",
        "DELETE FROM meta WHERE k='page_size'",
        "DROP TABLE pages_done",
    ],
)
def test_matching_rechecks_cache_before_opening_output(
    tmp_path, completed_cache, change
):
    urls = tmp_path / "urls.txt"
    urls.write_text("https://example.com/a\n", encoding="utf-8")
    output = tmp_path / "results.txt"
    output.write_text("previous\n", encoding="utf-8")

    def refresh_after_validation(*args, **kwargs):
        path = ensure_archived_db(*args, **kwargs)
        with contextlib.closing(sqlite3.connect(path)) as conn, conn:
            conn.execute(change)
        return path

    with (
        patch(
            "sys.argv",
            [
                "waygap",
                TARGET,
                "--cache",
                str(completed_cache),
                "--input",
                str(urls),
                "--output",
                str(output),
            ],
        ),
        patch("waygap.ensure_archived_db", side_effect=refresh_after_validation),
    ):
        assert waygap.main() == 1
    assert output.read_text(encoding="utf-8") == "previous\n"


def test_matching_keeps_snapshot_across_batches(tmp_path, completed_cache):
    urls = tmp_path / "urls.txt"
    urls.write_text(f"{_P[0]}\n{_P[1]}\n", encoding="utf-8")
    output = tmp_path / "results.txt"
    lookup = waygap.batch_lookup_found
    with contextlib.closing(sqlite3.connect(completed_cache)) as writer:
        # WAL lets the writer commit while the scan holds its read transaction.
        assert writer.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)

        def update_after_first_batch(conn, keys):
            found = lookup(conn, keys)
            if keys == [normalize_key(_P[0])]:
                insert_urls(writer, [normalize_key(_P[1])])
            return found

        with patch("waygap.batch_lookup_found", side_effect=update_after_first_batch):
            scan_input_against_db(
                str(urls),
                str(completed_cache),
                output_file=str(output),
                batch_size=1,
                target_url=TARGET,
            )
        assert count_archived(writer) == 2
    assert output.read_text(encoding="utf-8").splitlines() == [_P[1]]


@pytest.mark.parametrize(
    ("target", "in_scope", "outside"),
    [
        (
            "https://example.com/*",
            ["http://www2.example.com/a", "HTTPS://EXAMPLE.COM/B"],
            [
                "https://sub.example.com/a",
                "https://example.com.evil/a",
                "https://other.example/a",
            ],
        ),
        (
            "https://example.com/blog/*",
            [
                "https://example.com/Blog/post",
                "http://example.com/blog/",
                "https://example.com/blog/?x=1",
                "https://example.com/blog-old/post",
            ],
            [
                "https://example.com/else",
                "https://sub.example.com/blog/post",
            ],
        ),
        (
            "example.com*",
            ["http://example.com/", "https://www2.example.com/path?x=1"],
            ["https://sub.example.com/", "https://example.com.evil/"],
        ),
        (
            "example.com/blog*",
            ["https://example.com/Blog", "http://www.example.com/blogger"],
            ["https://sub.example.com/blog", "https://example.com/blob"],
        ),
        (
            "https://example.com:8080/*",
            ["http://example.com:8080/", "https://www2.example.com:8080/path"],
            ["https://example.com:8081/path", "https://example.com/path"],
        ),
        (
            "*.example.com",
            ["https://example.com/", "https://deep.sub.example.com/path"],
            ["https://example.com.evil/", "https://notexample.com/"],
        ),
        (
            "https://example.com/page?b=2&a=1",
            ["http://www.example.com/PAGE?A=1&B=2#fragment"],
            ["https://example.com/page?b=3&a=1", "https://example.com/other"],
        ),
        (
            "https://example.com/search?q=*",
            ["https://example.com/search?q=one", "https://example.com/search?Q=two"],
            [
                "https://example.com/search?x=one",
                "https://example.com/search?qx=one",
                "https://example.com/search?x=two",
            ],
        ),
        (
            "https://example.com/search?q=py*",
            [
                "https://example.com/search?q=pycon",
                "https://example.com/search?q=py",
                "https://example.com/search?q=Python",
            ],
            ["https://example.com/search?q=abc", "https://example.com/search?q=perl"],
        ),
    ],
)
def test_matching_warns_for_urls_outside_target_without_changing_results(
    tmp_path, caplog, target, in_scope, outside
):
    cache = str(tmp_path / "scope.db")
    with contextlib.closing(open_db(cache)) as conn:
        write_meta(conn, {**expected_meta(target, {}, None), "mode": "pagination"})
        # Even a key outside the nominal target has already been accounted for.
        insert_urls(conn, [normalize_key(in_scope[0]), normalize_key(outside[0])])
        waygap.set_completed(conn)
    source, missing, archived = (
        tmp_path / name for name in ("urls.txt", "missing.txt", "archived.txt")
    )
    urls = [in_scope[0], outside[0], *in_scope[1:], *outside[1:]]
    source.write_text("\n".join(urls) + "\n", encoding="utf-8")
    with patch(
        "requests.Session", side_effect=AssertionError("No CDX request expected")
    ):
        counts = scan_input_against_db(
            str(source),
            cache,
            output_file=str(missing),
            output_archived=str(archived),
            target_url=target,
            batch_size=1,
        )
    assert counts == (len(urls), len(urls) - 2, 2)
    assert archived.read_text(encoding="utf-8").splitlines() == urls[:2]
    assert missing.read_text(encoding="utf-8").splitlines() == urls[2:]
    warnings = [
        record.message
        for record in caplog.records
        if "outside TARGET_URL" in record.message
    ]
    assert len(warnings) == 1
    n = len(outside) - 1
    assert f"{n} input URL{'s' if n != 1 else ''} outside TARGET_URL" in warnings[0]
    assert all(url in warnings[0] for url in outside[1:])
    assert all(url not in warnings[0] for url in [*in_scope, outside[0]])


def test_scope_warning_is_bounded_and_counts_input_rows(tmp_path, caplog):
    target = "example.com/*"
    cache = str(tmp_path / "scope.db")
    with contextlib.closing(open_db(cache)) as conn:
        write_meta(conn, {**expected_meta(target, {}, None), "mode": "pagination"})
        waygap.set_completed(conn)
    source = tmp_path / "urls.txt"
    outside = [f"https://outside.example/{n}" for n in range(10)]
    outside[0] = outside[0].ljust(200, "a")
    outside[1] = outside[1].ljust(201, "b")
    source.write_text(
        "\n".join(
            [
                "https://example.com/a",
                *outside,
                outside[0],
                "",
                "https://example.com:99999/b",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    assert scan_input_against_db(
        str(source), cache, target_url=target, batch_size=2
    ) == (13, 13, 0)
    warnings = [
        record.message
        for record in caplog.records
        if "outside TARGET_URL" in record.message
    ]
    assert len(warnings) == 1
    assert "11 input URLs outside TARGET_URL" in warnings[0]
    assert repr(outside[0]) in warnings[0]
    assert repr(outside[1][:200] + "…") in warnings[0]
    assert outside[1] not in warnings[0]
    assert outside[2] in warnings[0]
    assert all(url not in warnings[0] for url in outside[3:])
    assert (
        "99999" not in warnings[0]
    )  # Unparseable inputs already have their own warning.


def test_scope_uses_cdx_normalization_even_with_strict_lookup_keys(tmp_path, caplog):
    target = "https://example.com/Blog/*"
    opts = build_key_opts(False, False, False)
    cache = str(tmp_path / "scope.db")
    with contextlib.closing(open_db(cache)) as conn:
        write_meta(conn, {**expected_meta(target, opts, None), "mode": "pagination"})
        insert_urls(conn, [normalize_key("https://example.com/Blog/x", opts)])
        waygap.set_completed(conn)
    source = tmp_path / "urls.txt"
    source.write_text(
        "http://www.example.com/blog/X\nhttps://example.com/Blog/x\nhttps://example.com/beyond\n",
        encoding="utf-8",
    )
    assert scan_input_against_db(str(source), cache, opts, target_url=target) == (
        3,
        2,
        1,
    )
    warnings = [
        record.message
        for record in caplog.records
        if "outside TARGET_URL" in record.message
    ]
    assert len(warnings) == 1
    assert "1 input URL outside TARGET_URL" in warnings[0]
    assert "https://example.com/beyond" in warnings[0]
    assert "www.example.com" not in warnings[0]


@pytest.mark.parametrize(
    "target", ["www.python.org/about/app*", "www.python.org/about/app/*"]
)
def test_cdx_path_prefix_is_not_a_directory_boundary(tmp_path, caplog, target):
    opts = build_key_opts(False, False, False)
    cache = str(tmp_path / "scope.db")
    with contextlib.closing(open_db(cache)) as conn:
        write_meta(conn, {**expected_meta(target, opts, None), "mode": "pagination"})
        waygap.set_completed(conn)
    source = tmp_path / "urls.txt"
    outside = "https://www.python.org/elsewhere"
    source.write_text(
        f"http://www.python.org:80/about/apps/\n{outside}\n", encoding="utf-8"
    )
    assert scan_input_against_db(str(source), cache, opts, target_url=target) == (
        2,
        2,
        0,
    )
    assert "1 input URL outside TARGET_URL" in caplog.text
    assert outside in caplog.text and "about/apps/" not in caplog.text


@pytest.mark.parametrize("query", ["X=Y", "B=1&a=2"])
def test_strict_scope_reuses_clearly_matching_keys_and_skips_hits(
    tmp_path, caplog, monkeypatch, query
):
    opts = build_key_opts(False, False, False)
    target = "https://example.com:8080/blog/*"
    inside = f"HTTP://WWW2.Example.com:8080/BLOGGER/POST?{query}"
    archived = "http://elsewhere.example/archived"
    outside = "https://example.com/Blog/other"
    cache = str(tmp_path / "scope.db")
    with contextlib.closing(open_db(cache)) as conn:
        write_meta(conn, {**expected_meta(target, opts, None), "mode": "pagination"})
        insert_urls(conn, [normalize_key(archived, opts)])
        waygap.set_completed(conn)
    source = tmp_path / "urls.txt"
    source.write_text(f"{inside}\n{archived}\n{outside}\n", encoding="utf-8")
    lenient = []

    def record(url, key_opts=None):
        if not key_opts:
            lenient.append(url)
        return normalize_key(url, key_opts)

    monkeypatch.setattr(waygap, "normalize_key", record)
    assert scan_input_against_db(str(source), cache, opts, target_url=target) == (
        3,
        2,
        1,
    )
    assert inside not in lenient
    assert archived not in lenient
    assert outside in lenient
    assert "1 input URL outside TARGET_URL" in caplog.text
    assert outside in caplog.text and archived not in caplog.text


@pytest.mark.parametrize(
    ("target", "url", "outside"),
    [
        (
            "https://example.com/page?a=z&b=z",
            "http://www.example.com/PAGE?B=Z&a=z",
            False,
        ),
        (
            "https://example.com/search?q=py*",
            "https://example.com/search?Q=Python&a=1",
            True,
        ),
        (
            "https://example.com/search?q=py*",
            "https://example.com/search?Z=1&q=Python",
            False,
        ),
        ("https://example.com/*", "https://example,www.com/x", True),
        ("https://example.com/*", "https://example%252Cwww.com/x", True),
    ],
    ids=[
        "query-order",
        "query-prefix-outside",
        "query-prefix-inside",
        "literal-host-comma",
        "escaped-host-comma",
    ],
)
def test_strict_scope_falls_back_for_ambiguous_keys(
    tmp_path, caplog, target, url, outside
):
    opts = build_key_opts(False, False, False)
    cache = str(tmp_path / "scope.db")
    with contextlib.closing(open_db(cache)) as conn:
        write_meta(conn, {**expected_meta(target, opts, None), "mode": "pagination"})
        waygap.set_completed(conn)
    source = tmp_path / "urls.txt"
    source.write_text(url + "\n", encoding="utf-8")
    assert scan_input_against_db(str(source), cache, opts, target_url=target) == (
        1,
        1,
        0,
    )
    assert ("1 input URL outside TARGET_URL" in caplog.text) is outside


@pytest.mark.parametrize("ignore_protocol", [True, False])
@pytest.mark.parametrize("ignore_www", [True, False])
@pytest.mark.parametrize("ignore_case", [True, False])
def test_exact_scope_distinguishes_encoded_path_question_from_sorted_query(
    tmp_path, caplog, ignore_protocol, ignore_www, ignore_case
):
    target = "https://example.com/blog%3Fb=1&a=2"
    outside = "https://example.com/blog?B=1&a=2"
    opts = build_key_opts(ignore_protocol, ignore_www, ignore_case)
    cache = str(tmp_path / "scope.db")
    with contextlib.closing(open_db(cache)) as conn:
        write_meta(conn, {**expected_meta(target, opts, None), "mode": "pagination"})
        waygap.set_completed(conn)
    source = tmp_path / "urls.txt"
    source.write_text(f"{target}\n{outside}\n", encoding="utf-8")
    assert scan_input_against_db(str(source), cache, opts, target_url=target) == (
        2,
        2,
        0,
    )
    assert "1 input URL outside TARGET_URL" in caplog.text
    assert outside in caplog.text

    with contextlib.closing(open_db(cache)) as conn:
        insert_urls(conn, [normalize_key(outside, opts)])
    caplog.clear()
    assert scan_input_against_db(str(source), cache, opts, target_url=target) == (
        2,
        1,
        1,
    )
    assert "outside TARGET_URL" not in caplog.text


def test_scope_warning_skips_unknown_wildcard_pattern(tmp_path, caplog):
    target = "https://example.com/*/path"
    cache = str(tmp_path / "scope.db")
    with contextlib.closing(open_db(cache)) as conn:
        write_meta(conn, {**expected_meta(target, {}, None), "mode": "pagination"})
        waygap.set_completed(conn)
    source = tmp_path / "urls.txt"
    source.write_text("https://other.example/a\n", encoding="utf-8")
    assert scan_input_against_db(str(source), cache, target_url=target) == (1, 1, 0)
    assert "outside TARGET_URL" not in caplog.text
