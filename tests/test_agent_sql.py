"""Tests for SQL logic in AI_reasoning_agent.ipynb, using only the standard library.

The label clean-up in DRIFTGUARD_RESOLVE_EVENT and the Slack summary's sort order are standard
SQL (CASE / UPPER / TRIM / IN / ORDER BY CASE). These tests take those expressions straight from
the notebook and run them in SQLite, so the notebook text itself is what is tested. The
Snowflake-specific parts (OBJECT_CONSTRUCT, SPLIT_PART, ...) are not covered here.

Run from the repo folder:
    python -m unittest discover -s tests -v
"""
import contextlib
import io
import json
import re
import sqlite3
import unittest
from datetime import datetime
from pathlib import Path

NOTEBOOK = Path(__file__).resolve().parent.parent / "AI_reasoning_agent.ipynb"
_CELLS = ["".join(c["source"]) if isinstance(c["source"], list) else c["source"]
          for c in json.loads(NOTEBOOK.read_text(encoding="utf-8"))["cells"] if c["cell_type"] == "code"]


def cell(marker):
    found = [s for s in _CELLS if marker in s]
    assert len(found) == 1, f"expected one cell with {marker!r}, found {len(found)}"
    return found[0]


RESOLVE = cell("%%sql -r udf_resolve")
CLASSIFICATION_EXPR = re.search(r"CLASSIFICATION = (CASE.*?END),", RESOLVE, re.S).group(1)
SEVERITY_EXPR = re.search(r"SEVERITY = (CASE.*?END),", RESOLVE, re.S).group(1)
CHANNEL_EXPR = re.search(r"'channel', (CASE WHEN UPPER\(TRIM\(:p_severity\)\).*?END),", RESOLVE, re.S).group(1)
SLACK = cell("def generate_slack_summary(")
SLACK_ORDER_BY = re.search(r"ORDER BY (.*?)\n\s*\"\"\"", SLACK, re.S).group(1)

DB = sqlite3.connect(":memory:")


def evaluate(expr, **params):
    return DB.execute(f"SELECT {expr}", params).fetchone()[0]        # sqlite accepts :name too


class LabelCleanupTests(unittest.TestCase):
    """RESOLVE_EVENT stores trimmed, upper-case labels; anything invalid becomes safe."""

    def test_classification(self):
        cases = {"RENAME": "RENAME", "rename": "RENAME", "  Rename  ": "RENAME",
                 "legitimate_new_column": "LEGITIMATE_NEW_COLUMN", "unknown": "UNKNOWN",
                 "COLUMN_RENAMED": "UNKNOWN", "Renamed column": "UNKNOWN", "": "UNKNOWN", None: "UNKNOWN"}
        for given, want in cases.items():
            with self.subTest(given=given):
                self.assertEqual(evaluate(CLASSIFICATION_EXPR, p_classification=given), want)

    def test_severity(self):
        cases = {"HIGH": "HIGH", "high": "HIGH", " Medium ": "MEDIUM", "low": "LOW",
                 "critical": "HIGH", "": "HIGH", None: "HIGH"}
        for given, want in cases.items():
            with self.subTest(given=given):
                self.assertEqual(evaluate(SEVERITY_EXPR, p_severity=given), want)

    def test_channel_follows_the_cleaned_severity(self):
        cases = {"high": "pagerduty", "HIGH": "pagerduty", "medium": "slack", "LOW": "slack",
                 "critical": "pagerduty", None: "pagerduty"}
        for given, want in cases.items():
            with self.subTest(given=given):
                self.assertEqual(evaluate(CHANNEL_EXPR, p_severity=given), want)

    def test_reasoning_is_not_built_by_joining_strings(self):
        self.assertIn("OBJECT_CONSTRUCT(", RESOLVE)
        self.assertNotIn("PARSE_JSON(", RESOLVE)

    def test_reply_reports_the_stored_labels(self):
        self.assertIn("SELECT CLASSIFICATION, SEVERITY INTO :stored_classification, :stored_severity", RESOLVE)


class SlackTests(unittest.TestCase):

    def test_high_first(self):
        DB.execute("CREATE TABLE IF NOT EXISTS t (EVENT_ID INT, SEVERITY TEXT, RESOLVED_AT TEXT)")
        DB.execute("DELETE FROM t")
        DB.executemany("INSERT INTO t VALUES (?,?,?)", [
            (1, "LOW", "10:01"), (2, "HIGH", "10:02"), (3, "MEDIUM", "10:03"), (4, "high", "10:04"),
            (5, None, "10:05"), (6, "HIGH", "10:06")])
        order = [r[0] for r in DB.execute(f"SELECT EVENT_ID FROM t ORDER BY {SLACK_ORDER_BY}")]
        self.assertEqual(order, [6, 4, 2, 3, 1, 5])          # HIGH newest first, MEDIUM, LOW, unknown

    def test_emoji_ignores_case_and_missing_severity(self):
        class S:
            def __init__(self, rows): self.rows = rows
            def sql(self, q, params=None): return self
            def collect(self): return self.rows
        base = {"LOAD_ID": "L", "CLIENT_NAME": "C", "TABLE_NAME": "T", "RESOLVED_AT": None}
        rows = [dict(base, EVENT_ID=4, DRIFT_TYPE="COLUMN_RENAMED", COLUMN_NAME="A", CLASSIFICATION="RENAME", SEVERITY="high"),
                dict(base, EVENT_ID=3, DRIFT_TYPE="COLUMN_REMOVED", COLUMN_NAME="B", CLASSIFICATION="LEGITIMATE_REMOVAL", SEVERITY="MEDIUM"),
                dict(base, EVENT_ID=5, DRIFT_TYPE="COLUMN_ADDED", COLUMN_NAME="C", CLASSIFICATION="UNKNOWN", SEVERITY=None)]
        ns = {"json": json, "datetime": datetime, "DRIFT_TABLE": "DB.SCH.T"}
        exec(SLACK[:SLACK.index("if not detected_events.empty")], ns)
        with contextlib.redirect_stdout(io.StringIO()):
            msg = ns["generate_slack_summary"](S(rows))
        self.assertIn(":red_circle: `A`", msg)
        self.assertIn(":large_orange_circle: `B`", msg)
        self.assertIn(":white_circle: `C`", msg)

    def test_confidence_check_matches_any_case(self):
        self.assertIn("UPPER(TRIM(CLASSIFICATION)) = 'UNKNOWN'", cell("def post_process_confidence("))


if __name__ == "__main__":
    unittest.main()
