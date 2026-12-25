"""Tests for the agent's peek_sample tool (DRIFTGUARD_PEEK_SAMPLE, a Python stored procedure
created by a SQL cell in AI_reasoning_agent.ipynb).

The procedure's Python body is taken from between the cell's $$ markers and run against a
fake Snowpark session, so no Snowflake is needed. No pandas needed either.

Run from the repo folder:
    python -m unittest discover -s tests -v
"""
import json
import unittest
from pathlib import Path

NOTEBOOK = Path(__file__).resolve().parent.parent / "AI_reasoning_agent.ipynb"
_CELLS = ["".join(c["source"]) if isinstance(c["source"], list) else c["source"]
          for c in json.loads(NOTEBOOK.read_text(encoding="utf-8"))["cells"] if c["cell_type"] == "code"]
CELL = next(s for s in _CELLS if "DRIFTGUARD_PEEK_SAMPLE(p_event_id" in s)
BODY = CELL.split("$$\n", 1)[1].rsplit("\n$$", 1)[0]
PEEK = {}
exec(compile(BODY, "DRIFTGUARD_PEEK_SAMPLE", "exec"), PEEK)

STAGE, FILE, TABLE = "@DB.UTILS.S3_STAGE/dw/clients/a/accounts/", "a_20260315.csv", "DB.SCH.ACCOUNTS"
NAMES = ["Northwind Trust", "Acme Holdings", "Smith Family Office", "Jones Capital"]


def event(drift_type="COLUMN_RENAMED", column="ACCOUNTNAME", incoming="ACCT_NAME", status="AGENT_CLAIMED",
          stage=STAGE, file=FILE, table=TABLE):
    return {"DRIFT_TYPE": drift_type, "COLUMN_NAME": column, "INCOMING_VALUE": incoming, "STATUS": status,
            "STAGE_PATH": stage, "FILE_NAME": file, "TARGET_TABLE": table}


class FakeSession:
    """Answers the procedure's queries from canned data and records (sql, params)."""

    def __init__(self, ev, header=("ACCOUNT_ID", "ACCT_NAME", "OPENDATE"), file_rows=None,
                 table_cols=("ACCOUNT_ID", "ACCOUNTNAME", "OPENDATE"), table_rows=None, found=3):
        self.ev, self.header, self.table_cols, self.found = ev, header, table_cols, found
        self.file_rows = file_rows if file_rows is not None else NAMES + ["", None]
        self.table_rows = table_rows if table_rows is not None else NAMES[:3] + ["Other Name"]
        self.calls = []
        self._q = None

    def sql(self, q, params=None):
        self.calls.append((q, params))
        self._q = q
        return self

    def collect(self):
        q = self._q
        if "WHERE EVENT_ID = ?" in q:
            return [self.ev] if self.ev else []
        if "INFER_SCHEMA" in q:
            return [(len(self.header),)]
        if "METADATA$FILE_ROW_NUMBER = 1" in q:
            return [tuple(self.header)]
        if "METADATA$FILE_ROW_NUMBER > 1" in q:
            return [(v,) for v in self.file_rows]
        if q.startswith("DESC TABLE"):
            return [{"name": n} for n in self.table_cols]
        if "COUNT(DISTINCT" in q:
            return [(self.found,)]
        if "SAMPLE (" in q:
            return [(v,) for v in self.table_rows]
        return []

    def queries(self, text):
        return [(q, p) for q, p in self.calls if text in q]


def peek(session, event_id=12):
    return json.loads(PEEK["run"](session, event_id))


class CellTests(unittest.TestCase):

    def test_body_has_nothing_a_notebook_sql_cell_would_misread(self):
        # {{ }} / {% %} / {# #} are templating in Snowflake notebook SQL cells; $$ would end the body.
        for marker in ("{{", "}}", "{%", "{#", "$$"):
            self.assertNotIn(marker, BODY)

    def test_procedure_takes_only_an_event_id(self):
        self.assertIn("DRIFTGUARD_PEEK_SAMPLE(p_event_id NUMBER)", CELL)
        self.assertIn("LANGUAGE PYTHON", CELL)
        self.assertIn("HANDLER = 'run'", CELL)


class ShapeAndProfileTests(unittest.TestCase):

    def test_value_shapes(self):
        shape = PEEK["value_shape"]
        self.assertEqual(shape("John Smith"), "Aa Aa")
        self.assertEqual(shape("2026-03-14"), "9-9-9")
        self.assertEqual(shape("$1,234.50"), "$9,9.9")
        self.assertEqual(shape("N/A"), "A/A")
        self.assertLessEqual(len(shape("x" * 100 + "Y1" * 50)), 20)

    def test_profile_of_numbers(self):
        p = PEEK["profile"](["12.5", "1,234.5678", "", None, "7", "N/A"])
        self.assertEqual((p["sampled"], p["empty"], p["distinct"]), (6, 2, 4))
        self.assertEqual(p["numeric_share"], 0.75)
        self.assertEqual(p["max_decimal_places"], 4)
        self.assertEqual(p["max_whole_digits"], 4)
        self.assertIn(["A/A", 1], p["top_shapes"])

    def test_profile_of_dates_and_empty_lists(self):
        self.assertEqual(PEEK["profile"](["2026-03-14", "03/14/2026", "soon"])["date_share"], 0.67)
        empty = PEEK["profile"]([])
        self.assertEqual((empty["sampled"], empty["numeric_share"], empty["top_shapes"]), (0, None, []))

    def test_columns_compared_per_drift_type(self):
        cols = PEEK["columns_to_compare"]
        self.assertEqual(cols("COLUMN_RENAMED", "OLD", "NEW"), ("NEW", "OLD"))
        self.assertEqual(cols("COLUMN_ADDED", "EMAIL", "TEXT"), ("EMAIL", None))
        self.assertEqual(cols("COLUMN_REMOVED", "FAX", None), (None, "FAX"))
        self.assertEqual(cols("TYPE_FAMILY_CHANGED", "BAL", "TEXT"), ("BAL", "BAL"))
        self.assertEqual(cols("EMPTY_FILE", "(file)", "f.csv"), (None, None))


class RunTests(unittest.TestCase):

    def test_rename_profiles_both_sides_and_overlap(self):
        s = FakeSession(event())
        r = peek(s)
        self.assertEqual(r["drift_type"], "COLUMN_RENAMED")
        self.assertEqual(r["file"]["column"], "ACCT_NAME")
        self.assertEqual((r["file"]["sampled"], r["file"]["empty"]), (6, 2))
        self.assertEqual(r["table"]["column"], "ACCOUNTNAME")
        self.assertEqual(r["overlap"], {"file_values_checked": 4, "found_in_table_column": 3, "share": 0.75})
        self.assertFalse(r["raw_values_included"])

    def test_no_raw_value_reaches_the_result(self):
        text = PEEK["run"](FakeSession(event()), 12)
        for value in NAMES + ["Other Name"]:
            self.assertNotIn(value, text)

    def test_reads_the_right_file_column_by_header_position(self):
        s = FakeSession(event())
        peek(s)
        (q, _), = s.queries("METADATA$FILE_ROW_NUMBER > 1")
        self.assertTrue(q.startswith("SELECT $2 FROM "))                      # ACCT_NAME is 2nd
        self.assertIn(f"{STAGE}{FILE} (FILE_FORMAT => ", q)

    def test_values_and_event_id_are_bound(self):
        s = FakeSession(event())
        peek(s, 12)
        (_, p), = s.queries("WHERE EVENT_ID = ?")
        self.assertEqual(p, [12])
        (q, p), = s.queries("COUNT(DISTINCT")
        self.assertIn('TO_VARCHAR("ACCOUNTNAME") IN (?, ?, ?, ?)', q)
        self.assertEqual(p, NAMES)

    def test_event_outside_this_run_is_refused(self):
        s = FakeSession(event(status="AGENT_RESOLVED"))
        r = peek(s)
        self.assertIn("not part of this run", r["error"])
        self.assertEqual(len(s.calls), 1)                                    # nothing else read

    def test_unknown_event(self):
        self.assertEqual(peek(FakeSession(None))["error"], "no such event")

    def test_unusual_names_are_not_put_into_sql(self):
        cases = {"file": dict(file="x'); DROP TABLE T; --.csv"),
                 "stage": dict(stage="@S/x' OR 1=1"),
                 "table": dict(table="DB.SCH.T; DROP TABLE X")}
        for name, kw in cases.items():
            with self.subTest(name):
                s = FakeSession(event(**kw))
                r = peek(s)
                side = "table" if name == "table" else "file"
                self.assertIn("unavailable", r[side])
                self.assertFalse(any("DROP" in q or "OR 1=1" in q for q, _ in s.calls[1:]))

    def test_column_missing_from_the_file_or_table(self):
        r = peek(FakeSession(event(), header=("ACCOUNT_ID", "OTHER")))
        self.assertIn("not in the file's header", r["file"]["unavailable"])
        self.assertNotIn("overlap", r)
        r = peek(FakeSession(event(), table_cols=("ACCOUNT_ID",)))
        self.assertIn("is not in DB.SCH.ACCOUNTS", r["table"]["unavailable"])

    def test_added_and_removed_columns_look_at_one_side(self):
        r = peek(FakeSession(event("COLUMN_ADDED", "ACCT_NAME", "TEXT")))
        self.assertIn("file", r)
        self.assertNotIn("table", r)
        r = peek(FakeSession(event("COLUMN_REMOVED", "ACCOUNTNAME", None)))
        self.assertIn("table", r)
        self.assertNotIn("file", r)

    def test_type_change_shows_placeholder_text(self):
        s = FakeSession(event("TYPE_FAMILY_CHANGED", "ACCT_NAME", "TEXT"),
                        file_rows=["100.25", "250", "N/A", "TBD"], table_cols=("ACCT_NAME",),
                        table_rows=["100.25", "99"])
        r = peek(s)
        self.assertEqual(r["file"]["numeric_share"], 0.5)
        self.assertEqual(r["table"]["numeric_share"], 1.0)
        self.assertEqual(s.queries("COUNT(DISTINCT"), [])                    # overlap only for renames

    def test_read_failure_is_reported_not_raised(self):
        class Failing(FakeSession):
            def collect(self):
                if "INFER_SCHEMA" in self._q:
                    raise RuntimeError("Stage file not found")
                return super().collect()
        r = peek(Failing(event()))
        self.assertIn("could not read the file: Stage file not found", r["file"]["unavailable"])
        self.assertIn("table", r)


if __name__ == "__main__":
    unittest.main()
