"""End-to-end tests for drift_detection_layer.ipynb.

Every code cell of the notebook (except the Snowpark session cell) is run, top to bottom,
against a fake Snowflake session for a range of incoming files. The tests then check what
the notebook decided and which SQL it sent: events logged, tables altered, files loaded,
queue rows updated.

Table names, the file name and the stage folder are read from the notebook's own
configuration cell, so these tests keep working if those settings change.

Run from the repo folder:
    python -m unittest discover -s tests -v
"""
import ast
import contextlib
import io
import json
import re
import unittest
from datetime import datetime
from pathlib import Path

NOTEBOOK = Path(__file__).resolve().parent.parent / "drift_detection_layer.ipynb"
_CODE = ["".join(c["source"]) if isinstance(c["source"], list) else c["source"]
         for c in json.loads(NOTEBOOK.read_text(encoding="utf-8"))["cells"] if c["cell_type"] == "code"]
CELLS = [s for s in _CODE if "Session.builder" not in s]

CONFIG = {}
exec(next(s for s in _CODE if "TABLES_TO_CHECK = [" in s), CONFIG)
EVENT_TABLE = CONFIG["DRIFT_EVENT_TABLE"]
REGISTRY_TABLE = CONFIG["REGISTRY_TABLE"]
QUEUE_TABLE = CONFIG["FILE_QUEUE_TABLE"]
FILE_NAME = CONFIG["FILE_NAME"]
TARGET_TABLE = CONFIG["TARGET_TABLE"]
STAGE_FOLDER = CONFIG["STAGE_PATH"].partition("/")[2]          # e.g. dw/clients/x/accounts/

QUEUE_SWITCH = 'USE_FILE_QUEUE = "use_file_queue" in sys.argv[1:]'


class Row(dict):
    def as_dict(self):
        return dict(self)


class _Expr:
    def __eq__(self, other): return self
    def __and__(self, other): return self


class F:
    @staticmethod
    def col(name): return _Expr()


REG = [("ACCOUNT_ID", "NUMBER(38,0)", "NUMERIC", False), ("ACCOUNTNAME", "TEXT", "TEXT", True),
       ("OPENDATE", "DATE", "DATE", True)]
SAME = [("ACCOUNT_ID", "NUMBER(38, 0)", False), ("ACCOUNTNAME", "TEXT", True), ("OPENDATE", "DATE", True)]
TWO_RENAMES = [("ACCOUNT_ID", "NUMBER(38, 0)", False), ("ACCT_NAME", "TEXT", True), ("OPEN_DT", "DATE", True)]
WITH_EMAIL = SAME + [("EMAIL", "TEXT", True)]


class FakeSnowflake:
    """Answers the notebook's queries from canned data and records every statement. Bind
    parameters are appended to the recorded text as ' -- params: [...]'."""

    def __init__(self, incoming, registered=REG, data_rows=True, logged=(), table_cols=None,
                 fail=(), queue=()):
        self.incoming, self.registered, self.data_rows = incoming, registered, data_rows
        self.logged = list(logged)
        self.table_cols = table_cols or {}
        self.fail = fail
        self.queue = list(queue)
        self.queries = []
        self._q = ""

    def table(self, name):                       # session.table(...).filter(...).collect()
        self._q = ""
        return self

    def filter(self, cond):
        return self

    def sql(self, q, params=None):
        self._q = " ".join(q.split()) + (f" -- params: {params!r}" if params else "")
        self.queries.append(self._q)
        return self

    def collect(self):
        q, self._q = self._q, ""
        if not q:
            return [Row(COLUMN_NAME=c, DATA_TYPE=t, COLUMN_TYPE_FAMILY=f, IS_NULLABLE=n)
                    for c, t, f, n in self.registered]
        if "INFER_SCHEMA" in q:
            return [Row(COLUMN_NAME=c, TYPE=t, NULLABLE=n) for c, t, n in self.incoming]
        for prefix in self.fail:
            if q.startswith(prefix):
                raise RuntimeError(f"simulated failure: {prefix}")
        if q.startswith("COPY INTO"):
            name = q.split("FILES = ('")[1].split("'")[0]
            return [Row(file=f"s3://bucket/{name}", status="LOADED", rows_parsed=12, rows_loaded=12,
                        first_error=None)]
        if q.startswith("SELECT QUEUE_ID, RELATIVE_PATH"):
            return [Row(r) for r in self.queue]
        if q.startswith("DESC TABLE"):
            # table_cols values: "TYPE", or ("TYPE", "N") for a NOT NULL column
            return [Row(name=n, type=t[0] if isinstance(t, tuple) else t, kind="COLUMN",
                        **{"null?": t[1] if isinstance(t, tuple) else "Y"})
                    for n, t in self.table_cols.items()]
        if q.startswith("SELECT DRIFT_TYPE, COLUMN_NAME, INCOMING_VALUE, REGISTERED_VALUE"):
            return [Row(r) for r in self.logged]
        if q.startswith("SELECT COUNT(*) AS N"):
            if self.data_rows is None:
                raise RuntimeError("insufficient privileges")
            return [Row(N=1 if self.data_rows else 0)]
        return []

    # ---- what the notebook did
    def starting(self, prefix):
        return [q for q in self.queries if q.startswith(prefix)]

    def event_inserts(self):
        """Bind parameters of each drift-event insert, in column order: LOAD_ID, CLIENT_NAME,
        TABLE_NAME, DRIFT_TYPE, COLUMN_NAME, INCOMING_VALUE, REGISTERED_VALUE, DRIFT_DETAILS,
        STATUS, CLASSIFICATION, SEVERITY."""
        return [params(q) for q in self.starting(f"INSERT INTO {EVENT_TABLE}")]

    def statement_kinds(self):
        return [q.split()[0] for q in self.queries
                if q.split()[0] in ("ALTER", "BEGIN", "INSERT", "UPDATE", "COMMIT", "ROLLBACK")]


def params(recorded: str):
    return ast.literal_eval(recorded.split(" -- params: ", 1)[1])


def run_notebook(session, replace=None):
    """Run the notebook's code cells against session. replace: {old_text: new_text} applied to
    cells first (to flip a setting). Returns (namespace, printed output)."""
    ns = {"session": session, "F": F, "json": json, "datetime": datetime, "re": re}
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        for src in CELLS:
            for old, new in (replace or {}).items():
                src = src.replace(old, new)
            exec(src, ns)
    return ns, out.getvalue()


def logged_rows(ns):
    """The events a run logged, in the shape the already-logged lookup returns."""
    return [{"DRIFT_TYPE": e["drift_type"], "COLUMN_NAME": e["column_name"],
             "INCOMING_VALUE": e.get("incoming_value"), "REGISTERED_VALUE": e.get("registered_value")}
            for e in ns["new_events"]]


class ScenarioTests(unittest.TestCase):

    def run_case(self, session, **replace):
        ns, out = run_notebook(session, replace)
        return ns["results"][-1], out

    def test_no_drift_is_loaded(self):
        s = FakeSnowflake(SAME)
        result, _ = self.run_case(s)
        self.assertEqual(result["outcome"], "NO_DRIFT")
        self.assertEqual(s.event_inserts(), [])
        self.assertEqual(len(s.starting("COPY INTO")), 1)
        self.assertEqual(result["load"]["status"], "LOADED")

    def test_two_renames_block_and_are_not_loaded(self):
        s = FakeSnowflake(TWO_RENAMES)
        result, _ = self.run_case(s)
        self.assertEqual(result["outcome"], "BLOCKED")
        events = s.event_inserts()
        self.assertEqual(sorted(p[3] for p in events), ["COLUMN_RENAMED", "COLUMN_RENAMED"])
        self.assertEqual({p[8] for p in events}, {"DETECTED"})          # for the agent
        self.assertEqual(s.starting("COPY INTO"), [])
        self.assertEqual(s.starting("ALTER TABLE"), [])

    def test_every_event_records_its_file_and_target_table(self):
        s = FakeSnowflake(TWO_RENAMES)
        self.run_case(s)
        for p in s.event_inserts():
            details = json.loads(p[7])
            self.assertEqual(details["file_name"], FILE_NAME)
            self.assertEqual(details["target_table"], TARGET_TABLE)

    def test_empty_and_header_only_files_go_to_a_person(self):
        for name, session in [("empty", FakeSnowflake([], data_rows=None)),
                              ("header only", FakeSnowflake([(c, "TEXT", True) for c, *_ in SAME], data_rows=False))]:
            with self.subTest(name):
                result, out = self.run_case(session)
                self.assertEqual(result["outcome"], "EMPTY_FILE")
                events = session.event_inserts()
                self.assertEqual([(p[3], p[8]) for p in events], [("EMPTY_FILE", "NEEDS_HUMAN_REVIEW")])
                self.assertEqual(session.starting("COPY INTO"), [])

    def test_first_load_stops_by_default(self):
        s = FakeSnowflake(SAME[:2], registered=[])
        result, _ = self.run_case(s)
        self.assertEqual(result["outcome"], "NO_BASELINE")
        self.assertEqual([(p[3], p[8]) for p in s.event_inserts()], [("NO_BASELINE", "NEEDS_HUMAN_REVIEW")])
        self.assertEqual(s.starting("ALTER TABLE") + s.starting("COPY INTO"), [])

    def test_first_load_with_baseline_on_registers_and_loads(self):
        s = FakeSnowflake(SAME[:2], registered=[])
        result, _ = self.run_case(s, **{"AUTO_REGISTER_BASELINE = False": "AUTO_REGISTER_BASELINE = True"})
        self.assertEqual(result["outcome"], "BASELINE_REGISTERED")
        self.assertEqual(sum("DRIFTGUARD_BASELINE" in q for q in s.queries), 2)
        self.assertEqual(s.starting("ALTER TABLE"), [])
        self.assertEqual(len(s.starting("COPY INTO")), 1)

    def test_added_column_is_healed_then_loaded(self):
        s = FakeSnowflake(WITH_EMAIL, data_rows=None)         # row check unavailable: carries on
        result, out = self.run_case(s)
        self.assertEqual(result["outcome"], "AUTO_HEAL")
        self.assertIn("Row check failed", out)
        self.assertEqual(len(s.starting("ALTER TABLE")), 1)
        self.assertIn('ADD COLUMN "EMAIL" TEXT', s.starting("ALTER TABLE")[0])
        self.assertEqual(len(s.starting("COPY INTO")), 1)

    def test_precision_widening_and_digits_in_text(self):
        reg = REG + [("BALANCE", "NUMBER(10,2)", "NUMERIC", True), ("ZIP", "TEXT", "TEXT", True)]
        table = {"ACCOUNT_ID": "NUMBER(38,0)", "ACCOUNTNAME": "VARCHAR(16777216)", "OPENDATE": "DATE",
                 "BALANCE": "NUMBER(10,2)", "ZIP": "VARCHAR(16777216)", "MD_FILENAME": "VARCHAR(16777216)"}
        inc = SAME + [("BALANCE", "NUMBER(14, 2)", True), ("ZIP", "NUMBER(5, 0)", True)]
        s = FakeSnowflake(inc, registered=list(reversed(reg)), table_cols=table)   # registry rows unordered
        result, out = self.run_case(s)
        self.assertEqual(result["outcome"], "AUTO_HEAL")
        self.assertEqual([p[3] for p in s.event_inserts()], ["PRECISION_WIDENED"])   # ZIP not reported
        self.assertEqual(s.starting("ALTER TABLE"),
                         [f'ALTER TABLE {TARGET_TABLE} ALTER COLUMN "BALANCE" SET DATA TYPE NUMBER(14,2)'])
        self.assertIn("Column positions: from the target table", out)
        self.assertEqual(len(s.starting("COPY INTO")), 1)

    def test_dry_run_does_not_load(self):
        s = FakeSnowflake(SAME)
        result, _ = self.run_case(s, **{"LOAD_FILES = True": "LOAD_FILES = False"})
        self.assertEqual(s.starting("COPY INTO"), [])
        self.assertEqual(result["load"]["status"], "SKIPPED")


class FirstLoadFromTableTests(unittest.TestCase):
    """Nothing registered yet, but the target table exists: its columns become the baseline and
    the file is checked against them."""

    TABLE = {"ACCOUNT_ID": ("NUMBER(38,0)", "N"), "ACCOUNTNAME": "VARCHAR(16777216)", "OPENDATE": "DATE",
             "MD_FILENAME": "VARCHAR(16777216)", "MD_INSERT_TIMESTAMP": "TIMESTAMP_NTZ(9)"}

    def run_case(self, incoming, table=None, **replace):
        s = FakeSnowflake(incoming, registered=[], table_cols=table or self.TABLE)
        ns, out = run_notebook(s, replace)
        return s, ns["results"][-1], out

    @staticmethod
    def baseline_inserts(s):
        return [q for q in s.starting(f"INSERT INTO {REGISTRY_TABLE}") if "'DRIFTGUARD_TABLE_BASELINE'" in q]

    def test_matching_file_registers_table_columns_and_loads(self):
        s, result, out = self.run_case(SAME)
        self.assertEqual(result["outcome"], "NO_DRIFT")
        self.assertEqual(result["baseline_source"], "TARGET_TABLE")
        inserts = self.baseline_inserts(s)
        self.assertEqual(len(inserts), 3)                                  # MD_* columns left out
        self.assertFalse(any("MD_" in q.split("WHERE NOT EXISTS")[0] for q in inserts))
        self.assertIn("'ACCOUNT_ID', 'NUMBER(38,0)', 'NUMERIC', FALSE", inserts[0])   # NOT NULL kept
        self.assertIn("'ACCOUNTNAME', 'VARCHAR(16777216)', 'TEXT', TRUE", inserts[1])
        self.assertTrue(all("WHERE NOT EXISTS" in q for q in inserts))      # safe to repeat
        self.assertEqual(s.event_inserts(), [])                            # no NO_BASELINE event
        self.assertIn("registered 3 column(s) from", out)
        self.assertEqual(len(s.starting("COPY INTO")), 1)

    def test_new_column_is_healed_against_the_table_baseline(self):
        s, result, _ = self.run_case(WITH_EMAIL)
        self.assertEqual(result["outcome"], "AUTO_HEAL")
        self.assertEqual([p[3] for p in s.event_inserts()], ["COLUMN_ADDED"])
        self.assertIn('ADD COLUMN "EMAIL" TEXT', s.starting("ALTER TABLE")[0])
        self.assertEqual(len(s.starting("COPY INTO")), 1)

    def test_renames_are_blocked_against_the_table_baseline(self):
        s, result, _ = self.run_case(TWO_RENAMES)
        self.assertEqual(result["outcome"], "BLOCKED")
        self.assertEqual(sorted(p[3] for p in s.event_inserts()), ["COLUMN_RENAMED", "COLUMN_RENAMED"])
        self.assertEqual(s.starting("COPY INTO"), [])

    def test_table_baseline_wins_over_file_baseline(self):
        s, result, _ = self.run_case(SAME, **{"AUTO_REGISTER_BASELINE = False": "AUTO_REGISTER_BASELINE = True"})
        self.assertEqual(result["outcome"], "NO_DRIFT")
        self.assertFalse(any("'DRIFTGUARD_BASELINE'" in q for q in s.queries))

    def test_switched_off_falls_back_to_no_baseline(self):
        s, result, _ = self.run_case(SAME, **{"BASELINE_FROM_TARGET_TABLE = True": "BASELINE_FROM_TARGET_TABLE = False"})
        self.assertEqual(result["outcome"], "NO_BASELINE")
        self.assertEqual(self.baseline_inserts(s), [])

    def test_unregistrable_table_column_falls_back_to_no_baseline(self):
        table = dict(self.TABLE, **{"BAD NAME": "VARCHAR(16777216)"})
        s, result, out = self.run_case(SAME, table=table)
        self.assertEqual(result["outcome"], "NO_BASELINE")
        self.assertEqual(self.baseline_inserts(s), [])
        self.assertIn("unsafe column name", out)

    def test_no_target_table_still_stops(self):
        s = FakeSnowflake(SAME, registered=[], fail=["DESC TABLE"])
        ns, _ = run_notebook(s)
        self.assertEqual(ns["results"][-1]["outcome"], "NO_BASELINE")


class RerunTests(unittest.TestCase):
    """Running the detector again on the same file logs nothing twice."""

    def test_rerun_logs_nothing_new_and_keeps_the_outcome(self):
        cases = {"two renames": dict(incoming=TWO_RENAMES),
                 "empty file": dict(incoming=[], data_rows=None),
                 "first load": dict(incoming=SAME[:2], registered=[]),
                 "added column": dict(incoming=WITH_EMAIL)}
        for name, kw in cases.items():
            with self.subTest(name):
                s1 = FakeSnowflake(**kw)
                ns1, _ = run_notebook(s1)
                s2 = FakeSnowflake(logged=logged_rows(ns1), **kw)
                ns2, out2 = run_notebook(s2)
                self.assertGreater(len(s1.event_inserts()), 0)
                self.assertEqual(s2.event_inserts(), [])
                self.assertEqual(ns1["results"][-1]["outcome"], ns2["results"][-1]["outcome"])
                self.assertIn("already logged", out2.lower())

    def test_rerun_heal_closes_the_earlier_runs_event_by_file(self):
        s1 = FakeSnowflake(WITH_EMAIL)
        ns1, _ = run_notebook(s1)
        s2 = FakeSnowflake(WITH_EMAIL, logged=logged_rows(ns1))
        run_notebook(s2)
        close = [q for q in s2.starting("UPDATE") if "AUTO_RESOLVED" in q][0]
        self.assertIn("DRIFT_DETAILS:file_name::STRING = ?", close)
        self.assertEqual(params(close)[-1], FILE_NAME)

    def test_unrelated_logged_rows_do_not_suppress_new_events(self):
        other = [{"DRIFT_TYPE": "COLUMN_RENAMED", "COLUMN_NAME": "X", "INCOMING_VALUE": "Y", "REGISTERED_VALUE": "X"}]
        s = FakeSnowflake(TWO_RENAMES, logged=other)
        run_notebook(s)
        self.assertEqual(len(s.event_inserts()), 2)


class HalfFinishedHealTests(unittest.TestCase):
    """A run that stops part-way through auto-heal can be re-run to finish it."""

    def test_failed_registry_insert_then_rerun(self):
        s1 = FakeSnowflake(WITH_EMAIL, fail=[f"INSERT INTO {REGISTRY_TABLE}"])
        ns1, out1 = run_notebook(s1)                                   # must not crash
        self.assertIn("ROLLBACK", s1.statement_kinds())
        self.assertNotIn("COMMIT", s1.statement_kinds())
        self.assertEqual(s1.starting("COPY INTO"), [])                 # not loaded: heal incomplete
        self.assertIn("Not loading", out1)

        table = {"ACCOUNT_ID": "NUMBER(38,0)", "ACCOUNTNAME": "VARCHAR(16777216)", "OPENDATE": "DATE",
                 "EMAIL": "VARCHAR(16777216)"}                         # run 1's ALTER did happen
        s2 = FakeSnowflake(WITH_EMAIL, logged=logged_rows(ns1), table_cols=table)
        run_notebook(s2)
        kinds = s2.statement_kinds()
        self.assertNotIn("ALTER", kinds)
        self.assertEqual(kinds[-4:], ["BEGIN", "INSERT", "UPDATE", "COMMIT"])
        self.assertEqual(s2.event_inserts(), [])
        self.assertEqual(len(s2.starting("COPY INTO")), 1)


class QueueModeTests(unittest.TestCase):
    """Event-driven runs: files come from the queue, outcomes go back to it."""

    def test_queue_mode(self):
        queued = FILE_NAME.replace(".csv", "_next.csv")
        table = {"ACCOUNT_ID": "NUMBER(38,0)", "ACCOUNTNAME": "VARCHAR(16777216)", "OPENDATE": "DATE",
                 "MD_FILENAME": "VARCHAR(16777216)", "MD_INSERT_TIMESTAMP": "TIMESTAMP_NTZ(9)"}
        s = FakeSnowflake(SAME, table_cols=table, queue=[
            {"QUEUE_ID": 1, "RELATIVE_PATH": STAGE_FOLDER + queued},
            {"QUEUE_ID": 2, "RELATIVE_PATH": "dw/clients/elsewhere/positions/p.csv"},
            {"QUEUE_ID": 3, "RELATIVE_PATH": STAGE_FOLDER + "odd name'.csv"}])
        run_notebook(s, {QUEUE_SWITCH: "USE_FILE_QUEUE = True"})

        infer = [q for q in s.queries if "INFER_SCHEMA" in q]
        self.assertEqual(len(infer), 1)
        self.assertIn(f"FILES => '{queued}'", infer[0])

        copy = s.starting("COPY INTO")
        self.assertEqual(len(copy), 1)
        self.assertIn(f"FILES = ('{queued}')", copy[0])
        self.assertIn("MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE", copy[0])
        self.assertIn("INCLUDE_METADATA = (MD_FILENAME = METADATA$FILENAME, "
                      "MD_INSERT_TIMESTAMP = METADATA$START_SCAN_TIME)", copy[0])
        self.assertNotIn("MD_FILE_TIMESTAMP", copy[0])                  # the table has no such column

        updates = s.starting(f"UPDATE {QUEUE_TABLE}")
        self.assertTrue(any("QUEUE_ID IN (2)" in q and "No TABLES_TO_CHECK entry" in q for q in updates))
        self.assertTrue(any("QUEUE_ID IN (3)" in q and "does not accept" in q for q in updates))
        done = [q for q in updates if "OUTCOME = ?" in q]
        self.assertEqual([params(q) for q in done], [["DONE", "NO_DRIFT", "LOADED", "12 row(s) loaded", 1]])

    def test_run_by_hand_ignores_the_queue(self):
        s = FakeSnowflake(SAME, queue=[{"QUEUE_ID": 1, "RELATIVE_PATH": STAGE_FOLDER + "other.csv"}])
        run_notebook(s)
        self.assertEqual(s.starting("SELECT QUEUE_ID"), [])
        self.assertIn(f"FILES => '{FILE_NAME}'", [q for q in s.queries if "INFER_SCHEMA" in q][0])


if __name__ == "__main__":
    unittest.main()
