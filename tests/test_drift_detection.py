"""Unit tests for the pure functions in drift_detection_layer.ipynb.

The notebook needs Snowflake to run, but its drift logic does not. This file loads only
the cells that define pure functions and tests them without a session.

Run from the repo folder:
    python -m unittest discover -s tests -v

Tests marked expectedFailure describe known gaps (see the code review). They pass the
suite while the gap exists; when a fix lands, unittest reports "unexpected success",
which is the cue to remove the marker.
"""
import json
import re
import unittest
from datetime import datetime
from pathlib import Path

NOTEBOOK = Path(__file__).resolve().parent.parent / "drift_detection_layer.ipynb"

# Cells are found by a function they define, not by position, so reordering is safe.
PURE_CELLS = [
    "def get_type_family(",
    "def file_has_data_rows(",
    "def order_by_table(",
    "def detect_drift(",
    "def determine_outcome(",
    "def persist_drift_events(",
    "def safe_identifier(",
    "def build_copy_sql(",
]


def load_notebook_functions():
    nb = json.loads(NOTEBOOK.read_text(encoding="utf-8"))
    sources = ["".join(c["source"]) if isinstance(c["source"], list) else c["source"]
               for c in nb["cells"] if c["cell_type"] == "code"]
    ns = {"json": json, "re": re, "datetime": datetime}
    for marker in PURE_CELLS:
        matches = [s for s in sources if marker in s]
        if len(matches) != 1:
            raise RuntimeError(f"expected one cell defining {marker!r}, found {len(matches)}")
        exec(compile(matches[0], f"{NOTEBOOK.name}:{marker}", "exec"), ns)
    return ns


NB = load_notebook_functions()
get_type_family = NB["get_type_family"]
detect_drift = NB["detect_drift"]
determine_outcome = NB["determine_outcome"]
is_compatible_inference = NB["is_compatible_inference"]
safe_identifier = NB["safe_identifier"]
safe_data_type = NB["safe_data_type"]
AUTO_HEAL_OUTCOMES = NB["AUTO_HEAL_OUTCOMES"]

CLIENT, TABLE = "CLIENT_A", "ACCOUNTS"


def col(name, data_type, nullable=True):
    return {"column_name": name, "data_type": data_type,
            "column_type_family": get_type_family(data_type), "is_nullable": nullable}


REGISTERED = [
    col("ACCOUNT_ID", "NUMBER(38,0)", nullable=False),
    col("ACCOUNTNAME", "TEXT"),
    col("OPENDATE", "DATE"),
    col("BALANCE", "NUMBER(18,2)"),
]


def run(incoming, registered=REGISTERED, positions_reliable=True, check_nullability=False):
    # REGISTERED is listed in table order, so positions are reliable unless a test says not
    events = detect_drift(incoming, registered, CLIENT, TABLE,
                          positions_reliable=positions_reliable, check_nullability=check_nullability)
    return events, determine_outcome(events)


def types(events):
    return sorted(e["drift_type"] for e in events)


class TypeFamilyTests(unittest.TestCase):
    def test_families(self):
        cases = {
            "NUMBER(38, 0)": "NUMERIC", "FLOAT": "NUMERIC", "DECIMAL(10,2)": "NUMERIC",
            "TEXT": "TEXT", "VARCHAR(16777216)": "TEXT",
            "DATE": "DATE", "TIMESTAMP_NTZ(9)": "TIMESTAMP",
            "BOOLEAN": "BOOLEAN", "VARIANT": "SEMI_STRUCTURED", "BINARY": "BINARY",
            "GEOGRAPHY": "OTHER",
        }
        for dt, fam in cases.items():
            with self.subTest(dt=dt):
                self.assertEqual(get_type_family(dt), fam)

    def test_case_insensitive(self):
        self.assertEqual(get_type_family("number(10,2)"), "NUMERIC")


class CompatibilityTests(unittest.TestCase):
    def test_same_family_compatible(self):
        self.assertTrue(is_compatible_inference("NUMERIC", "NUMERIC"))

    def test_text_inferred_for_registered_date_is_compatible(self):
        # INFER_SCHEMA often reads dates as text
        self.assertTrue(is_compatible_inference("TEXT", "DATE"))

    def test_text_inferred_for_registered_numeric_is_drift(self):
        self.assertFalse(is_compatible_inference("TEXT", "NUMERIC"))


class DetectDriftTests(unittest.TestCase):
    def test_no_drift(self):
        events, outcome = run(list(REGISTERED))
        self.assertEqual(events, [])
        self.assertEqual(outcome, "NO_DRIFT")

    def test_column_added(self):
        events, outcome = run(REGISTERED + [col("EMAIL", "TEXT")])
        self.assertEqual(types(events), ["COLUMN_ADDED"])
        e = events[0]
        self.assertEqual((e["column_name"], e["severity"], e["classification"]),
                         ("EMAIL", "LOW", "NON_BREAKING"))
        self.assertEqual(json.loads(e["drift_details"])["data_type"], "TEXT")
        self.assertEqual(outcome, "AUTO_HEAL")

    def test_column_removed(self):
        events, outcome = run([c for c in REGISTERED if c["column_name"] != "BALANCE"])
        self.assertEqual(types(events), ["COLUMN_REMOVED"])
        self.assertEqual(events[0]["severity"], "MEDIUM")
        self.assertEqual(outcome, "NOTIFY")

    def test_rename_same_position(self):
        incoming = [col("ACCOUNT_ID", "NUMBER(38,0)", False), col("ACCT_NAME", "TEXT"),
                    col("OPENDATE", "DATE"), col("BALANCE", "NUMBER(18,2)")]
        events, outcome = run(incoming)
        self.assertEqual(types(events), ["COLUMN_RENAMED"])
        e = events[0]
        self.assertEqual((e["column_name"], e["incoming_value"], e["registered_value"]),
                         ("ACCOUNTNAME", "ACCT_NAME", "ACCOUNTNAME"))
        details = json.loads(e["drift_details"])
        self.assertEqual((details["old_position"], details["new_position"]), (1, 1))
        self.assertTrue(details["position_adjacent"])
        self.assertEqual(outcome, "BLOCKED")

    def test_add_and_remove_unrelated_is_not_rename(self):
        # removed DATE at position 2, added NUMERIC at position 0: neither adjacent nor compatible
        incoming = [col("SCORE", "NUMBER(5,0)"), col("ACCOUNT_ID", "NUMBER(38,0)", False),
                    col("ACCOUNTNAME", "TEXT"), col("BALANCE", "NUMBER(18,2)")]
        events, outcome = run(incoming)
        self.assertEqual(types(events), ["COLUMN_ADDED", "COLUMN_REMOVED"])
        self.assertEqual(outcome, "AUTO_HEAL_AND_NOTIFY")

    def test_type_family_change_blocks(self):
        incoming = [col("ACCOUNT_ID", "TEXT", False)] + REGISTERED[1:]
        events, outcome = run(incoming)
        self.assertEqual(types(events), ["TYPE_FAMILY_CHANGED"])
        details = json.loads(events[0]["drift_details"])
        self.assertEqual((details["incoming_family"], details["registered_family"]), ("TEXT", "NUMERIC"))
        self.assertEqual(outcome, "BLOCKED")

    def test_compatible_inference_is_not_drift(self):
        incoming = REGISTERED[:2] + [col("OPENDATE", "TEXT")] + REGISTERED[3:]
        events, _ = run(incoming)
        self.assertEqual(events, [])

    def test_events_share_one_load_id(self):
        incoming = [col("ACCOUNT_ID", "TEXT", False)] + REGISTERED[1:] + [col("EMAIL", "TEXT")]
        events, _ = run(incoming)
        self.assertEqual(len({e["load_id"] for e in events}), 1)
        self.assertTrue(events[0]["load_id"].startswith(f"DRIFT_{CLIENT}_{TABLE}_"))

    def renames(self, events):
        return sorted((e["registered_value"], e["incoming_value"])
                      for e in events if e["drift_type"] == "COLUMN_RENAMED")

    def test_two_renames_block_and_pair_correctly(self):
        """Fix for A1: two renames used to become 2 ADDED + 2 REMOVED and be auto-healed."""
        incoming = [col("ACCOUNT_ID", "NUMBER(38,0)", False), col("ACCT_NAME", "TEXT"),
                    col("OPEN_DT", "DATE"), col("BALANCE", "NUMBER(18,2)")]
        events, outcome = run(incoming)
        self.assertEqual(types(events), ["COLUMN_RENAMED", "COLUMN_RENAMED"])
        self.assertEqual(self.renames(events), [("ACCOUNTNAME", "ACCT_NAME"), ("OPENDATE", "OPEN_DT")])
        self.assertEqual(outcome, "BLOCKED")
        self.assertNotIn(outcome, AUTO_HEAL_OUTCOMES)

    def test_three_renames_all_reported(self):
        incoming = [col("ACCT_ID", "NUMBER(38,0)", False), col("ACCT_NAME", "TEXT"),
                    col("OPEN_DT", "DATE"), col("BALANCE", "NUMBER(18,2)")]
        events, outcome = run(incoming)
        self.assertEqual(self.renames(events), [("ACCOUNTNAME", "ACCT_NAME"),
                                                ("ACCOUNT_ID", "ACCT_ID"), ("OPENDATE", "OPEN_DT")])
        self.assertEqual(outcome, "BLOCKED")

    def test_rename_plus_new_column(self):
        """A rename plus an unrelated new column: the rename blocks, the new column is reported
        as ADDED (and, being in a BLOCKED load, is not auto-healed)."""
        incoming = [col("ACCOUNT_ID", "NUMBER(38,0)", False), col("ACCT_NAME", "TEXT"),
                    col("OPENDATE", "DATE"), col("BALANCE", "NUMBER(18,2)"), col("RISK_SCORE", "NUMBER(5,0)")]
        events, outcome = run(incoming)
        self.assertEqual(types(events), ["COLUMN_ADDED", "COLUMN_RENAMED"])
        self.assertEqual(self.renames(events), [("ACCOUNTNAME", "ACCT_NAME")])
        self.assertEqual(outcome, "BLOCKED")

    def test_rename_plus_dropped_column(self):
        """Used to be ADDED + 2 REMOVED, i.e. AUTO_HEAL_AND_NOTIFY."""
        incoming = [col("ACCOUNT_ID", "NUMBER(38,0)", False), col("ACCT_NAME", "TEXT"),
                    col("OPENDATE", "DATE")]
        events, outcome = run(incoming)
        self.assertEqual(types(events), ["COLUMN_REMOVED", "COLUMN_RENAMED"])
        self.assertEqual(self.renames(events), [("ACCOUNTNAME", "ACCT_NAME")])
        self.assertEqual(outcome, "BLOCKED")

    def test_pairing_prefers_compatible_over_adjacent_only(self):
        # ACCOUNTNAME (TEXT, pos 1) removed. SCORE is adjacent but NUMERIC; ACCT_NAME is
        # adjacent and TEXT. ACCT_NAME is the rename; SCORE is a new column.
        incoming = [col("ACCOUNT_ID", "NUMBER(38,0)", False), col("SCORE", "NUMBER(5,0)"),
                    col("ACCT_NAME", "TEXT"), col("OPENDATE", "DATE"), col("BALANCE", "NUMBER(18,2)")]
        events, _ = run(incoming)
        self.assertEqual(self.renames(events), [("ACCOUNTNAME", "ACCT_NAME")])
        self.assertEqual([e["column_name"] for e in events if e["drift_type"] == "COLUMN_ADDED"], ["SCORE"])

    def test_pairing_is_deterministic(self):
        incoming = [col("ACCT_ID", "NUMBER(38,0)", False), col("ACCT_NAME", "TEXT"),
                    col("OPEN_DT", "DATE"), col("BALANCE", "NUMBER(18,2)")]
        # pairing walks Python sets, whose order can vary; the result must not
        first = self.renames(run(incoming)[0])
        for _ in range(20):
            self.assertEqual(self.renames(run(incoming)[0]), first)

    def test_rename_plus_type_change_reports_both(self):
        """Fix for A3: the rename rule used to return early, so other columns were never type-checked."""
        incoming = [col("ACCOUNT_ID", "TEXT", False), col("ACCT_NAME", "TEXT"),
                    col("OPENDATE", "DATE"), col("BALANCE", "NUMBER(18,2)")]
        events, outcome = run(incoming)
        self.assertEqual(types(events), ["COLUMN_RENAMED", "TYPE_FAMILY_CHANGED"])
        self.assertEqual(outcome, "BLOCKED")

    def test_digits_in_text_column_is_not_drift(self):
        """Fix for A6: a TEXT column whose values are all digits in one file used to be
        flagged HIGH / BLOCKED. Anything loads into a TEXT column."""
        registered = REGISTERED + [col("ZIP", "TEXT")]
        for inferred in ["NUMBER(5,0)", "DATE", "TIMESTAMP_NTZ(9)", "BOOLEAN"]:
            with self.subTest(inferred=inferred):
                events, _ = run(REGISTERED + [col("ZIP", inferred)], registered)
                self.assertEqual(events, [])

    def test_text_in_numeric_column_is_still_drift(self):
        incoming = [col("ACCOUNT_ID", "TEXT", False)] + REGISTERED[1:]
        self.assertEqual(types(run(incoming)[0]), ["TYPE_FAMILY_CHANGED"])


class PrecisionTests(unittest.TestCase):
    """A8: precision within NUMERIC. INFER_SCHEMA sizes types to the data, so only values that
    do not fit the registered type are drift."""
    change = staticmethod(NB["precision_change"])

    def with_balance(self, dt):
        return run(REGISTERED[:3] + [col("BALANCE", dt)])          # registered NUMBER(18,2)

    def test_smaller_values_fit_and_are_not_drift(self):
        for dt in ["NUMBER(5,0)", "NUMBER(5, 2)", "NUMBER(18,2)", "NUMBER(10,1)"]:
            with self.subTest(dt=dt):
                self.assertEqual(self.with_balance(dt)[0], [])

    def test_more_whole_digits_is_widened_and_auto_heals(self):
        events, outcome = self.with_balance("NUMBER(22, 2)")        # 20 whole digits vs 16
        self.assertEqual(types(events), ["PRECISION_WIDENED"])
        d = json.loads(events[0]["drift_details"])
        self.assertEqual((d["new_type"], d["registered_type"]), ("NUMBER(22,2)", "NUMBER(18,2)"))
        self.assertEqual(events[0]["severity"], "LOW")
        self.assertEqual(outcome, "AUTO_HEAL")

    def test_widening_keeps_the_registered_scale(self):
        events, _ = self.with_balance("NUMBER(20,0)")              # 20 whole digits, no decimals
        self.assertEqual(json.loads(events[0]["drift_details"])["new_type"], "NUMBER(22,2)")

    def test_more_decimal_places_is_loss_and_blocks(self):
        events, outcome = self.with_balance("NUMBER(18,4)")
        self.assertEqual(types(events), ["PRECISION_LOSS"])
        self.assertIn("rounded", json.loads(events[0]["drift_details"])["reason"])
        self.assertEqual((events[0]["severity"], outcome), ("HIGH", "BLOCKED"))

    def test_beyond_38_digits_is_loss(self):
        kind, new_type, why = self.change("NUMBER(38,0)", "NUMBER(10,8)")
        self.assertEqual((kind, new_type), ("PRECISION_LOSS", None))
        self.assertIn("38", why)

    def test_types_without_precision_are_not_compared(self):
        for inc, reg in [("FLOAT", "NUMBER(10,2)"), ("NUMBER(10,2)", "FLOAT"), ("REAL", "DOUBLE")]:
            with self.subTest(inc=inc, reg=reg):
                self.assertIsNone(self.change(inc, reg))

    def test_number_precision_parsing(self):
        p = NB["number_precision"]
        self.assertEqual(p("NUMBER(38, 0)"), (38, 0))
        self.assertEqual(p("decimal(10,2)"), (10, 2))
        self.assertEqual(p("NUMBER(5)"), (5, 0))
        self.assertEqual(p("INTEGER"), (38, 0))
        self.assertIsNone(p("FLOAT"))
        self.assertIsNone(p("TEXT"))


class NullabilityTests(unittest.TestCase):
    """A8: nullability. Off by default (CHECK_NULLABILITY): it is opt-in because it
    relies on INFER_SCHEMA's NULLABLE reflecting the file's data."""
    nulls_in_id = [col("ACCOUNT_ID", "NUMBER(38,0)", nullable=True)] + REGISTERED[1:]

    def test_off_by_default(self):
        self.assertEqual(run(self.nulls_in_id)[0], [])

    def test_not_null_column_with_nulls_is_flagged_when_on(self):
        events, outcome = run(self.nulls_in_id, check_nullability=True)
        self.assertEqual(types(events), ["NULLABILITY_CHANGED"])
        e = events[0]
        self.assertEqual((e["column_name"], e["incoming_value"], e["registered_value"], e["severity"]),
                         ("ACCOUNT_ID", "NULLABLE", "NOT NULL", "MEDIUM"))
        self.assertEqual(outcome, "NOTIFY")

    def test_nullable_column_without_nulls_is_fine(self):
        incoming = REGISTERED[:1] + [col("ACCOUNTNAME", "TEXT", nullable=False)] + REGISTERED[2:]
        self.assertEqual(run(incoming, check_nullability=True)[0], [])

    def test_config_default_is_off(self):
        nb = json.loads(NOTEBOOK.read_text(encoding="utf-8"))
        config = next("".join(c["source"]) for c in nb["cells"]
                      if c["cell_type"] == "code" and "REGISTRY_TABLE = " in "".join(c["source"]))
        self.assertRegex(config, r"(?m)^CHECK_NULLABILITY = False\b")


class RenameByNameTests(unittest.TestCase):
    """A4 / A5: renames need a compatible type and either a similar name or (only when column
    positions are known) an adjacent position."""
    sim = staticmethod(NB["name_similarity"])

    def test_name_similarity(self):
        for a, b in [("ACCOUNTNAME", "ACCT_NAME"), ("OPENDATE", "OPEN_DT"), ("ACCOUNT_ID", "ACCT_ID"),
                     ("ACCOUNTSTATUS", "ACCOUNT_STATUS"), ("BALANCE", "BAL_AMT")]:
            with self.subTest(a=a, b=b):
                self.assertGreaterEqual(self.sim(a, b), NB["RENAME_NAME_SIMILARITY"])
        for a, b in [("FAXNUMBER", "EMAIL"), ("ID", "ACCOUNT_ID"), ("NAME", "EMAIL"), ("OPENDATE", "SCORE")]:
            with self.subTest(a=a, b=b):
                self.assertLess(self.sim(a, b), NB["RENAME_NAME_SIMILARITY"])

    def drop_fax_add_email(self, email_pos):
        registered = REGISTERED + [col("FAXNUMBER", "TEXT")]           # FAXNUMBER at position 4
        incoming = list(REGISTERED)
        incoming.insert(email_pos, col("EMAIL", "TEXT"))
        return registered, incoming

    def test_unrelated_drop_and_add_is_not_a_rename(self):
        """Fix for A4: used to be paired as a rename just because both are TEXT."""
        registered, incoming = self.drop_fax_add_email(0)               # far from FAXNUMBER
        events, outcome = run(incoming, registered)
        self.assertEqual(types(events), ["COLUMN_ADDED", "COLUMN_REMOVED"])
        self.assertEqual(outcome, "AUTO_HEAL_AND_NOTIFY")

    def test_adjacent_dissimilar_counts_only_with_reliable_positions(self):
        """Fix for A5: adjacency is evidence only when positions come from the table."""
        registered, incoming = self.drop_fax_add_email(4)               # EMAIL where FAXNUMBER was
        self.assertEqual(types(run(incoming, registered, positions_reliable=True)[0]), ["COLUMN_RENAMED"])
        self.assertEqual(types(run(incoming, registered, positions_reliable=False)[0]),
                         ["COLUMN_ADDED", "COLUMN_REMOVED"])

    def test_similar_name_is_a_rename_even_without_positions(self):
        incoming = [col("ACCOUNT_ID", "NUMBER(38,0)", False), col("ACCT_NAME", "TEXT"),
                    col("OPENDATE", "DATE"), col("BALANCE", "NUMBER(18,2)")]
        events, _ = run(list(reversed(incoming)), positions_reliable=False)
        self.assertEqual(types(events), ["COLUMN_RENAMED"])
        self.assertGreaterEqual(json.loads(events[0]["drift_details"])["name_similarity"], 0.9)

    def test_similar_name_but_incompatible_type_is_not_a_rename(self):
        incoming = REGISTERED[:3] + [col("BAL_AMT", "TEXT")]           # BALANCE was NUMERIC
        self.assertEqual(types(run(incoming)[0]), ["COLUMN_ADDED", "COLUMN_REMOVED"])


class TableOrderTests(unittest.TestCase):
    order = staticmethod(NB["order_by_table"])

    def test_registered_columns_take_the_table_order(self):
        shuffled = [REGISTERED[2], REGISTERED[0], REGISTERED[3], REGISTERED[1]]
        table = {"ACCOUNT_ID": "NUMBER(38,0)", "ACCOUNTNAME": "TEXT", "OPENDATE": "DATE",
                 "BALANCE": "NUMBER(18,2)", "MD_INSERT_TIMESTAMP": "TIMESTAMP_NTZ(9)"}
        ordered, reliable = self.order(shuffled, table)
        self.assertEqual([c["column_name"] for c in ordered], ["ACCOUNT_ID", "ACCOUNTNAME", "OPENDATE", "BALANCE"])
        self.assertTrue(reliable)

    def test_unreadable_table_means_unreliable(self):
        self.assertEqual(self.order(REGISTERED, None), (REGISTERED, False))
        self.assertEqual(self.order(REGISTERED, {}), (REGISTERED, False))

    def test_registered_column_missing_from_table_means_unreliable(self):
        ordered, reliable = self.order(REGISTERED, {"ACCOUNT_ID": "NUMBER(38,0)", "OPENDATE": "DATE"})
        self.assertFalse(reliable)
        self.assertEqual([c["column_name"] for c in ordered][:2], ["ACCOUNT_ID", "OPENDATE"])


class SourceFileTests(unittest.TestCase):
    attach = staticmethod(NB["attach_source_file"])

    def test_every_event_records_its_file(self):
        incoming = [col("ACCOUNT_ID", "TEXT", False), col("ACCT_NAME", "TEXT"),
                    col("OPENDATE", "DATE"), col("BALANCE", "NUMBER(18,2)"), col("RISK", "NUMBER(5,0)")]
        events = self.attach(detect_drift(incoming, REGISTERED, CLIENT, TABLE), "@STAGE/acct/", "a_20260314.csv")
        self.assertEqual(types(events), ["COLUMN_ADDED", "COLUMN_RENAMED", "TYPE_FAMILY_CHANGED"])
        for e in events:
            d = json.loads(e["drift_details"])
            self.assertEqual((d["stage_path"], d["file_name"]), ("@STAGE/acct/", "a_20260314.csv"))

    def test_existing_details_are_kept(self):
        # auto-heal reads data_type / column_type_family / is_nullable from these details
        added = self.attach(detect_drift(REGISTERED + [col("EMAIL", "TEXT")], REGISTERED, CLIENT, TABLE),
                            "@S/", "f.csv")[0]
        d = json.loads(added["drift_details"])
        self.assertEqual((d["data_type"], d["column_type_family"], d["is_nullable"]), ("TEXT", "TEXT", True))
        rename = self.attach(detect_drift([col("ACCOUNT_ID", "NUMBER(38,0)", False), col("ACCT_NAME", "TEXT"),
                                           col("OPENDATE", "DATE"), col("BALANCE", "NUMBER(18,2)")],
                                          REGISTERED, CLIENT, TABLE), "@S/", "f.csv")[0]
        self.assertEqual(json.loads(rename["drift_details"])["new_name"], "ACCT_NAME")

    def test_no_events_is_fine(self):
        self.assertEqual(self.attach([], "@S/", "f.csv"), [])


class OutcomeTests(unittest.TestCase):
    def ev(self, *drift_types):
        return [{"drift_type": t} for t in drift_types]

    def test_outcomes(self):
        cases = [
            ((), "NO_DRIFT"),
            (("COLUMN_ADDED",), "AUTO_HEAL"),
            (("COLUMN_REMOVED",), "NOTIFY"),
            (("COLUMN_ADDED", "COLUMN_REMOVED"), "AUTO_HEAL_AND_NOTIFY"),
            (("COLUMN_RENAMED",), "BLOCKED"),
            (("TYPE_FAMILY_CHANGED", "COLUMN_ADDED"), "BLOCKED"),
            (("PRECISION_WIDENED",), "AUTO_HEAL"),
            (("PRECISION_WIDENED", "COLUMN_ADDED"), "AUTO_HEAL"),
            (("PRECISION_LOSS",), "BLOCKED"),
            (("PRECISION_LOSS", "PRECISION_WIDENED"), "BLOCKED"),
            (("NULLABILITY_CHANGED",), "NOTIFY"),
            (("NULLABILITY_CHANGED", "COLUMN_ADDED"), "AUTO_HEAL_AND_NOTIFY"),
        ]
        for drift_types, expected in cases:
            with self.subTest(drift_types=drift_types):
                self.assertEqual(determine_outcome(self.ev(*drift_types)), expected)

    def test_blocked_load_never_auto_heals(self):
        # Fix for A2: an added column in a BLOCKED load must not alter the table
        self.assertNotIn("BLOCKED", AUTO_HEAL_OUTCOMES)
        self.assertNotIn("NOTIFY", AUTO_HEAL_OUTCOMES)
        self.assertIn("AUTO_HEAL", AUTO_HEAL_OUTCOMES)
        self.assertIn("AUTO_HEAL_AND_NOTIFY", AUTO_HEAL_OUTCOMES)


class IdentifierSafetyTests(unittest.TestCase):
    def test_plain_names_are_quoted(self):
        self.assertEqual(safe_identifier("ACCT_NAME"), '"ACCT_NAME"')
        self.assertEqual(safe_identifier("_X1$"), '"_X1$"')

    def test_reserved_words_are_safe_once_quoted(self):
        self.assertEqual(safe_identifier("ORDER"), '"ORDER"')

    def test_unsafe_names_rejected(self):
        for bad in ["ACCT NAME", "ACCT-NAME", "1COL", 'A"B', "X; DROP TABLE T",
                    "lower", "", None, 42]:
            with self.subTest(name=bad):
                self.assertIsNone(safe_identifier(bad))

    def test_plain_types_accepted(self):
        for ok in ["TEXT", "NUMBER(38, 0)", "NUMBER(38,0)", "TIMESTAMP_NTZ(9)",
                   "VARCHAR(16777216)", "BOOLEAN", " DATE "]:
            with self.subTest(dt=ok):
                self.assertEqual(safe_data_type(ok), ok.strip())

    def test_unsafe_types_rejected(self):
        for bad in ["TEXT; DROP TABLE T", "NUMBER(38,0)) --", "TEXT DEFAULT 'x'",
                    "DOUBLE PRECISION", "", None]:
            with self.subTest(dt=bad):
                self.assertIsNone(safe_data_type(bad))


class _FakeSession:
    """Records SQL instead of running it. respond(query) may return rows or raise.
    Bind parameters are kept in .params (aligned with .queries) and also appended to the
    recorded text as ' -- params: [...]', so a check can see the values either way."""
    def __init__(self, respond=None):
        self.queries = []
        self.params = []
        self.respond = respond or (lambda q: [])
        self._last = None

    def sql(self, q, params=None):
        self._last = " ".join(q.split()) + (f" -- params: {params!r}" if params else "")
        self.queries.append(self._last)
        self.params.append(params)
        return self

    def collect(self):
        return self.respond(self._last)


def s_params(recorded: str):
    """The bind parameters appended to a recorded query by _FakeSession."""
    import ast
    return ast.literal_eval(recorded.split(" -- params: ", 1)[1])


def _first(queries, prefix):
    """The first recorded query starting with prefix (fails the test if there is none)."""
    found = [q for q in queries if q.startswith(prefix)]
    if not found:
        raise AssertionError(f"no query starting with {prefix!r} in {queries}")
    return found[0]


def _scripted(table_columns=None, fail_on=()):
    """Fake responses: DESC TABLE returns table_columns ({name: type}, or raise if None is
    given as 'fail'); any query starting with a prefix in fail_on raises."""
    def respond(q):
        for prefix in fail_on:
            if q.startswith(prefix):
                raise RuntimeError(f"simulated failure: {prefix}")
        if q.startswith("DESC TABLE"):
            return [{"name": n, "type": t} for n, t in (table_columns or {}).items()]
        return []
    return respond


class AutoHealTests(unittest.TestCase):
    def setUp(self):
        NB["REGISTRY_TABLE"] = "DB.SCH.DRIFTGUARD_SCHEMA_REGISTRY"
        NB["DRIFT_EVENT_TABLE"] = "DB.SCH.DRIFTGUARD_DRIFT_DETECT"
        self.session = _FakeSession()

    def heal(self, *cols):
        events = detect_drift(REGISTERED + list(cols), REGISTERED, CLIENT, TABLE)
        return NB["auto_heal_registry"](self.session, events, CLIENT, TABLE, "DB.SCH.ACCOUNTS")

    def test_plain_column_is_added_quoted_and_closed(self):
        self.assertEqual(self.heal(col("EMAIL", "TEXT")), 1)
        q = self.session.queries
        self.assertIn('ALTER TABLE DB.SCH.ACCOUNTS ADD COLUMN "EMAIL" TEXT', _first(q, "ALTER TABLE"))
        insert = _first(q, "INSERT INTO DB.SCH.DRIFTGUARD_SCHEMA_REGISTRY")
        self.assertIn("TRUE, TRUE, 'DRIFTGUARD_AUTO_HEAL'", insert)      # is_nullable rendered as TRUE
        update = _first(q, "UPDATE DB.SCH.DRIFTGUARD_DRIFT_DETECT")
        self.assertIn("SET STATUS = 'AUTO_RESOLVED'", update)
        self.assertIn("WHERE COLUMN_NAME = ? AND DRIFT_TYPE = ?", update)
        self.assertIn("params: ['EMAIL', 'COLUMN_ADDED',", update)

    def test_unsafe_column_is_skipped_and_left_detected(self):
        self.assertEqual(self.heal(col("BAD NAME", "TEXT")), 0)
        self.assertEqual(self.session.queries, [])

    def test_only_safe_columns_are_healed(self):
        self.assertEqual(self.heal(col("EMAIL", "TEXT"), col("X;DROP", "TEXT")), 1)
        self.assertFalse(any("X;DROP" in q for q in self.session.queries))
        self.assertEqual(sum("AUTO_RESOLVED" in q for q in self.session.queries), 1)


class HalfFinishedHealTests(unittest.TestCase):
    """A13: a run that stopped part-way through auto-heal can be re-run to finish."""

    def setUp(self):
        NB["REGISTRY_TABLE"] = "DB.SCH.DRIFTGUARD_SCHEMA_REGISTRY"
        NB["DRIFT_EVENT_TABLE"] = "DB.SCH.DRIFTGUARD_DRIFT_DETECT"

    def heal(self, session, *cols):
        events = detect_drift(REGISTERED + list(cols), REGISTERED, CLIENT, TABLE)
        return NB["auto_heal_registry"](session, events, CLIENT, TABLE, "DB.SCH.ACCOUNTS")

    def started(self, q, prefix):
        return any(x.startswith(prefix) for x in q)

    def test_registry_and_event_commit_together(self):
        s = _FakeSession(_scripted({"ACCOUNT_ID": "NUMBER(38,0)"}))
        self.assertEqual(self.heal(s, col("EMAIL", "TEXT")), 1)
        order = [x.split()[0] for x in s.queries]
        self.assertEqual(order, ["DESC", "ALTER", "BEGIN", "INSERT", "UPDATE", "COMMIT"])

    def test_registry_insert_is_skipped_when_already_registered(self):
        s = _FakeSession()
        self.heal(s, col("EMAIL", "TEXT"))
        insert = _first(s.queries, "INSERT INTO DB.SCH.DRIFTGUARD_SCHEMA_REGISTRY")
        self.assertIn("WHERE NOT EXISTS ( SELECT 1 FROM DB.SCH.DRIFTGUARD_SCHEMA_REGISTRY", insert)
        self.assertIn("UPPER(COLUMN_NAME) = 'EMAIL' AND IS_ACTIVE = TRUE", insert)    # A7: either case matches

    def test_rerun_after_alter_succeeded_does_not_alter_again(self):
        # earlier run: ALTER worked, registry insert failed. The table already has EMAIL.
        s = _FakeSession(_scripted({"ACCOUNT_ID": "NUMBER(38,0)", "EMAIL": "VARCHAR(16777216)"}))
        self.assertEqual(self.heal(s, col("EMAIL", "TEXT")), 1)
        self.assertFalse(self.started(s.queries, "ALTER TABLE"))
        self.assertTrue(self.started(s.queries, "INSERT INTO DB.SCH.DRIFTGUARD_SCHEMA_REGISTRY"))
        self.assertTrue(self.started(s.queries, "UPDATE DB.SCH.DRIFTGUARD_DRIFT_DETECT"))
        self.assertTrue(self.started(s.queries, "COMMIT"))

    def test_existing_column_with_other_type_is_left_for_review(self):
        s = _FakeSession(_scripted({"EMAIL": "NUMBER(38,0)"}))
        self.assertEqual(self.heal(s, col("EMAIL", "TEXT")), 0)
        for prefix in ["ALTER TABLE", "BEGIN", "INSERT", "UPDATE"]:
            self.assertFalse(self.started(s.queries, prefix), prefix)

    def test_registry_failure_rolls_back_and_leaves_event_detected(self):
        s = _FakeSession(_scripted({}, fail_on=["INSERT INTO DB.SCH.DRIFTGUARD_SCHEMA_REGISTRY"]))
        self.assertEqual(self.heal(s, col("EMAIL", "TEXT")), 0)
        self.assertTrue(self.started(s.queries, "ROLLBACK"))
        self.assertFalse(self.started(s.queries, "COMMIT"))
        self.assertFalse(self.started(s.queries, "UPDATE"))

    def test_event_update_failure_rolls_back_registry_insert(self):
        s = _FakeSession(_scripted({}, fail_on=["UPDATE DB.SCH.DRIFTGUARD_DRIFT_DETECT"]))
        self.assertEqual(self.heal(s, col("EMAIL", "TEXT")), 0)
        order = [x.split()[0] for x in s.queries]
        self.assertEqual(order[-4:], ["BEGIN", "INSERT", "UPDATE", "ROLLBACK"])

    def test_one_failing_column_does_not_stop_the_others(self):
        s = _FakeSession(_scripted({}, fail_on=['ALTER TABLE DB.SCH.ACCOUNTS ADD COLUMN "EMAIL"']))
        healed = self.heal(s, col("EMAIL", "TEXT"), col("PHONE", "TEXT"))
        self.assertEqual(healed, 1)
        self.assertTrue(any('ADD COLUMN "PHONE"' in x for x in s.queries))
        self.assertEqual(sum(x.startswith("COMMIT") for x in s.queries), 1)

    def test_table_columns_read_once_per_heal(self):
        s = _FakeSession(_scripted({}))
        self.heal(s, col("EMAIL", "TEXT"), col("PHONE", "TEXT"))
        self.assertEqual(sum(x.startswith("DESC TABLE") for x in s.queries), 1)

    def test_unreadable_table_columns_fall_back_to_alter(self):
        s = _FakeSession(_scripted(fail_on=["DESC TABLE"]))
        self.assertEqual(self.heal(s, col("EMAIL", "TEXT")), 1)
        self.assertTrue(self.started(s.queries, "ALTER TABLE"))

    def test_get_table_columns(self):
        s = _FakeSession(_scripted({"email": "varchar(10)"}))
        self.assertEqual(NB["get_table_columns"](s, "DB.SCH.ACCOUNTS"), {"EMAIL": "VARCHAR(10)"})
        self.assertIsNone(NB["get_table_columns"](_FakeSession(_scripted(fail_on=["DESC"])), "T"))


class PrecisionHealTests(unittest.TestCase):
    """Auto-heal of PRECISION_WIDENED: widen the NUMBER column only if needed, never across a
    scale change, and replace the registered type."""

    def setUp(self):
        NB["REGISTRY_TABLE"] = "DB.SCH.DRIFTGUARD_SCHEMA_REGISTRY"
        NB["DRIFT_EVENT_TABLE"] = "DB.SCH.DRIFTGUARD_DRIFT_DETECT"
        self.events = detect_drift(REGISTERED[:3] + [col("BALANCE", "NUMBER(22, 2)")], REGISTERED,
                                   CLIENT, TABLE, positions_reliable=True)
        self.assertEqual(types(self.events), ["PRECISION_WIDENED"])

    def heal(self, table_type):
        cols = None if table_type is None else {"BALANCE": table_type} if table_type else {}
        s = _FakeSession(_scripted(cols))
        healed = NB["auto_heal_registry"](s, self.events, CLIENT, TABLE, "DB.SCH.ACCOUNTS",
                                          table_columns=cols)
        return healed, s.queries

    def test_narrow_column_is_widened_and_registry_replaced(self):
        healed, q = self.heal("NUMBER(18,2)")
        self.assertEqual(healed, 1)
        self.assertIn('ALTER TABLE DB.SCH.ACCOUNTS ALTER COLUMN "BALANCE" SET DATA TYPE NUMBER(22,2)',
                      _first(q, "ALTER TABLE"))
        self.assertEqual([x.split()[0] for x in q], ["ALTER", "BEGIN", "UPDATE", "INSERT", "UPDATE", "COMMIT"])
        retire = q[2]
        self.assertIn("SET IS_ACTIVE = FALSE", retire)
        self.assertIn("DATA_TYPE <> 'NUMBER(22,2)'", retire)
        insert = _first(q, "INSERT INTO")
        self.assertIn("'BALANCE', 'NUMBER(22,2)', 'NUMERIC'", insert)
        self.assertEqual(s_params(q[4])[:2], ["BALANCE", "PRECISION_WIDENED"])

    def test_table_already_wide_enough_updates_registry_only(self):
        healed, q = self.heal("NUMBER(38,2)")
        self.assertEqual(healed, 1)
        self.assertFalse(any(x.startswith("ALTER") for x in q))
        self.assertTrue(any("SET IS_ACTIVE = FALSE" in x for x in q))

    def test_different_scale_in_table_is_left_for_review(self):
        healed, q = self.heal("NUMBER(30,4)")
        self.assertEqual((healed, q), (0, []))

    def test_column_missing_from_table_is_left_for_review(self):
        healed, q = self.heal("")              # table readable, no BALANCE column
        self.assertEqual((healed, q), (0, []))

    def test_unreadable_table_is_left_for_review(self):
        s = _FakeSession(_scripted(fail_on=["DESC"]))
        healed = NB["auto_heal_registry"](s, self.events, CLIENT, TABLE, "DB.SCH.ACCOUNTS")
        self.assertEqual(healed, 0)
        self.assertFalse(any(x.startswith(("ALTER", "BEGIN")) for x in s.queries))

    def test_precision_loss_is_never_healed(self):
        events = detect_drift(REGISTERED[:3] + [col("BALANCE", "NUMBER(18,4)")], REGISTERED, CLIENT, TABLE)
        s = _FakeSession(_scripted({"BALANCE": "NUMBER(18,2)"}))
        self.assertEqual(NB["auto_heal_registry"](s, events, CLIENT, TABLE, "DB.SCH.ACCOUNTS"), 0)
        self.assertEqual(s.queries, [])


class LoadTests(unittest.TestCase):
    """Loading a cleared file with COPY INTO, columns matched by name."""
    META = {"MD_FILENAME": "METADATA$FILENAME", "MD_FILE_TIMESTAMP": "METADATA$FILE_LAST_MODIFIED",
            "MD_INSERT_TIMESTAMP": "METADATA$START_SCAN_TIME"}

    def sql(self, table_columns, meta=None, file_name="f.csv"):
        return NB["build_copy_sql"]("DB.SCH.ACCOUNTS", "@STAGE/acct/", file_name, "DB.U.CSV_FMT",
                                    self.META if meta is None else meta, table_columns)

    def test_copy_matches_by_name_and_aborts_on_error(self):
        q = self.sql({"ACCOUNT_ID": "NUMBER(38,0)"})
        for part in ["COPY INTO DB.SCH.ACCOUNTS", "FROM @STAGE/acct/", "FILES = ('f.csv')",
                     "FILE_FORMAT = (FORMAT_NAME = 'DB.U.CSV_FMT')", "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE",
                     "ON_ERROR = ABORT_STATEMENT"]:
            self.assertIn(part, q)

    def test_metadata_only_for_columns_the_table_has(self):
        q = self.sql({"ACCOUNT_ID": "NUMBER(38,0)", "MD_FILENAME": "VARCHAR(100)"})
        self.assertIn("INCLUDE_METADATA = (MD_FILENAME = METADATA$FILENAME)", q)
        self.assertNotIn("MD_FILE_TIMESTAMP", q)
        self.assertNotIn("INCLUDE_METADATA", self.sql({"ACCOUNT_ID": "NUMBER(38,0)"}))
        self.assertNotIn("INCLUDE_METADATA", self.sql(None))      # table unreadable: no metadata

    def test_unknown_metadata_expression_refused(self):
        with self.assertRaises(ValueError):
            self.sql({"MD_X": "TEXT"}, meta={"MD_X": "CURRENT_USER(); DROP TABLE T"})

    def test_file_name_quotes_escaped(self):
        self.assertIn("FILES = ('o''brien.csv')", self.sql({}, file_name="o'brien.csv"))

    def test_summarize_loaded(self):
        r = NB["summarize_copy_result"]([{"file": "s3://b/f.csv", "status": "LOADED", "rows_loaded": 12,
                                          "first_error": None}])
        self.assertEqual((r["status"], r["rows_loaded"]), ("LOADED", 12))

    def test_summarize_upper_case_keys(self):
        r = NB["summarize_copy_result"]([{"FILE": "f", "STATUS": "LOADED", "ROWS_LOADED": 3}])
        self.assertEqual((r["status"], r["rows_loaded"]), ("LOADED", 3))

    def test_summarize_failed(self):
        r = NB["summarize_copy_result"]([{"file": "f", "status": "LOAD_FAILED", "rows_loaded": 0,
                                          "first_error": "Numeric value 'abc' is not recognized"}])
        self.assertEqual(r["status"], "LOAD_FAILED")
        self.assertIn("Numeric value", r["message"])

    def test_summarize_already_loaded(self):
        # Snowflake's load history skips a file it has loaded before
        r = NB["summarize_copy_result"]([{"status": "Copy executed with 0 files processed."}])
        self.assertEqual(r["status"], "ALREADY_LOADED")

    def test_summarize_nothing_is_failure(self):
        self.assertEqual(NB["summarize_copy_result"]([])["status"], "LOAD_FAILED")

    def test_load_file_dry_run_and_errors(self):
        NB.update(LOAD_FILE_FORMAT="DB.U.CSV_FMT", LOAD_METADATA_COLUMNS=self.META)
        NB["LOAD_FILES"] = False
        s = _FakeSession()
        self.assertEqual(NB["load_file"](s, "T", "@S/", "f.csv", {})["status"], "SKIPPED")
        self.assertEqual(s.queries, [])
        NB["LOAD_FILES"] = True
        def boom(q):
            raise RuntimeError("Insufficient privileges to operate on table")
        r = NB["load_file"](_FakeSession(boom), "T", "@S/", "f.csv", {})
        self.assertEqual(r["status"], "LOAD_FAILED")
        self.assertIn("Insufficient privileges", r["message"])


class FileQueueTests(unittest.TestCase):
    """Event-driven runs: files reported by the stage stream are matched to TABLES_TO_CHECK."""
    CONFIGS = [{"client_name": "C", "table_name": "ACCOUNTS", "fq_name": "DB.SCH.ACCOUNTS",
                "stage_path": "@DB.U.STAGE/dw/clients/a/accounts/", "file_name": "old.csv",
                "target_table": "DB.SCH.ACCOUNTS"}]

    def setUp(self):
        NB.update(FILE_QUEUE_TABLE="DB.SCH.DRIFTGUARD_FILE_QUEUE", FILE_QUEUE_STAGE="@DB.U.STAGE")

    def test_split_stage_path(self):
        self.assertEqual(NB["split_stage_path"]("@DB.U.STAGE/dw/x/"), ("@DB.U.STAGE", "dw/x/"))
        self.assertEqual(NB["split_stage_path"]("@DB.U.STAGE/dw/x"), ("@DB.U.STAGE", "dw/x/"))
        self.assertEqual(NB["split_stage_path"]("@DB.U.STAGE"), ("@DB.U.STAGE", ""))

    def test_match(self):
        m = NB["match_queued_file"]("dw/clients/a/accounts/a_20260315.csv", self.CONFIGS, "@db.u.stage")
        self.assertEqual((m["file_name"], m["table_name"]), ("a_20260315.csv", "ACCOUNTS"))
        self.assertEqual(self.CONFIGS[0]["file_name"], "old.csv")          # config not modified

    def test_no_match(self):
        for path in ["dw/clients/b/accounts/x.csv",           # other client
                     "dw/clients/a/accounts/archive/x.csv",   # sub-folder
                     "dw/clients/a/ACCOUNTS/x.csv",           # S3 keys are case-sensitive
                     "dw/clients/a/accounts/"]:               # folder, not a file
            with self.subTest(path=path):
                self.assertIsNone(NB["match_queued_file"](path, self.CONFIGS, "@DB.U.STAGE"))
        self.assertIsNone(NB["match_queued_file"]("dw/clients/a/accounts/x.csv", self.CONFIGS, "@DB.U.OTHER"))

    def test_files_from_queue_marks_unmatched_ignored(self):
        rows = [{"QUEUE_ID": 7, "RELATIVE_PATH": "dw/clients/a/accounts/a1.csv"},
                {"QUEUE_ID": 8, "RELATIVE_PATH": "dw/clients/zzz/y.csv"},
                {"QUEUE_ID": 9, "RELATIVE_PATH": "dw/clients/a/accounts/a2.csv"}]
        s = _FakeSession(lambda q: rows if q.startswith("SELECT QUEUE_ID") else [])
        work = NB["files_from_queue"](s, self.CONFIGS)
        self.assertEqual([(w["queue_id"], w["file_name"]) for w in work], [(7, "a1.csv"), (9, "a2.csv")])
        self.assertIn("WHERE STATUS = 'PENDING'", s.queries[0])
        self.assertIn("SET STATUS = 'IGNORED'", s.queries[1])
        self.assertIn("QUEUE_ID IN (8)", s.queries[1])

    def test_mark_queued_file(self):
        # params: STATUS, OUTCOME, LOAD_STATUS, MESSAGE, QUEUE_ID (all bound)
        cases = [({"outcome": "NO_DRIFT", "load": {"status": "LOADED", "message": "12 row(s) loaded"}},
                  ["DONE", "NO_DRIFT", "LOADED", "12 row(s) loaded", 5]),
                 ({"outcome": "AUTO_HEAL", "load": {"status": "LOAD_FAILED", "message": "it's \\ broken"}},
                  ["ERROR", "AUTO_HEAL", "LOAD_FAILED", "it's \\ broken", 5]),       # quote and backslash kept as-is
                 ({"outcome": "BLOCKED", "load": None}, ["DONE", "BLOCKED", None, "", 5]),
                 ({"outcome": "ERROR"}, ["ERROR", "ERROR", None, "", 5])]
        for result, want in cases:
            with self.subTest(outcome=result["outcome"]):
                s = _FakeSession()
                NB["mark_queued_file"](s, 5, result)
                self.assertEqual(s.params[0], want)
                self.assertIn("SET STATUS = ?, OUTCOME = ?, LOAD_STATUS = ?, MESSAGE = ?", s.queries[0])
                self.assertIn("WHERE QUEUE_ID = ?", s.queries[0])


class BoundValuesTests(unittest.TestCase):
    """A15: values from files and events are bound, never spliced into SQL text."""

    def setUp(self):
        NB.update(DRIFT_EVENT_TABLE="DB.SCH.DRIFTGUARD_DRIFT_DETECT",
                  FILE_QUEUE_TABLE="DB.SCH.DRIFTGUARD_FILE_QUEUE", FILE_QUEUE_STAGE="@DB.U.STAGE")

    def test_event_insert_binds_awkward_values(self):
        nasty = "O'BRIEN\\\\X\"$$"                     # quote, backslash, double quote, $$
        events = NB["attach_source_file"](
            detect_drift(REGISTERED + [col(nasty, "TEXT")], REGISTERED, CLIENT, TABLE), "@S/", "f.csv")
        s = _FakeSession()
        NB["persist_drift_events"](s, events)
        sql_text = s.queries[0].split(" -- params: ")[0]
        self.assertNotIn("O'BRIEN", sql_text)
        self.assertIn("SELECT ?, ?, ?, ?, ?, ?, ?, PARSE_JSON(?), ?, ?, ?", sql_text)
        p = s.params[0]
        self.assertEqual(p[3:5], ["COLUMN_ADDED", nasty])
        self.assertEqual(json.loads(p[7])["column_name"], nasty)        # details survive intact
        self.assertEqual((p[5], p[6], p[8]), ("TEXT", None, "DETECTED"))  # NULL registered value

    def test_target_table_recorded(self):
        e = NB["attach_source_file"](detect_drift(REGISTERED + [col("EMAIL", "TEXT")], REGISTERED,
                                                  CLIENT, TABLE), "@S/", "f.csv", "DB.SCH.ACCOUNTS")[0]
        self.assertEqual(json.loads(e["drift_details"])["target_table"], "DB.SCH.ACCOUNTS")
        e2 = NB["attach_source_file"](detect_drift(REGISTERED + [col("EMAIL", "TEXT")], REGISTERED,
                                                   CLIENT, TABLE), "@S/", "f.csv")[0]
        self.assertNotIn("target_table", json.loads(e2["drift_details"]))

    def test_queued_file_with_unusual_name_is_ignored(self):
        rows = [{"QUEUE_ID": 1, "RELATIVE_PATH": "dw/clients/a/accounts/ok_2026-03-15.csv"},
                {"QUEUE_ID": 2, "RELATIVE_PATH": "dw/clients/a/accounts/x'); DROP TABLE T; --.csv"},
                {"QUEUE_ID": 3, "RELATIVE_PATH": "dw/clients/a/accounts/with space.csv"},
                {"QUEUE_ID": 4, "RELATIVE_PATH": "dw/clients/a/accounts/.hidden.csv"}]
        s = _FakeSession(lambda q: rows if q.startswith("SELECT QUEUE_ID") else [])
        work = NB["files_from_queue"](s, FileQueueTests.CONFIGS)
        self.assertEqual([w["queue_id"] for w in work], [1])
        unusual = [q for q in s.queries if "QUEUE_ID IN (2,3,4)" in q]
        self.assertEqual(len(unusual), 1)
        self.assertIn("MESSAGE = ?", unusual[0])
        self.assertIn("does not accept", unusual[0])


class RegistryCaseTests(unittest.TestCase):
    """A7: registry names are compared in one case."""

    class _TableSession:
        def __init__(self, rows): self.rows = rows
        def table(self, name): return self
        def filter(self, cond): return self
        def collect(self): return self.rows

    def test_registry_names_upper_cased(self):
        class _Col:
            def __eq__(self, other): return self
            def __and__(self, other): return self
        NB["F"] = type("F", (), {"col": staticmethod(lambda name: _Col())})
        NB["REGISTRY_TABLE"] = "DB.SCH.DRIFTGUARD_SCHEMA_REGISTRY"
        rows = [{"COLUMN_NAME": "accountname", "DATA_TYPE": "text", "COLUMN_TYPE_FAMILY": "TEXT", "IS_NULLABLE": True}]
        reg = NB["get_registered_schema"](self._TableSession(rows), CLIENT, TABLE)
        self.assertEqual((reg[0]["column_name"], reg[0]["data_type"]), ("ACCOUNTNAME", "TEXT"))
        # and so the file's (upper-cased) ACCOUNTNAME is not reported as removed + added
        self.assertEqual(run([col("ACCOUNTNAME", "TEXT")], reg)[0], [])


class FileStateTests(unittest.TestCase):
    """First load (no registered schema) and empty / header-only / missing files."""
    check = staticmethod(NB["check_file_state"])

    def test_normal_file(self):
        self.assertIsNone(self.check(REGISTERED, REGISTERED, True))

    def test_row_check_unavailable_falls_back_to_normal(self):
        self.assertIsNone(self.check(REGISTERED, REGISTERED, None))

    def test_no_columns_is_empty_file(self):
        # used to report every registered column as COLUMN_REMOVED (outcome NOTIFY)
        self.assertEqual(self.check([], REGISTERED, None), "EMPTY_FILE")

    def test_header_only_is_empty_file(self):
        # header-only files infer every column as TEXT, which used to look like type drift
        self.assertEqual(self.check(REGISTERED, REGISTERED, False), "EMPTY_FILE")

    def test_first_load_is_no_baseline(self):
        # used to report every column as COLUMN_ADDED and ALTER TABLE for each
        self.assertEqual(self.check(REGISTERED, [], True), "NO_BASELINE")
        self.assertEqual(self.check(REGISTERED, [], None), "NO_BASELINE")

    def test_empty_first_file_is_empty_not_baseline(self):
        self.assertEqual(self.check([], [], None), "EMPTY_FILE")
        self.assertEqual(self.check(REGISTERED, [], False), "EMPTY_FILE")

    def test_file_level_event(self):
        e = NB["file_level_event"]("EMPTY_FILE", CLIENT, TABLE, "@STAGE/path/", "f.csv", [], REGISTERED)
        self.assertEqual((e["drift_type"], e["column_name"], e["incoming_value"], e["severity"]),
                         ("EMPTY_FILE", "(file)", "f.csv", "MEDIUM"))
        details = json.loads(e["drift_details"])
        self.assertEqual((details["file_name"], details["incoming_column_count"],
                          details["registered_column_count"]), ("f.csv", 0, 4))
        self.assertIn("Nothing was loaded", details["reason"])
        self.assertTrue(e["load_id"].startswith(f"DRIFT_{CLIENT}_{TABLE}_"))


class FileProbeAndPersistTests(unittest.TestCase):
    def setUp(self):
        NB.update(DATABASE="DB", SCHEMA="SCH", REGISTRY_TABLE="DB.SCH.DRIFTGUARD_SCHEMA_REGISTRY",
                  DRIFT_EVENT_TABLE="DB.SCH.DRIFTGUARD_DRIFT_DETECT")

    def probe(self, respond):
        s = _FakeSession(respond)
        return NB["file_has_data_rows"](s, "@STAGE/path/", "f.csv"), s

    def test_probe_counts_rows(self):
        has, s = self.probe(lambda q: [{"N": 1}] if q.startswith("SELECT") else [])
        self.assertTrue(has)
        self.assertIn("SKIP_HEADER = 1", s.queries[0])
        self.assertIn("FROM @STAGE/path/f.csv (FILE_FORMAT => 'DB.SCH.DRIFTGUARD_ROWPROBE_CSV') LIMIT 1", s.queries[1])

    def test_probe_header_only(self):
        has, _ = self.probe(lambda q: [{"N": 0}] if q.startswith("SELECT") else [])
        self.assertFalse(has)

    def test_probe_failure_returns_none(self):
        def boom(q):
            raise RuntimeError("no privilege to create file format")
        has, _ = self.probe(boom)
        self.assertIsNone(has)

    def test_file_level_event_bypasses_agent(self):
        s = _FakeSession()
        e = NB["file_level_event"]("NO_BASELINE", CLIENT, TABLE, "@S/", "f.csv", REGISTERED, [])
        self.assertEqual(NB["persist_drift_events"](s, [e], status="NEEDS_HUMAN_REVIEW"), 1)
        self.assertIn("'NEEDS_HUMAN_REVIEW'", s.queries[0])
        self.assertNotIn("'DETECTED'", s.queries[0])
        self.assertIn("'NO_BASELINE'", s.queries[0])

    def test_column_events_still_detected_by_default(self):
        s = _FakeSession()
        events = detect_drift(REGISTERED + [col("EMAIL", "TEXT")], REGISTERED, CLIENT, TABLE)
        NB["persist_drift_events"](s, events)
        self.assertIn("'DETECTED'", s.queries[0])

    def test_unknown_status_rejected(self):
        with self.assertRaises(ValueError):
            NB["persist_drift_events"](_FakeSession(), [], status="RESOLVED'; DROP TABLE X; --")


class RerunDedupeTests(unittest.TestCase):
    """A re-run on the same file must not log the same events again (A12)."""

    def setUp(self):
        NB["DRIFT_EVENT_TABLE"] = "DB.SCH.DRIFTGUARD_DRIFT_DETECT"
        incoming = [col("ACCOUNT_ID", "NUMBER(38,0)", False), col("ACCT_NAME", "TEXT"),
                    col("OPENDATE", "DATE"), col("BALANCE", "NUMBER(18,2)"), col("EMAIL", "TEXT")]
        self.events = detect_drift(incoming, REGISTERED, CLIENT, TABLE)   # 1 rename + 1 added

    def logged_rows(self, events):
        return [{"DRIFT_TYPE": e["drift_type"], "COLUMN_NAME": e["column_name"],
                 "INCOMING_VALUE": e["incoming_value"], "REGISTERED_VALUE": e["registered_value"]}
                for e in events]

    def keys(self, rows):
        s = _FakeSession(lambda q: rows)
        return NB["get_logged_event_keys"](s, CLIENT, TABLE, "@STAGE/acct/", "a.csv"), s

    def test_event_key_treats_null_and_blank_alike(self):
        k = NB["event_key"]
        self.assertEqual(k("COLUMN_REMOVED", "X", None, "TEXT"), k("COLUMN_REMOVED", "X", "", "TEXT"))
        self.assertNotEqual(k("COLUMN_ADDED", "X", "TEXT", None), k("COLUMN_ADDED", "X", "DATE", None))

    def test_first_run_logs_everything(self):
        new, already = NB["drop_already_logged"](self.events, set())
        self.assertEqual((len(new), len(already)), (2, 0))

    def test_rerun_logs_nothing(self):
        logged, _ = self.keys(self.logged_rows(self.events))
        new, already = NB["drop_already_logged"](self.events, logged)
        self.assertEqual((len(new), len(already)), (0, 2))

    def test_only_new_drift_is_logged(self):
        # an earlier run logged the rename only; this run also sees the added column
        rename_only = [e for e in self.events if e["drift_type"] == "COLUMN_RENAMED"]
        logged, _ = self.keys(self.logged_rows(rename_only))
        new, already = NB["drop_already_logged"](self.events, logged)
        self.assertEqual([e["drift_type"] for e in new], ["COLUMN_ADDED"])
        self.assertEqual([e["drift_type"] for e in already], ["COLUMN_RENAMED"])

    def test_same_column_different_drift_is_new(self):
        logged = {NB["event_key"]("COLUMN_ADDED", "EMAIL", "DATE", None)}   # earlier: EMAIL was a DATE
        new, _ = NB["drop_already_logged"](self.events, logged)
        self.assertIn("EMAIL", [e["column_name"] for e in new])

    def test_lookup_is_scoped_to_this_file(self):
        _, s = self.keys([])
        q = s.queries[0]
        for part in ["CLIENT_NAME = ?", "TABLE_NAME = ?",
                     "DRIFT_DETAILS:stage_path::STRING = ?", "DRIFT_DETAILS:file_name::STRING = ?"]:
            self.assertIn(part, q)
        self.assertEqual(s.params[0], ["CLIENT_A", "ACCOUNTS", "@STAGE/acct/", "a.csv"])
        self.assertNotIn("STATUS", q)     # any status counts, resolved or not

    def test_lookup_binds_values(self):
        # A15: values are bound, so a quote or backslash in a file name cannot break the SQL
        s = _FakeSession()
        NB["get_logged_event_keys"](s, CLIENT, TABLE, "@S/", "o'brien\\x.csv")
        self.assertNotIn("o'brien", s.queries[0].split(" -- params: ")[0])
        self.assertEqual(s.params[0], [CLIENT, TABLE, "@S/", "o'brien\\x.csv"])

    def test_lookup_failure_logs_rather_than_loses_events(self):
        def boom(q):
            raise RuntimeError("warehouse suspended")
        s = _FakeSession(boom)
        self.assertEqual(NB["get_logged_event_keys"](s, CLIENT, TABLE, "@S/", "a.csv"), set())

    def test_reheal_closes_earlier_runs_event_by_file(self):
        NB["REGISTRY_TABLE"] = "DB.SCH.DRIFTGUARD_SCHEMA_REGISTRY"
        events = NB["attach_source_file"](
            detect_drift(REGISTERED + [col("EMAIL", "TEXT")], REGISTERED, CLIENT, TABLE), "@STAGE/acct/", "a.csv")
        s = _FakeSession()
        NB["auto_heal_registry"](s, events, CLIENT, TABLE, "DB.SCH.ACCOUNTS")
        update = _first(s.queries, "UPDATE DB.SCH.DRIFTGUARD_DRIFT_DETECT")
        self.assertIn("SET STATUS = 'AUTO_RESOLVED'", update)
        self.assertIn("LOAD_ID = ?", update)
        self.assertIn("DRIFT_DETAILS:file_name::STRING = ?", update)
        self.assertEqual(s_params(update),
                         ["EMAIL", "COLUMN_ADDED", events[0]["load_id"], CLIENT, TABLE, "@STAGE/acct/", "a.csv"])


class BaselineTests(unittest.TestCase):
    def setUp(self):
        NB["REGISTRY_TABLE"] = "DB.SCH.DRIFTGUARD_SCHEMA_REGISTRY"

    def test_registers_every_column_without_altering_table(self):
        s = _FakeSession()
        self.assertEqual(NB["register_baseline"](s, REGISTERED, CLIENT, TABLE), 4)
        self.assertEqual(len(s.queries), 4)
        self.assertTrue(all("INSERT INTO DB.SCH.DRIFTGUARD_SCHEMA_REGISTRY" in q for q in s.queries))
        self.assertTrue(all("'DRIFTGUARD_BASELINE'" in q for q in s.queries))
        self.assertFalse(any("ALTER TABLE" in q for q in s.queries))
        self.assertIn("'ACCOUNT_ID', 'NUMBER(38,0)', 'NUMERIC', FALSE", s.queries[0])

    def test_refuses_whole_baseline_if_any_column_unsafe(self):
        s = _FakeSession()
        self.assertEqual(NB["register_baseline"](s, REGISTERED + [col("BAD NAME", "TEXT")], CLIENT, TABLE), 0)
        self.assertEqual(s.queries, [])

    def test_baseline_is_off_by_default(self):
        nb = json.loads(NOTEBOOK.read_text(encoding="utf-8"))
        config = next("".join(c["source"]) for c in nb["cells"]
                      if c["cell_type"] == "code" and "REGISTRY_TABLE = " in "".join(c["source"]))
        self.assertRegex(config, r"(?m)^AUTO_REGISTER_BASELINE = False\b")
        self.assertRegex(config, r"(?m)^BASELINE_FROM_TARGET_TABLE = True\b")

    def test_baseline_insert_is_safe_to_repeat(self):
        s = _FakeSession()
        NB["register_baseline"](s, REGISTERED[:1], CLIENT, TABLE, registered_by="DRIFTGUARD_TABLE_BASELINE")
        self.assertIn("'DRIFTGUARD_TABLE_BASELINE'", s.queries[0])
        self.assertIn("WHERE NOT EXISTS", s.queries[0])
        self.assertIn("UPPER(COLUMN_NAME) = 'ACCOUNT_ID' AND IS_ACTIVE = TRUE", s.queries[0])

    def test_unexpected_registered_by_is_refused(self):
        with self.assertRaises(ValueError):
            NB["register_baseline"](_FakeSession(), REGISTERED, CLIENT, TABLE, registered_by="x'); DROP")


class TableBaselineTests(unittest.TestCase):
    """table_baseline_columns: the target table's DESC TABLE output in registry form."""

    def desc(self, rows=None, fail=False):
        def respond(q):
            if fail:
                raise RuntimeError("Table does not exist")
            return rows
        return NB["table_baseline_columns"](_FakeSession(respond), "DB.SCH.ACCOUNTS", ["MD_FILENAME"])

    def test_columns_in_table_order_without_md_columns(self):
        rows = [{"name": "ACCOUNT_ID", "type": "NUMBER(38,0)", "kind": "COLUMN", "null?": "N"},
                {"name": "accountname", "type": "VARCHAR(16777216)", "kind": "COLUMN", "null?": "Y"},
                {"name": "MD_FILENAME", "type": "VARCHAR(16777216)", "kind": "COLUMN", "null?": "Y"},
                {"name": "OPENED", "type": "TIMESTAMP_NTZ(9)", "kind": "COLUMN", "null?": "Y"}]
        self.assertEqual(self.desc(rows), [
            {"column_name": "ACCOUNT_ID", "data_type": "NUMBER(38,0)", "column_type_family": "NUMERIC", "is_nullable": False},
            {"column_name": "ACCOUNTNAME", "data_type": "VARCHAR(16777216)", "column_type_family": "TEXT", "is_nullable": True},
            {"column_name": "OPENED", "data_type": "TIMESTAMP_NTZ(9)", "column_type_family": "TIMESTAMP", "is_nullable": True}])

    def test_non_column_rows_are_skipped(self):
        rows = [{"name": "A", "type": "TEXT", "kind": "COLUMN"}, {"name": "B", "type": "TEXT", "kind": "OTHER"}]
        self.assertEqual([c["column_name"] for c in self.desc(rows)], ["A"])

    def test_unreadable_table_is_none(self):
        self.assertIsNone(self.desc(fail=True))

    def test_table_baseline_checks_a_file_like_any_other(self):
        rows = [{"name": "ACCOUNT_ID", "type": "NUMBER(38,0)", "null?": "N"},
                {"name": "ACCOUNTNAME", "type": "VARCHAR(16777216)"}]
        baseline = self.desc(rows)
        events, outcome = run([col("ACCOUNT_ID", "NUMBER(5, 0)", nullable=False), col("ACCOUNTNAME", "TEXT")],
                              registered=baseline)
        self.assertEqual((events, outcome), ([], "NO_DRIFT"))     # smaller numbers and TEXT fit


if __name__ == "__main__":
    unittest.main()
