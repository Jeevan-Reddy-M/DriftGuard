"""Structure checks for both notebooks that do not depend on what the code does.

Run from the repo folder:
    python -m unittest discover -s tests -v
"""
import json
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
NOTEBOOKS = [ROOT / "drift_detection_layer.ipynb", ROOT / "AI_reasoning_agent.ipynb"]


class SqlCellTests(unittest.TestCase):

    def test_result_variable_matches_the_sql_magic(self):
        """A SQL cell's '%%sql -r NAME' and its resultVariableName metadata must agree; when the
        two cells' code was swapped once, the metadata was not, so the run cell would have read
        the claim UPDATE's result as the list of events."""
        for path in NOTEBOOKS:
            for i, c in enumerate(json.loads(path.read_text(encoding="utf-8"))["cells"]):
                src = "".join(c["source"]) if isinstance(c["source"], list) else c["source"]
                m = re.match(r"%%sql -r (\w+)", src)
                if m:
                    with self.subTest(notebook=path.name, cell=i):
                        self.assertEqual(c["metadata"].get("resultVariableName"), m.group(1))
                        self.assertEqual(c["metadata"].get("language"), "sql")


class AgentToolTests(unittest.TestCase):

    def test_every_tool_has_a_procedure(self):
        nb = json.loads(NOTEBOOKS[1].read_text(encoding="utf-8"))
        sources = ["".join(c["source"]) if isinstance(c["source"], list) else c["source"] for c in nb["cells"]]
        request = next(s for s in sources if "def build_agent_request(" in s)
        tools = re.findall(r'"name": "(\w+)",\n\s+"description"', request)
        self.assertEqual(tools, ["get_lineage", "get_registry_history", "peek_sample", "resolve_event"])
        for tool in tools:
            identifier = re.search(rf'"{tool}": \{{.*?"identifier": "([\w.]+)"', request, re.S).group(1)
            proc = identifier.rsplit(".", 1)[1]
            with self.subTest(tool=tool):
                self.assertTrue(any(f"CREATE OR REPLACE PROCEDURE {identifier}(" in s for s in sources),
                                f"no cell creates {proc}")


if __name__ == "__main__":
    unittest.main()
