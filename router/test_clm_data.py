"""Contract checks for CLM training records and endpoint scoring."""

import copy
import json
import tempfile
import unittest
from pathlib import Path

from clm_data import clm_question, convert_rows
from systemone_eval import score_row, summarize


ROW = {"state": "Latest user message: what time is it?", "questions": {"tool": {
    "type": "choice", "instructions": "Which tool?", "criteria": {
        "no_tool": "No tool: answer directly", "now": "Get the local time"},
    "label": "now"}}}


class CLMDataTest(unittest.TestCase):
    def test_converter_canonicalizes_no_call_and_embeds_tool_names(self):
        converted = clm_question(copy.deepcopy(ROW))
        q = converted["questions"]["tool"]
        self.assertEqual(q["criteria"]["now"], "now: Get the local time")
        self.assertTrue(q["criteria"]["none"].startswith("none: "))
        self.assertEqual(converted["gold"]["tool"]["label"], "now")

    def test_duplicate_decisions_are_removed(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "rows.jsonl"
            path.write_text(json.dumps(ROW) + "\n" + json.dumps(ROW) + "\n")
            rows, identities = convert_rows(path)
        self.assertEqual(len(rows), 1)
        self.assertEqual(len(identities), 1)

    def test_conflicting_duplicate_labels_are_rejected(self):
        other = copy.deepcopy(ROW)
        other["questions"]["tool"]["label"] = "no_tool"
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "rows.jsonl"
            path.write_text(json.dumps(ROW) + "\n" + json.dumps(other) + "\n")
            with self.assertRaisesRegex(ValueError, "conflicting labels"):
                convert_rows(path)

    def test_scoring_uses_the_gold_key(self):
        row = copy.deepcopy(ROW)
        from mix import canonicalize
        canonicalize(row)
        scored = score_row(row, {"answers": {"tool": {"probabilities": {
            "none": 0.1, "now": 0.9}}}})
        self.assertEqual(scored["pick"], "now")
        self.assertAlmostEqual(summarize([scored])["acc"], 1.0)


if __name__ == "__main__":
    unittest.main()
