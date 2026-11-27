"""kura_cli publish reports the package's coverage, and relays kura's refusal.

The coverage mandate lives in kura: a publish of code carries the package's
coverage, a percentage, and kura refuses one that is missing or lower than the
last. The CLI sends the figure — said with --coverage (a number, or a coverage
summary file), else read from the istanbul/vitest summary
`coverage/coverage-summary.json` under the published directory — and prints
kura's refusal as kura worded it, with the figures. --force asks kura to land
it anyway. The coverage report itself is never published.
"""

import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import kura_cli
from test_tags import TagTest

MANDATE = "The user mandate improving coverage (ratchet) on kura packages; coverage must not drop."


def _summary(pct):
    return json.dumps({"total": {"lines": {"total": 200, "covered": 2 * pct, "skipped": 0, "pct": pct},
                                 "statements": {"pct": 1}, "functions": {"pct": 1}, "branches": {"pct": 1}},
                       "/abs/src/a.ts": {"lines": {"pct": 3}}}).encode()


class TestCoverage(TagTest):
    def _publish(self, *extra, files=None):
        root = self._src(files or {"src/a.ts": b"a"})
        return self._main("publish", "core", str(root), "-m", "publish the core package", "--no-source", *extra)

    def _sent(self):
        return self.store.publishes[-1]

    def test_a_figure_said_on_the_line_is_sent(self):
        code, out, _ = self._publish("--coverage", "82.5")
        self.assertEqual(code, 0)
        self.assertEqual(self._sent()["coverage"], 82.5)
        self.assertIn("coverage 82.5%", out)

    def test_the_summary_under_the_directory_is_read(self):
        code, out, _ = self._publish(files={"src/a.ts": b"a", "coverage/coverage-summary.json": _summary(71.25)})
        self.assertEqual(code, 0)
        self.assertEqual(self._sent()["coverage"], 71.25)
        self.assertIn("coverage 71.25%", out)

    def test_a_summary_file_may_be_named(self):
        root = self._src({"src/a.ts": b"a", "reports/sum.json": _summary(64)})
        self._main("publish", "core", str(root), "src", "-m", "publish the core package", "--no-source",
                   "--coverage", str(root / "reports/sum.json"))
        self.assertEqual(self._sent()["coverage"], 64)

    def test_the_line_wins_over_the_summary(self):
        self._publish("--coverage", "90", files={"src/a.ts": b"a", "coverage/coverage-summary.json": _summary(50)})
        self.assertEqual(self._sent()["coverage"], 90)

    def test_with_no_figure_none_is_sent(self):
        self._publish()
        self.assertNotIn("coverage", self._sent())

    def test_the_coverage_report_is_never_published(self):
        self._publish(files={"src/a.ts": b"a", "coverage/coverage-summary.json": _summary(70),
                             "coverage/lcov-report/index.html": b"<html>"})
        self.assertEqual(list(self._sent()["files"]), ["src/a.ts"])

    def test_a_figure_that_is_not_a_percentage_is_refused_before_anything_is_sent(self):
        for bad in ("lots", "120", "-3"):
            code, _, err = self._publish("--coverage", bad)
            self.assertEqual(code, 1, bad)
            self.assertIn("coverage", err)
        self.assertEqual(self.store.publishes, [])

    def test_a_summary_without_a_line_total_is_refused(self):
        code, _, err = self._publish(files={"src/a.ts": b"a", "coverage/coverage-summary.json": b"{}"})
        self.assertEqual(code, 1)
        self.assertIn("coverage-summary.json", err)
        self.assertEqual(self.store.publishes, [])

    def test_kuras_refusal_is_printed_in_its_words_with_the_figures(self):
        self.store.mandate = MANDATE
        self.store.coverage[(None, "core")] = 80
        code, _, err = self._publish("--coverage", "75")
        self.assertEqual(code, 1)
        self.assertIn(MANDATE, err)
        self.assertIn("75", err)
        self.assertIn("80", err)
        self.assertEqual(len(self.store.publishes), 1)  # refused, not retried

    def test_a_missing_figure_is_refused_by_kura(self):
        self.store.mandate = MANDATE
        code, _, err = self._publish()
        self.assertEqual(code, 1)
        self.assertIn(MANDATE, err)

    def test_force_asks_kura_to_land_it(self):
        self.store.mandate = MANDATE
        self.store.coverage[(None, "core")] = 80
        code, _, _ = self._publish("--coverage", "75", "--force")
        self.assertEqual(code, 0)
        self.assertIs(self._sent()["force"], True)

    def test_without_force_none_is_asked(self):
        self._publish("--coverage", "75")
        self.assertNotIn("force", self._sent())

    def test_a_dry_run_says_the_figure_it_would_send(self):
        root = self._src({"src/a.ts": b"a"})
        res = kura_cli.publish("core", root, message="publish the core package", coverage="66.6",
                               read_source=False, url=self.url, key="k", dry_run=True)
        self.assertEqual(res["coverage"], 66.6)
        self.assertEqual(self.store.publishes, [])


if __name__ == "__main__":
    unittest.main()
