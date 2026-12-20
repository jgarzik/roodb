"""Regression tests for the gate, independent of the installed MySQL package."""

from hashlib import sha256
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import conformance
import harness
import run_mtr_tests as mtr


class GateTests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.case = harness.TestCase("a", "a", str(self.root / "a.test"),
                                     str(self.root / "a.result"))

    def test_discovery(self):
        root = self.root / "suite"
        for path in ("engines/funcs/t/c.test", "flat/d.test", "x/include/e.test"):
            file = root / path
            file.parent.mkdir(parents=True)
            file.touch()
        with patch.multiple(mtr, MYSQL_TEST_T="", MYSQL_SUITES_DIR=str(root)):
            cases = mtr.build_official_suite_cases(["all"], "", 30, 0)
        self.assertEqual([c.test_id for c in cases], ["engines/funcs/c", "flat/d"])
        self.assertEqual(cases[0].result_file, str(root / "engines/funcs/r/c.result"))
        self.assertEqual(cases[1].result_file, str(root / "flat/d.result"))

    def test_inventory_drift(self):
        Path(self.case.test_file).touch()
        policy = {"support": {}, "exclude": {},
                  "test_paths_sha256": sha256(b"a.test").hexdigest()}
        self.assertEqual(conformance.inventory(self.root, [self.case], policy), {})
        for cases in ([], [self.case, self.case]):
            with self.assertRaises(ValueError):
                conformance.inventory(self.root, cases, policy)
        (self.root / "new.test").touch()
        with self.assertRaises(ValueError):
            conformance.inventory(self.root, [self.case], policy)

    def test_upstream_platform_rules(self):
        rules = "main.a : reason\nx.b @windows : win\nx.c @!windows : other"
        disabled = conformance.disabled_tests(rules, "linux")
        self.assertEqual(set(disabled), {"a", "x/c"})

    def test_missing_files(self):
        for reason in ("missing_test", "missing_result"):
            outcome = harness.run_test_on_worker(None, self.case)
            self.assertEqual(outcome.reason, reason)
            self.assertEqual(outcome.status, "error")
            Path(self.case.test_file).touch()

    def test_skip_regression(self):
        outcome = harness.TestOutcome(self.case, "skip", "unsupported", 0)
        diff = harness.evaluate_baseline([outcome], {"a": "pass"})
        self.assertEqual(diff.regressions, [outcome])

    def test_only_complete_pass_qualifies(self):
        passed = harness.TestOutcome(self.case, "pass", "", 0)
        self.assertTrue(conformance.qualify([self.case], [passed]))
        self.assertFalse(conformance.qualify([], []))
        self.assertFalse(conformance.qualify([self.case], []))
        self.assertFalse(conformance.qualify([self.case], [passed, passed]))
        for status in ("skip", "recorded", "mismatch", "error"):
            outcome = harness.TestOutcome(self.case, status, "", 0)
            self.assertFalse(conformance.qualify([self.case], [outcome]))

    def test_cleanup_after_failure(self):
        with patch.object(harness, "RooDbWorker") as worker:
            slot = worker.return_value
            slot.root_tmpdir = str(self.root)
            with patch.object(harness, "run_test_on_worker", side_effect=RuntimeError):
                with self.assertRaises(RuntimeError):
                    harness.run_isolated(slot, self.case, None)
            slot.stop.assert_called_once()
        self.assertFalse(list(self.root.iterdir()))

    def test_suite_and_transitive_include_exclusions(self):
        inc_dir = self.root / "include"
        inc_dir.mkdir()
        (inc_dir / "have_debug.inc").write_text("--skip debug\n")
        (inc_dir / "wrapper.inc").write_text("--source include/have_debug.inc\n")

        files = [
            ("t/portable.test", "SELECT 1;\n"),
            ("t/debug_only.test", "--source include/wrapper.inc\nSELECT 1;\n"),
            ("suite/ndb/t/cluster.test", "SELECT 1;\n"),
        ]
        cases = []
        for rel, body in files:
            path = self.root / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(body)
            stem = path.stem
            tid = stem if rel.startswith("t/") else f"ndb/{stem}"
            cases.append(harness.TestCase(tid, tid, str(path), str(path.with_suffix(".result"))))

        all_rel = sorted(rel for rel, _ in files)
        policy = {
            "mysqltest": "8.0.46",
            "test_paths_sha256": sha256("\n".join(all_rel).encode()).hexdigest(),
            "exclude_suites": {"ndb": "NDB Cluster storage engine"},
            "exclude_includes": {"include/have_debug.inc": "Debug build only"},
            "exclude": {},
            "support": {},
        }
        selected, excluded, _ = conformance.select_cases(
            cases, root=self.root, policy=policy, disabled={}, check_env=False
        )
        self.assertEqual([c.test_id for c in selected], ["portable"])
        excl_map = {o.test.test_id: o.detail for o in excluded}
        self.assertEqual(set(excl_map), {"debug_only", "ndb/cluster"})
        self.assertIn("include/have_debug.inc", excl_map["debug_only"])
        self.assertIn("ndb", excl_map["ndb/cluster"])

        # Suite filter still validates full inventory, then selects requested suite.
        sel_main, exc_main, _ = conformance.select_cases(
            cases, suites=["main"], root=self.root, policy=policy,
            disabled={}, check_env=False,
        )
        self.assertEqual([c.test_id for c in sel_main], ["portable"])
        self.assertEqual([o.test.test_id for o in exc_main], ["debug_only"])

        # Unknown excluded suite or missing include fails inventory validation.
        bad_suite = dict(policy, exclude_suites={"bogus": "nope"})
        with self.assertRaises(ValueError):
            conformance.inventory(self.root, cases, bad_suite)
        bad_inc = dict(policy, exclude_includes={"include/missing.inc": "nope"})
        with self.assertRaises(ValueError):
            conformance.inventory(self.root, cases, bad_inc)

    def test_suite_opt_local_infile(self):
        tdir = self.root / "suite/engines/funcs/t"
        tdir.mkdir(parents=True)
        (tdir / "suite.opt").write_text("--local-infile=true\n")
        test_file = tdir / "sample.test"
        test_file.touch()
        sql = harness._parse_master_opt_sql(str(test_file))
        self.assertIn("SET GLOBAL local_infile = ON;", sql)


if __name__ == "__main__":
    unittest.main()
