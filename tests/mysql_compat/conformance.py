"""Account for every upstream .test file before running the Linux gate."""

from fnmatch import fnmatchcase
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys

from harness import MYSQLTEST_BIN, MYSQL_TEST_DIR, TestOutcome


def disabled_tests(text, platform):
    disabled = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        selector, reason = line.split(":", 1)
        name, *filters = selector.split()
        if filters:
            target = filters[0].removeprefix("@")
            if (target.removeprefix("!") == platform) == target.startswith("!"):
                continue
        suite, stem = name.split(".", 1)
        key = stem if suite == "main" else f"{suite}/{stem}"
        disabled[key] = "Upstream disabled: " + reason.strip()
    return disabled


def inventory(root, cases, policy):
    files = sorted(p.relative_to(root).as_posix() for p in root.rglob("*.test"))
    digest = sha256("\n".join(files).encode()).hexdigest()
    if digest != policy["test_paths_sha256"]:
        raise ValueError(f"MySQL test inventory changed ({digest}). Audit the package.")
    paths = {Path(c.test_file).relative_to(root).as_posix() for c in cases}
    keys = {c.test_id for c in cases}
    if len(paths) != len(cases) or len(keys) != len(cases):
        raise ValueError("duplicate test path or ID")
    if paths - set(files):
        raise ValueError("discovered test outside the package inventory")
    support = {}
    for path in sorted(set(files) - paths):
        reasons = [why for pattern, why in policy["support"].items()
                   if fnmatchcase(path, pattern)]
        if len(reasons) != 1 or not reasons[0].strip():
            raise ValueError(f"unclassified or ambiguous test: {path}")
        support[path] = reasons[0]
    stale = set(policy["exclude"]) - keys
    if stale:
        raise ValueError(f"unknown exclusions: {sorted(stale)}")
    return support


def upstream_disabled():
    rules = Path(MYSQL_TEST_DIR) / "collections/disabled.def"
    return disabled_tests(rules.read_text(), sys.platform)


def select_cases(cases):
    root = Path(MYSQL_TEST_DIR)
    policy = json.loads(Path(__file__).with_suffix(".json").read_text())
    version = subprocess.check_output([MYSQLTEST_BIN, "--version"], text=True).strip()
    if sys.platform != "linux" or version.split("Ver ")[-1].split("-")[0] != policy["mysqltest"]:
        raise ValueError(f"expected Linux mysqltest {policy['mysqltest']}, got {version}")
    support = inventory(root, cases, policy)
    disabled = upstream_disabled()
    disabled.update(policy["exclude"])
    selected, excluded = [], []
    for case in cases:
        if case.test_id in disabled:
            reason = disabled[case.test_id]
            if not reason.strip():
                raise ValueError(f"missing reason for {case.test_id}")
            excluded.append(TestOutcome(case, "excluded", reason, 0))
        else:
            selected.append(case)
    if not selected:
        raise ValueError("no applicable tests")
    return selected, excluded, {"mysqltest": version, "support": support}


def qualify(cases, outcomes):
    expected = {case.test_id for case in cases}
    seen = {outcome.test.test_id for outcome in outcomes}
    return (bool(expected) and expected == seen and len(seen) == len(outcomes)
            and all(outcome.status == "pass" for outcome in outcomes))


def main():
    import argparse
    import time
    from harness import default_jobs, run_parallel_suite, PROJECT_ROOT
    from run_mtr_tests import build_official_suite_cases, write_json_report

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=default_jobs())
    parser.add_argument("--profile", choices=["fast", "release"], default="fast")
    parser.add_argument("--timeout", type=int, default=60)
    parser.add_argument("--json-report", type=Path,
                        default=Path(PROJECT_ROOT) / "target/conformance.json")
    args = parser.parse_args()
    if min(args.timeout, args.jobs) < 1:
        parser.error("jobs and timeout must be positive")
    cases, excluded, metadata = select_cases(
        build_official_suite_cases(["all"], "", args.timeout, 0)
    )
    print(f"{len(cases)} applicable, {len(excluded)} excluded, "
          f"{len(metadata['support'])} support files", flush=True)
    start = time.monotonic()
    outcomes, profile = run_parallel_suite(
        cases, jobs=args.jobs, profile=args.profile, init_mtr_db=True,
        isolated=True, reject_dir=str(args.json_report.with_suffix(".rejects")),
    )
    passed = sum(o.status == "pass" for o in outcomes)
    metadata["applicable"] = len(cases)
    metadata["conformance_pct"] = round(100 * passed / len(cases), 3)
    write_json_report(str(args.json_report), "official:all", profile, args.jobs,
                      time.monotonic() - start, outcomes + excluded, None, metadata)
    print(f"Passed {passed}/{len(cases)} applicable tests. See {args.json_report}")
    return 0 if qualify(cases, outcomes) else 1


if __name__ == "__main__":
    sys.exit(main())
