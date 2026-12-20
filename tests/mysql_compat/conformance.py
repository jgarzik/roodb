"""Account for every upstream .test file before running the Linux gate."""

from fnmatch import fnmatchcase
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
import sys

from harness import MYSQLTEST_BIN, MYSQL_TEST_DIR, TestOutcome

_SOURCE_RE = re.compile(r"^\s*(?:--\s*)?source\s+([^\s;#]+)", re.IGNORECASE)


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


def collect_includes(root, script_path, cache):
    """Statically collect transitive relative paths sourced by `script_path`."""
    script = Path(script_path).resolve()
    root_resolved = Path(root).resolve()
    key = str(script)
    if key in cache:
        return cache[key]
    found = set()
    # Reserve entry before recursing to break cyclic includes.
    cache[key] = found
    try:
        text = script.read_text(encoding="latin-1")
    except OSError:
        return found
    for line in text.splitlines():
        match = _SOURCE_RE.match(line)
        if not match:
            continue
        raw = match.group(1).strip().rstrip(";")
        if "$" in raw or not raw:
            continue
        candidate = (root_resolved / raw).resolve()
        if not candidate.is_file():
            candidate = (script.parent / raw).resolve()
        if not candidate.is_file():
            continue
        try:
            rel = candidate.relative_to(root_resolved).as_posix()
        except ValueError:
            continue
        found.add(rel)
        found.update(collect_includes(root_resolved, candidate, cache))
    return found


def suite_of(test_id):
    return test_id.split("/", 1)[0] if "/" in test_id else "main"


def _validate_reason_map(mapping, label):
    for key, reason in mapping.items():
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError(f"missing {label} reason for {key}")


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
    suites = {suite_of(c.test_id) for c in cases}
    exclude_suites = policy.get("exclude_suites", {})
    _validate_reason_map(exclude_suites, "exclude_suites")
    stale_suites = set(exclude_suites) - suites
    if stale_suites:
        raise ValueError(f"unknown excluded suites: {sorted(stale_suites)}")
    exclude_includes = policy.get("exclude_includes", {})
    _validate_reason_map(exclude_includes, "exclude_includes")
    stale_includes = [inc for inc in sorted(exclude_includes)
                      if not (Path(root) / inc).is_file()]
    if stale_includes:
        raise ValueError(f"unknown excluded includes: {stale_includes}")
    _validate_reason_map(policy["exclude"], "exclude")
    return support


def upstream_disabled():
    rules = Path(MYSQL_TEST_DIR) / "collections/disabled.def"
    return disabled_tests(rules.read_text(), sys.platform)


def _matches_suite_filter(test_id, suite_filters):
    if not suite_filters or "all" in suite_filters:
        return True
    for name in suite_filters:
        if name == "main":
            if "/" not in test_id:
                return True
        elif test_id.startswith(f"{name}/"):
            return True
    return False


def select_cases(cases, *, suites=None, root=None, policy=None,
                 disabled=None, check_env=True):
    root = Path(root or MYSQL_TEST_DIR)
    if policy is None:
        policy = json.loads(Path(__file__).with_suffix(".json").read_text())
    version = ""
    if check_env:
        version = subprocess.check_output([MYSQLTEST_BIN, "--version"], text=True).strip()
        if sys.platform != "linux" or version.split("Ver ")[-1].split("-")[0] != policy["mysqltest"]:
            raise ValueError(f"expected Linux mysqltest {policy['mysqltest']}, got {version}")
    support = inventory(root, cases, policy)
    if disabled is None:
        disabled = upstream_disabled()
    else:
        disabled = dict(disabled)
    disabled.update(policy["exclude"])
    exclude_suites = policy.get("exclude_suites", {})
    exclude_includes = policy.get("exclude_includes", {})
    include_cache = {}
    selected, excluded = [], []
    for case in cases:
        if not _matches_suite_filter(case.test_id, suites):
            continue
        reason = disabled.get(case.test_id)
        if not reason:
            suite_reason = exclude_suites.get(suite_of(case.test_id))
            if suite_reason:
                reason = f"Excluded suite ({suite_of(case.test_id)}): {suite_reason}"
        if not reason and exclude_includes:
            incs = collect_includes(root, case.test_file, include_cache)
            matched = sorted(inc for inc in incs if inc in exclude_includes)
            if matched:
                first = matched[0]
                reason = f"Excluded include ({first}): {exclude_includes[first]}"
        if reason:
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
    parser.add_argument("--suite", nargs="+", default=["all"],
                        help="Official suites to qualify (default: all).")
    parser.add_argument("--jobs", type=int, default=default_jobs())
    parser.add_argument("--profile", choices=["fast", "release"], default="fast")
    parser.add_argument("--timeout", type=int, default=60)
    parser.add_argument("--json-report", type=Path,
                        default=Path(PROJECT_ROOT) / "target/conformance.json")
    args = parser.parse_args()
    if min(args.timeout, args.jobs) < 1:
        parser.error("jobs and timeout must be positive")
    cases, excluded, metadata = select_cases(
        build_official_suite_cases(["all"], "", args.timeout, 0),
        suites=args.suite,
    )
    suite_label = "official:" + ",".join(args.suite)
    print(f"{suite_label}: {len(cases)} applicable, {len(excluded)} excluded, "
          f"{len(metadata['support'])} support files", flush=True)
    start = time.monotonic()
    outcomes, profile = run_parallel_suite(
        cases, jobs=args.jobs, profile=args.profile, init_mtr_db=True,
        isolated=True, reject_dir=str(args.json_report.with_suffix(".rejects")),
    )
    passed = sum(o.status == "pass" for o in outcomes)
    metadata["applicable"] = len(cases)
    metadata["conformance_pct"] = round(100 * passed / len(cases), 3)
    write_json_report(str(args.json_report), suite_label, profile, args.jobs,
                      time.monotonic() - start, outcomes + excluded, None, metadata)
    print(f"Passed {passed}/{len(cases)} applicable tests. See {args.json_report}")
    return 0 if qualify(cases, outcomes) else 1


if __name__ == "__main__":
    sys.exit(main())
