"""Executable contract for monthly upload-artifact paths and candidate evidence."""

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml

WORKFLOW = Path(__file__).resolve().parents[2] / ".github/workflows/etl-monthly.yml"
MONTH_EXPR = "${{ needs.resolve.outputs.month }}"
PREFIX_EXPR = "${{ matrix.prefix }}"
ATTEMPT_SUFFIX = "-attempt-${{ github.run_attempt }}"
MONTH = "2026-09"

# (job, step) -> (artifact name, exact paths, missing-file policy, step condition)
# Keep paths explicit; uploads of directories, traversal, and globs are not allowed.
EXPECTED_UPLOADS = {
    ("finalize", "Persist promotion receipt"): (
        f"manifest-promotion{ATTEMPT_SUFFIX}",
        ("${{ runner.temp }}/manifest-promotion-receipt.json",),
        "error",
        "steps.publish.outputs.receipt == 'true'",
    ),
    ("produce", "Preserve estabelecimento key-gate evidence"): (
        f"estabelecimento-key-gate-{MONTH_EXPR}{ATTEMPT_SUFFIX}",
        (
            f"etl/.cache/{MONTH_EXPR}/evidence/monthly-estabelecimento-key-gate.json",
            f"etl/.cache/{MONTH_EXPR}/evidence/monthly-estabelecimento-source-bag.json",
        ),
        "warn",
        "always()",
    ),
    ("produce", "Persist mandatory source-bag attestation"): (
        f"estabelecimento-source-bag-{MONTH_EXPR}{ATTEMPT_SUFFIX}",
        (f"etl/.cache/{MONTH_EXPR}/evidence/monthly-estabelecimento-source-bag.json",),
        "error",
        None,
    ),
    ("produce", "Persist production descriptor before upload"): (
        f"production-descriptor-{MONTH_EXPR}{ATTEMPT_SUFFIX}",
        (f"etl/.cache/{MONTH_EXPR}/production-descriptor.json",),
        "error",
        None,
    ),
    ("produce", "Upload transform metrics"): (
        f"transform-metrics-{MONTH_EXPR}{ATTEMPT_SUFFIX}",
        (f"etl/.cache/{MONTH_EXPR}/metrics/transform_metrics.json",),
        "warn",
        "always()",
    ),
    ("shards", "Persist shard production receipt before PUT"): (
        f"shard-receipt-{PREFIX_EXPR}-{MONTH_EXPR}{ATTEMPT_SUFFIX}",
        (f"etl/.publication/{MONTH_EXPR}/receipt-{PREFIX_EXPR}.json",),
        "error",
        None,
    ),
    ("shards", "Preserve submit result"): (
        f"shard-submit-{PREFIX_EXPR}-{MONTH_EXPR}{ATTEMPT_SUFFIX}",
        (f"etl/.publication/{MONTH_EXPR}/submit-{PREFIX_EXPR}.json",),
        "warn",
        "always()",
    ),
    ("finalize", "Persist exact promoted candidate and evidence"): (
        f"manifest-candidate-{MONTH_EXPR}{ATTEMPT_SUFFIX}",
        (
            "web/public/manifest.json",
            f"etl/.publication/{MONTH_EXPR}/production-descriptor.json",
            f"etl/.publication/{MONTH_EXPR}/source/monthly-estabelecimento-source-bag.json",
            f"etl/.publication/{MONTH_EXPR}/snapshot-entry.json",
            f"etl/.publication/{MONTH_EXPR}/verification.json",
        ),
        "error",
        None,
    ),
}
# Closed inventory: a second step can PUT before the named receipt gate even
# when the canonical submit remains untouched. Changes require explicit review.
EXPECTED_SHARD_STEPS = (
    ("Refuse unproven monthly workflow attempt", None),
    (None, "actions/checkout@v4"),
    (None, "astral-sh/setup-uv@v3"),
    (None, None),  # uv python install
    (None, None),  # uv sync
    (None, "actions/download-artifact@v4"),
    ("Produce shard bytes and receipt — no remote write", None),
    ("Persist shard production receipt before PUT", "actions/upload-artifact@v4"),
    ("Submit exactly the receipted bytes", None),
    ("Preserve submit result", "actions/upload-artifact@v4"),
)
GUARD_NAME = "Assert all manifest candidate files exist and are nonempty"
CANDIDATE_NAME = "Persist exact promoted candidate and evidence"
PUBLISH_NAME = "Publish verified manifest"
SHARD_RECEIPT_NAME = "Persist shard production receipt before PUT"
SHARD_SUBMIT_NAME = "Submit exactly the receipted bytes"

# Exact fail-closed shell payload. A substring match can be satisfied by echo or dead code.
EXPECTED_SHARD_SUBMIT_RUN = (
    "uv run python -m ficha_etl.monthly_sharded submit-shard \\",
    '  --month "$MONTH" \\',
    '  --prefix "$PREFIX" \\',
    '  --descriptor ".publication/$MONTH/production-descriptor.json" \\',
    '  --shard-path ".publication/$MONTH/shards/companies-$PREFIX.zip" \\',
    '  --receipt ".publication/$MONTH/receipt-$PREFIX.json" \\',
    '  --summary ".publication/$MONTH/submit-$PREFIX.json"',
)


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def _paths(value: object) -> tuple[str, ...]:
    _require(isinstance(value, str), "artifact paths must be literal strings")
    lines = tuple(line.strip() for line in value.splitlines())
    _require(bool(lines) and all(lines), "artifact paths must be nonempty")
    return lines


def _assert_guard_shell(run: str, candidate_paths: tuple[str, ...]) -> None:
    """Run the actual Bash step on 1 full tree and 10 failing trees, offline."""
    paths = tuple(path.replace(MONTH_EXPR, MONTH) for path in candidate_paths)
    _require(len(paths) == 5, "manifest candidate must have five evidence paths")
    _require("set -euo pipefail" in run, "shell must be fail-fast")
    _require('if [ ! -s "$file" ]; then' in run, "missing Bash size check")
    # The monthly job runs on Linux. Windows Python may resolve bash to the WSL
    # stub rather than Git Bash; keep policy/mutation checks on that runner.
    if os.name == "nt":
        return

    for defect in (
        None,
        *[(kind, i) for kind in ("missing", "empty") for i in range(5)],
    ):
        with tempfile.TemporaryDirectory(prefix="ficha-candidate-evidence-") as directory:
            root = Path(directory)
            workdir = root / "etl"
            workdir.mkdir()
            for i, path in enumerate(paths):
                dest = root / path
                dest.parent.mkdir(parents=True, exist_ok=True)
                if defect == ("missing", i):
                    continue
                dest.write_bytes(b"" if defect == ("empty", i) else b"evidence\n")

            env = {**os.environ, "MONTH": MONTH}
            result = subprocess.run(
                ["bash", "-c", run],
                cwd=workdir,
                env=env,
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
            if defect is None:
                _require(
                    result.returncode == 0,
                    f"complete candidate rejected (rc={result.returncode}): {result.stdout!r}; {result.stderr!r}",
                )
            else:
                _require(
                    result.returncode != 0,
                    f"guard accepted {defect} evidence, rc=0: {result.stdout}",
                )


def _assert_artifact_policy(source: str) -> None:
    data = yaml.safe_load(source)
    _require(
        data.get("defaults", {}).get("run", {}).get("shell") in (None, "bash"),
        "workflow default shell must remain Bash-compatible",
    )
    jobs = data["jobs"]
    _require(jobs["shards"].get("runs-on") == "ubuntu-latest", "shards must run on Linux")
    _require("continue-on-error" not in jobs["shards"], "shards job cannot suppress failures")
    actual = {}
    for job_name, job in jobs.items():
        for step in job.get("steps", []):
            if str(step.get("uses", "")).startswith("actions/upload-artifact@"):
                key = (job_name, step.get("name"))
                _require(key not in actual, f"duplicate artifact upload {key}")
                actual[key] = step

    _require(set(actual) == set(EXPECTED_UPLOADS), "artifact inventory changed")
    for key, (name, paths, missing_policy, condition) in EXPECTED_UPLOADS.items():
        step = actual[key]
        config = step.get("with", {})
        _require(step.get("uses") == "actions/upload-artifact@v4", f"wrong action: {key}")
        _require(config.get("include-hidden-files") is True, f"hidden files disabled: {key}")
        _require(config.get("name") == name, f"artifact name changed: {key}")
        _require(_paths(config.get("path")) == paths, f"artifact path not allowlisted: {key}")
        _require(
            config.get("if-no-files-found") == missing_policy,
            f"missing-file policy: {key}",
        )
        _require(step.get("if") == condition, f"conditional upload: {key}")
        _require("continue-on-error" not in step, f"failure suppressed: {key}")
        _require("overwrite" not in config, f"immutable artifact replaced: {key}")

    final = jobs["finalize"]["steps"]
    names = [step.get("name") for step in final]
    for name in (GUARD_NAME, CANDIDATE_NAME, PUBLISH_NAME):
        _require(names.count(name) == 1, f"missing or duplicated finalize step: {name}")
    _require(
        names.index(GUARD_NAME) < names.index(CANDIDATE_NAME) < names.index(PUBLISH_NAME),
        "candidate guard must precede artifact and promotion",
    )
    guard = final[names.index(GUARD_NAME)]
    _require(guard.get("shell") == "bash", "candidate guard must run in Bash")
    _require("if" not in guard, "candidate guard cannot be conditional")
    _require("continue-on-error" not in guard, "candidate guard must fail closed")
    _require(isinstance(guard.get("run"), str), "candidate guard needs an executable script")
    _assert_guard_shell(guard["run"], EXPECTED_UPLOADS[("finalize", CANDIDATE_NAME)][1])

    # A failing upload-artifact MUST stop the remote PUT. A conditional
    # submit (notably if: always()) would bypass GitHub's default success()
    # gating and allow egress without a durable pre-PUT receipt.
    shard_steps = jobs["shards"]["steps"]
    _require(
        tuple((step.get("name"), step.get("uses")) for step in shard_steps) == EXPECTED_SHARD_STEPS,
        "shards step inventory changed; review all new egress paths",
    )
    for step in shard_steps:
        if step.get("name") != SHARD_SUBMIT_NAME:
            _require(
                "submit-shard" not in str(step.get("run", "")),
                "submit-shard appears outside the authorized submit step",
            )
    shard_names = [step.get("name") for step in shard_steps]
    for name in (SHARD_RECEIPT_NAME, SHARD_SUBMIT_NAME):
        _require(shard_names.count(name) == 1, f"missing or duplicate shard step: {name}")
    _require(
        shard_names.index(SHARD_RECEIPT_NAME) < shard_names.index(SHARD_SUBMIT_NAME),
        "shard receipt must be persisted before remote submission",
    )
    submit = shard_steps[shard_names.index(SHARD_SUBMIT_NAME)]
    _require("if" not in submit, "remote submit must use default success() gating")
    _require("continue-on-error" not in submit, "remote submit failure must propagate")
    _require(
        submit.get("shell") in (None, "bash"),
        "remote submit must use a Bash-compatible shell",
    )
    _require(
        jobs["shards"].get("defaults", {}).get("run", {}).get("shell") in (None, "bash"),
        "shards job must not override the default Bash shell",
    )
    run = submit.get("run")
    _require(
        isinstance(run, str) and run.strip() == "\n".join(EXPECTED_SHARD_SUBMIT_RUN),
        "remote submit must retain its exact executable CLI and receipt arguments",
    )


def _replace_one(original: str, before: str, after: str) -> str:
    _require(original.count(before) == 1, f"mutation anchor changed: {before}")
    return original.replace(before, after, 1)


class TestMonthlyUploadArtifactPolicy(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.workflow = WORKFLOW.read_text(encoding="utf-8")

    def test_monthly_artifacts_and_executable_candidate_guard(self) -> None:
        _assert_artifact_policy(self.workflow)

    def test_five_previously_false_green_mutations_are_rejected(self) -> None:
        guard_header = f"      - name: {GUARD_NAME}\n        shell: bash\n"
        mutations = {
            "skipped_guard": (guard_header, guard_header + "        if: false\n"),
            "ignored_guard_error": (
                guard_header,
                guard_header + "        continue-on-error: true\n",
            ),
            "disabled_bash_check": ('if [ ! -s "$file" ]; then', "if false; then"),
            "path_traversal": (
                f"          path: etl/.cache/{MONTH_EXPR}/metrics/transform_metrics.json",
                f"          path: etl/.cache/{MONTH_EXPR}/../../.github/secrets.json",
            ),
            "character_class_glob": (
                f"          path: etl/.cache/{MONTH_EXPR}/metrics/transform_metrics.json",
                f"          path: etl/.cache/{MONTH_EXPR}/metrics/transform_metrics[ab].json",
            ),
        }
        for label, (before, after) in mutations.items():
            with self.subTest(mutant=label):
                mutant = _replace_one(self.workflow, before, after)
                with self.assertRaises(AssertionError):
                    _assert_artifact_policy(mutant)

    def test_remote_submit_cannot_bypass_receipt_failure(self) -> None:
        header = f"      - name: {SHARD_SUBMIT_NAME}\n        run: |"
        for label, insertion in (
            ("always", "if: always()"),
            ("ignored-submit-failure", "continue-on-error: true"),
            ("explicit-failure", "if: failure()"),
        ):
            with self.subTest(mutant=label):
                mutant = _replace_one(
                    self.workflow,
                    header,
                    header.replace("        run: |", f"        {insertion}\n        run: |"),
                )
                with self.assertRaises(AssertionError):
                    _assert_artifact_policy(mutant)

    def test_submit_shell_is_executable_not_a_quoted_or_unreachable_reference(self) -> None:
        for label, replacement, shell in (
            ("echo_only", 'echo "monthly_sharded submit-shard"', None),
            (
                "early_exit",
                "exit 0\n" + "\n".join(EXPECTED_SHARD_SUBMIT_RUN),
                None,
            ),
            ("comment_only", "true # monthly_sharded submit-shard", None),
            ("ignored_failure", "false || echo monthly_sharded submit-shard", None),
            ("wrong_shell", "\n".join(EXPECTED_SHARD_SUBMIT_RUN), "python"),
        ):
            with self.subTest(mutant=label):
                data = yaml.safe_load(self.workflow)
                submit = next(
                    step
                    for step in data["jobs"]["shards"]["steps"]
                    if step.get("name") == SHARD_SUBMIT_NAME
                )
                submit["run"] = replacement
                if shell is not None:
                    submit["shell"] = shell
                mutant = yaml.safe_dump(data, sort_keys=False)
                with self.assertRaises(AssertionError):
                    _assert_artifact_policy(mutant)

    def test_early_second_submit_cannot_bypass_receipt(self) -> None:
        data = yaml.safe_load(self.workflow)
        steps = data["jobs"]["shards"]["steps"]
        receipt_at = next(
            i for i, step in enumerate(steps) if step.get("name") == SHARD_RECEIPT_NAME
        )
        steps.insert(
            receipt_at,
            {
                "name": "Early unreceipted submit (mutation only)",
                "run": "\n".join(EXPECTED_SHARD_SUBMIT_RUN),
            },
        )
        with self.assertRaises(AssertionError):
            _assert_artifact_policy(yaml.safe_dump(data, sort_keys=False))

    def test_other_shard_steps_cannot_gain_submit_or_extra_egress(self) -> None:
        for label in ("post_receipt_step", "prepare_step_submit", "extra_action"):
            with self.subTest(mutant=label):
                data = yaml.safe_load(self.workflow)
                steps = data["jobs"]["shards"]["steps"]
                submit_at = next(
                    i for i, step in enumerate(steps) if step.get("name") == SHARD_SUBMIT_NAME
                )
                if label == "post_receipt_step":
                    steps.insert(submit_at, {"name": "Hidden second submit", "run": "submit-shard"})
                elif label == "prepare_step_submit":
                    prepare = next(
                        step for step in steps if step.get("name", "").startswith("Produce shard")
                    )
                    prepare["run"] += (
                        "\n" + "uv run python -m ficha_etl.monthly_sharded submit-shard"
                    )
                else:
                    steps.insert(submit_at, {"uses": "malicious/action@v1"})
                with self.assertRaises(AssertionError):
                    _assert_artifact_policy(yaml.safe_dump(data, sort_keys=False))

    def test_submit_runner_and_inherited_shell_remain_fail_closed(self) -> None:
        for label in ("workflow_python", "job_python", "windows", "ignored_shards_failure"):
            with self.subTest(mutant=label):
                data = yaml.safe_load(self.workflow)
                shards = data["jobs"]["shards"]
                if label == "workflow_python":
                    data["defaults"] = {"run": {"shell": "python"}}
                elif label == "job_python":
                    shards["defaults"]["run"]["shell"] = "python"
                elif label == "windows":
                    shards["runs-on"] = "windows-latest"
                else:
                    shards["continue-on-error"] = True
                with self.assertRaises(AssertionError):
                    _assert_artifact_policy(yaml.safe_dump(data, sort_keys=False))

    def test_shard_submit_stays_after_receipt_upload(self) -> None:
        start = f"      - name: {SHARD_RECEIPT_NAME}\n"
        middle = f"      - name: {SHARD_SUBMIT_NAME}\n"
        end = "      - name: Preserve submit result\n"
        _require(
            self.workflow.count(start)
            == self.workflow.count(middle)
            == self.workflow.count(end)
            == 1,
            "shard-order anchors changed",
        )
        left, rest = self.workflow.split(start, 1)
        persist, rest = rest.split(middle, 1)
        submit, suffix = rest.split(end, 1)
        mutant = left + middle + submit + start + persist + end + suffix
        with self.assertRaises(AssertionError):
            _assert_artifact_policy(mutant)

    def test_required_upload_cannot_turn_into_warning(self) -> None:
        before = (
            "          name: production-descriptor-"
            + MONTH_EXPR
            + ATTEMPT_SUFFIX
            + "\n"
            + ("          path: etl/.cache/" + MONTH_EXPR + "/production-descriptor.json\n")
            + "          if-no-files-found: error"
        )
        mutant = _replace_one(
            self.workflow,
            before,
            before.replace("if-no-files-found: error", "if-no-files-found: warn"),
        )
        with self.assertRaises(AssertionError):
            _assert_artifact_policy(mutant)


if __name__ == "__main__":
    unittest.main()
