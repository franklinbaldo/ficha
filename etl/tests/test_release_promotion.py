"""Exercise the actual release step with a fake gh; never call GitHub."""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

WORKFLOW = Path(__file__).parents[2] / ".github/workflows/release-monthly-data.yml"
FAKE_GH = r'''#!/usr/bin/env python3
import hashlib
import json
import os
import pathlib
import sys
args = sys.argv[1:]
mode = os.environ["MODE"]
head, candidate, target = "a" * 40, "b" * 40, "c" * 40
manifest = b'{"current":"2026-08"}\n'
if args[:2] == ["release", "create"]:
    pathlib.Path(os.environ["CALLS"]).write_text(json.dumps(args))
elif args[:2] == ["run", "download"]:
    assert args[2] == "123"
    name = args[args.index("--name") + 1]
    dest = pathlib.Path(args[args.index("--dir") + 1])
    if name == "manifest-promotion-attempt-1":
        dest.mkdir(parents=True)
        receipt = dict(run_id="999" if mode == "wrong-run" else "123",
                       run_attempt="2" if mode == "wrong-attempt" else "1", run_head=head,
                       month="2026-08", pr="42", candidate_head=candidate,
                       manifest_sha256=hashlib.sha256(manifest).hexdigest())
        (dest / "manifest-promotion-receipt.json").write_text(json.dumps(receipt))
    elif name == "manifest-candidate-2026-08-attempt-1":
        path = dest / "web/public/manifest.json"
        path.parent.mkdir(parents=True)
        path.write_bytes(b'{"current":"2026-07"}' if mode == "wrong-candidate" else manifest)
    else:
        raise AssertionError(args)
elif args[0] == "api":
    endpoint = next(arg for arg in args if arg.startswith("repos/"))
    if "/artifacts?" in endpoint:
        print(0 if mode == "no-receipt" else 2 if mode == "duplicate" else 1)
    elif endpoint.endswith("/pulls/42"):
        print(json.dumps(dict(merged=mode != "open-pr", merge_commit_sha=target,
            base=dict(ref="main", repo=dict(full_name="owner/repo")),
            head=dict(ref="automation/etl-manifest", repo=dict(full_name="owner/repo"),
                      sha="d" * 40 if mode == "wrong-head" else candidate))))
    elif "/compare/" in endpoint:
        print("diverged" if mode == "diverged" else "ahead")
    elif "/contents/" in endpoint:
        assert endpoint.endswith("ref=" + target)
        sys.stdout.buffer.write(b'{"current":"2026-07"}' if mode == "wrong-promoted" else manifest)
    elif "/git/matching-refs/" in endpoint:
        print(1 if mode == "existing-tag" else 0)
    else:
        raise AssertionError(args)
else:
    raise AssertionError(args)
'''


@pytest.mark.skipif(
    sys.platform == "win32" or not shutil.which("bash") or not shutil.which("jq"),
    reason="release job uses Ubuntu bash and jq",
)
@pytest.mark.parametrize(
    ("mode", "expected_code", "creates"),
    [
        ("valid", 0, True),
        ("no-receipt", 0, False),
        ("duplicate", 1, False),
        ("wrong-run", 1, False),
        ("wrong-attempt", 1, False),
        ("open-pr", 0, False),
        ("wrong-head", 1, False),
        ("diverged", 1, False),
        ("wrong-candidate", 1, False),
        ("wrong-promoted", 1, False),
        ("existing-tag", 0, False),
        ("untrusted-branch", 0, False),
        ("rerun", 0, False),
        ("foreign-repo", 0, False),
    ],
)
def test_release_uses_exact_promotion(tmp_path, mode, expected_code, creates):
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    script = next(step["run"] for step in workflow["jobs"]["release"]["steps"] if "run" in step)
    fake = tmp_path / "gh"
    fake.write_text(FAKE_GH, encoding="utf-8")
    fake.chmod(0o755)
    calls = tmp_path / "calls.json"
    env = dict(
        os.environ,
        PATH=f"{tmp_path}{os.pathsep}{os.environ['PATH']}",
        MODE=mode,
        CALLS=str(calls),
        GITHUB_REPOSITORY="owner/repo",
        RUN_REPOSITORY="other/repo" if mode == "foreign-repo" else "owner/repo",
        RUN_BRANCH="feature" if mode == "untrusted-branch" else "main",
        RUN_ID="123",
        RUN_ATTEMPT="2" if mode == "rerun" else "1",
        RUN_HEAD="a" * 40,
    )
    result = subprocess.run(["bash", "-c", script], env=env, capture_output=True, check=False)
    assert result.returncode == expected_code, result.stderr.decode()
    assert calls.exists() == creates
    if creates:
        args = json.loads(calls.read_text(encoding="utf-8"))
        assert args[2] == "data-2026-08"
        assert args[args.index("--target") + 1] == "c" * 40
