"""Exercise the manifest producer with local Git repositories only."""

import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

WORKFLOW = Path(__file__).parents[2] / ".github/workflows/etl-monthly.yml"


@pytest.mark.skipif(
    sys.platform == "win32" or not all(shutil.which(t) for t in ("bash", "git", "jq", "sha256sum")),
    reason="manifest job uses Ubuntu Bash, Git and jq",
)
@pytest.mark.parametrize("drift", [False, True])
def test_publish_refuses_unverified_rebase_bytes(tmp_path, drift):
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    script = next(
        step["run"] for step in workflow["jobs"]["finalize"]["steps"] if step.get("id") == "publish"
    )
    env = dict(os.environ, GIT_ALLOW_PROTOCOL="file", GIT_CONFIG_NOSYSTEM="1")
    env.update(GIT_CONFIG_GLOBAL=os.devnull)

    def git(cwd, *args, check=True):
        return subprocess.run(["git", *args], cwd=cwd, env=env, capture_output=True, check=check)

    remote = tmp_path / "remote.git"
    git(tmp_path, "init", "--bare", "--initial-branch=main", str(remote))
    worker = tmp_path / "worker"
    git(tmp_path, "clone", str(remote), str(worker))
    git(worker, "config", "user.name", "test")
    git(worker, "config", "user.email", "test@example.invalid")
    rel = Path("web/public/manifest.json")
    manifest = worker / rel
    manifest.parent.mkdir(parents=True)
    original = dict(current="2026-07", a=1, b=2, c=3, d=4, marker="A")
    manifest.write_text(json.dumps(original, indent=2) + "\n", encoding="utf-8")
    git(worker, "add", ".")
    git(worker, "commit", "-m", "base")
    git(worker, "push", "origin", "main")
    head = git(worker, "rev-parse", "HEAD").stdout.decode().strip()
    rival = tmp_path / "rival"
    git(tmp_path, "clone", str(remote), str(rival))
    git(rival, "config", "user.name", "test")
    git(rival, "config", "user.email", "test@example.invalid")
    if drift:
        (rival / rel).write_text(
            json.dumps(dict(original, marker="B"), indent=2) + "\n", encoding="utf-8"
        )
    else:
        (rival / "unrelated").write_text("concurrent update", encoding="utf-8")
    git(rival, "add", ".")
    git(rival, "commit", "-m", "concurrent update")
    git(rival, "push", "origin", "main")
    manifest.write_text(
        json.dumps(dict(original, current="2026-08"), indent=2) + "\n", encoding="utf-8"
    )
    candidate = manifest.read_bytes()
    (worker / "etl").mkdir()
    fake = tmp_path / "gh"
    fake.write_text(
        '#!/bin/bash\nprintf "%s\\n" "$*" >> "$CALLS"\n'
        'case "$1 $2" in "pr list") echo 42;; "pr merge") :;; *) exit 99;; esac\n',
        encoding="utf-8",
    )
    fake.chmod(0o755)
    calls = tmp_path / "calls"
    output = tmp_path / "output"
    receipt = tmp_path / "manifest-promotion-receipt.json"
    env.update(
        PATH=f"{tmp_path}{os.pathsep}{os.environ['PATH']}",
        CALLS=str(calls),
        MONTH="2026-08",
        GITHUB_RUN_ID="123",
        GITHUB_RUN_ATTEMPT="1",
        GITHUB_SHA=head,
        RUNNER_TEMP=str(tmp_path),
        GITHUB_OUTPUT=str(output),
    )
    result = subprocess.run(
        ["bash", "-c", script], cwd=worker / "etl", env=env, capture_output=True, check=False
    )
    published = git(remote, "rev-parse", "refs/heads/automation/etl-manifest", check=False)
    if drift:
        assert result.returncode == 1, result.stderr.decode()
        assert b"Manifest changed during rebase" in result.stderr
        assert published.returncode != 0
        assert not calls.exists()
        assert not receipt.exists()
        assert not output.exists()
        assert json.loads(manifest.read_bytes())["marker"] == "B"
    else:
        assert result.returncode == 0, result.stderr.decode()
        assert published.returncode == 0
        actual = git(remote, "show", f"refs/heads/automation/etl-manifest:{rel.as_posix()}").stdout
        assert actual == candidate
        digest = json.loads(receipt.read_text(encoding="utf-8"))["manifest_sha256"]
        assert digest == hashlib.sha256(candidate).hexdigest()
        assert "pr merge 42 --auto --squash" in calls.read_text(encoding="utf-8")
        assert output.read_text(encoding="utf-8") == "receipt=true\n"
