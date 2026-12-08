"""Shared ZIP admission/extraction implementation (offline pilot B)."""

import tempfile
import zipfile
from contextlib import ExitStack, closing
from dataclasses import dataclass
from pathlib import Path

from ficha_etl import raw_preflight


def _write_exact(handle, chunk):
    if handle.write(chunk) != len(chunk):
        raise OSError("short write in provisional ZIP sink")


def _require_fresh_destination(path):
    try:
        path.lstat()
    except FileNotFoundError:
        return
    raise FileExistsError(f"ZIP admission destination already exists: {path}")


@dataclass
class AdmissionBudget:
    expanded: int = 0
    members: int = 0


def extract_admitted_zip(
    zip_path,
    dest_dir,
    *,
    open_sink=lambda path: path.open("xb"),
    budget=None,
):
    """Extract an admitted flat ZIP into a fresh destination.

    This is the experimental B route. No production caller selects it yet;
    semantic name/alias policy remains provisional. The budget advances only
    after every member and sink is closed and staging is published. The caller
    must own the destination namespace exclusively; these checks are not an
    atomic no-replace operation against concurrent external writers.
    """
    if budget is None:
        budget = AdmissionBudget()
    _require_fresh_destination(dest_dir)
    dest_dir.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dest_dir.parent) as temporary:
        staging = Path(temporary) / "admitted"
        staging.mkdir()
        names = []
        with ExitStack() as sinks, zipfile.ZipFile(zip_path) as archive:

            def sink_for(entry):
                # Close the previous member before opening the next one.
                # closing() invokes close(), never a suppressing __exit__.
                sinks.close()
                if entry.is_dir():
                    return None
                name = entry.filename
                if (
                    name != entry.orig_filename
                    or name in ("", ".", "..")
                    or any(char in name for char in ("/", "\\", ":", "\x00"))
                ):
                    raise ValueError("name outside pilot fixture domain")
                names.append(name)
                handle = sinks.enter_context(closing(open_sink(staging / name)))
                return lambda chunk: _write_exact(handle, chunk)

            totals = raw_preflight._check_zip_members(
                archive, expanded=budget.expanded, members=budget.members, sink_for=sink_for
            )
        # No sink or archive handle remains open; close failure cannot publish.
        _require_fresh_destination(dest_dir)
        staging.rename(dest_dir)
        budget.expanded, budget.members = totals
        return [dest_dir / name for name in names]
