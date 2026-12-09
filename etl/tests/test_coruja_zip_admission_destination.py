"""Regression tests for fresh-destination semantics of ZIP admission B."""

import zipfile

import pytest

from ficha_etl.zip_admission import AdmissionBudget, extract_admitted_zip


@pytest.mark.parametrize("occupied", ["empty", "nonempty", "file"])
def test_existing_destination_is_not_replaced(tmp_path, occupied):
    source = tmp_path / "fixture.zip"
    with zipfile.ZipFile(source, "w") as archive:
        archive.writestr("data.csv", b"abc")
    dest = tmp_path / "dest"
    if occupied == "file":
        dest.write_bytes(b"keep")
    else:
        dest.mkdir()
        if occupied == "nonempty":
            (dest / "sentinel").write_bytes(b"keep")
    before = dest.stat()
    budget = AdmissionBudget(expanded=17, members=3)
    with pytest.raises(FileExistsError, match="destination already exists"):
        extract_admitted_zip(source, dest, budget=budget)
    assert dest.stat().st_ino == before.st_ino
    if occupied == "file":
        assert dest.read_bytes() == b"keep"
    elif occupied == "nonempty":
        assert (dest / "sentinel").read_bytes() == b"keep"
    else:
        assert not list(dest.iterdir())
    assert (budget.expanded, budget.members) == (17, 3)
    assert sorted(p.name for p in tmp_path.iterdir()) == ["dest", "fixture.zip"]


def test_destination_created_before_sink_close_is_not_replaced(tmp_path):
    source = tmp_path / "fixture.zip"
    with zipfile.ZipFile(source, "w") as archive:
        archive.writestr("data.csv", b"abc")
    dest = tmp_path / "dest"
    budget = AdmissionBudget(expanded=17, members=3)

    class Sink:
        def __init__(self, path):
            self.handle = path.open("xb")

        def write(self, chunk):
            return self.handle.write(chunk)

        def close(self):
            self.handle.close()
            dest.mkdir()

    with pytest.raises(FileExistsError, match="destination already exists"):
        extract_admitted_zip(source, dest, open_sink=Sink, budget=budget)
    assert dest.is_dir()
    assert not list(dest.iterdir())
    assert (budget.expanded, budget.members) == (17, 3)
    assert sorted(p.name for p in tmp_path.iterdir()) == ["dest", "fixture.zip"]
