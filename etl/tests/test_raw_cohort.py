import hashlib
import zipfile

import pytest

from ficha_etl.raw_cohort import RawCohort
from ficha_etl.sources import canonical_inventory


@pytest.fixture
def staged(tmp_path):
    result = {}
    for spec in canonical_inventory():
        path = tmp_path / spec.name
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr("data.csv", spec.name)
        body = path.read_bytes()
        result[spec.name] = (path, len(body), hashlib.sha256(body).hexdigest())
    return result


def test_same_cohort_for_extraction_and_transfer(tmp_path, staged):
    cohort = RawCohort.from_staged("2026-08", "run-a", tmp_path, staged)
    for pin in cohort.pins:
        with cohort.open_verified(pin.name) as handle, zipfile.ZipFile(handle) as archive:
            assert archive.read("data.csv") == pin.name.encode()
        with cohort.open_verified(pin.name) as handle:
            assert hashlib.sha256(handle.read()).hexdigest() == pin.sha256
    other = RawCohort.from_staged("2026-08", "run-b", tmp_path, staged)
    assert cohort.identity != other.identity


def test_missing_last_source(tmp_path, staged):
    staged.pop(canonical_inventory()[-1].name)
    with pytest.raises(ValueError, match="inventory"):
        RawCohort.from_staged("2026-08", "run-a", tmp_path, staged)


def test_last_source_mutated_before_admission(tmp_path, staged):
    path, _, _ = staged[canonical_inventory()[-1].name]
    body = path.read_bytes()
    path.write_bytes(bytes([body[0] ^ 1]) + body[1:])
    with pytest.raises(ValueError, match="digest"):
        RawCohort.from_staged("2026-08", "run-a", tmp_path, staged)


def test_mutation_between_consumers(tmp_path, staged):
    cohort = RawCohort.from_staged("2026-08", "run-a", tmp_path, staged)
    name = cohort.pins[0].name
    with cohort.open_verified(name) as handle:
        assert handle.read()
    path = staged[name][0]
    body = path.read_bytes()
    path.write_bytes(bytes([body[0] ^ 1]) + body[1:])
    with pytest.raises(ValueError, match="digest"), cohort.open_verified(name):
        pytest.fail("changed bytes exposed")


def test_persistent_mutation_during_consumption(tmp_path, staged):
    cohort = RawCohort.from_staged("2026-08", "run-a", tmp_path, staged)
    name = cohort.pins[0].name
    path = staged[name][0]
    with pytest.raises(ValueError, match="size"), cohort.open_verified(name):
        with path.open("ab") as stream:
            stream.write(b"changed")


@pytest.mark.parametrize("mode", ["a", "b"])
def test_real_extract_all_uses_pins(tmp_path, staged, mode):
    from ficha_etl.transform import extract_all

    cohort = RawCohort.from_staged("2026-08", "run-a", tmp_path, staged)
    results = extract_all(
        "2026-08", None, tmp_path / "extracted", cohort=cohort, admission_mode=mode
    )
    assert len(results) == 37
    assert {item.zip_name: item.csv_path.read_text() for item in results} == {
        pin.name: pin.name for pin in cohort.pins
    }
    with pytest.raises(ValueError, match="matching month"):
        extract_all("2026-07", None, tmp_path / "other", cohort=cohort, admission_mode=mode)


@pytest.mark.parametrize("mode", ["a", "b"])
@pytest.mark.parametrize("when", ["before_last", "after_last"])
def test_transform_stops_before_load_on_late_cohort_mutation(
    tmp_path, staged, monkeypatch, when, mode
):
    from ficha_etl import transform

    cohort = RawCohort.from_staged("2026-08", "run-a", tmp_path, staged)
    last = cohort.pins[-1]
    path = staged[last.name][0]
    original = path.read_bytes()
    mutated = bytes([original[0] ^ 1]) + original[1:]
    real_extract = (
        transform.extract_zip if mode == "a" else transform.zip_admission.extract_admitted_zip
    )
    extracted = []

    def extract_and_mutate(handle, dest_dir, **kwargs):
        result = real_extract(handle, dest_dir, **kwargs)
        extracted.append(dest_dir.name)
        if when == "after_last" and dest_dir.name == last.name:
            path.write_bytes(mutated)
        return result

    def unexpected(*args, **kwargs):
        pytest.fail("must not fetch again or start DuckDB on rejected cohort")

    if mode == "a":
        monkeypatch.setattr(transform, "extract_zip", extract_and_mutate)
    else:
        monkeypatch.setattr(transform.zip_admission, "extract_admitted_zip", extract_and_mutate)
    monkeypatch.setattr(transform.fetcher_mod, "default_chain", unexpected)
    monkeypatch.setattr(transform.duckdb, "connect", unexpected)
    if when == "before_last":
        path.write_bytes(mutated)

    output = tmp_path / "output"
    cache = tmp_path / "cache"
    neighbor = cache / cohort.month / "extracted-neighbor" / "data.csv"
    neighbor.parent.mkdir(parents=True)
    neighbor.write_bytes(b"untouched")
    with pytest.raises(ValueError, match="cohort digest changed"):
        transform.transform_snapshot(
            "2026-08",
            cache_dir=cache,
            output_dir=output,
            cohort=cohort,
            admission_mode=mode,
        )

    expected = cohort.pins[:-1] if when == "before_last" else cohort.pins
    assert extracted == [pin.name for pin in expected]
    assert not output.exists()
    assert list(cache.rglob("data.csv")) == [neighbor]
    assert neighbor.read_bytes() == b"untouched"


def test_cohort_b_cumulative_budget(tmp_path, staged, monkeypatch):
    from ficha_etl import raw_preflight, transform

    cohort = RawCohort.from_staged("2026-08", "run-a", tmp_path, staged)
    monkeypatch.setattr(raw_preflight, "_MAX_RAW_MEMBERS", 36)

    def unexpected(*args, **kwargs):
        pytest.fail("must not fetch or load after rejected cohort")

    monkeypatch.setattr(transform.fetcher_mod, "default_chain", unexpected)
    monkeypatch.setattr(transform.duckdb, "connect", unexpected)
    cache = tmp_path / "cache"
    output = tmp_path / "output"
    with pytest.raises(RuntimeError, match="invalid ZIP member count"):
        transform.transform_snapshot(
            cohort.month, cache_dir=cache, output_dir=output, cohort=cohort, admission_mode="b"
        )
    assert not output.exists()
    assert not list(cache.rglob("data.csv"))
    assert len(list(tmp_path.glob("*.zip"))) == 37


def test_staged_parent_with_dotdot(tmp_path, staged):
    other = tmp_path / "other"
    other.mkdir()
    alias = other / ".."
    via_alias = {name: (alias / name, size, digest) for name, (_, size, digest) in staged.items()}
    cohort = RawCohort.from_staged("2026-08", "run-a", alias, via_alias)
    assert cohort.root == tmp_path.resolve()
    assert len(cohort.pins) == 37


def test_staged_directory_alias(tmp_path, staged):
    alias = tmp_path / "alias"
    try:
        alias.symlink_to(tmp_path, target_is_directory=True)
    except (OSError, NotImplementedError):
        pytest.skip("directory symlinks unavailable")
    via_alias = {name: (alias / name, size, digest) for name, (_, size, digest) in staged.items()}
    cohort = RawCohort.from_staged("2026-08", "run-a", alias, via_alias)
    assert cohort.root == tmp_path.resolve()
    assert len(cohort.pins) == 37


def test_staged_rejects_external_identical_file(tmp_path, staged):
    name = next(iter(staged))
    path, size, digest = staged[name]
    outside = tmp_path / "outside"
    outside.mkdir()
    copied = outside / name
    copied.write_bytes(path.read_bytes())
    staged[name] = (copied, size, digest)
    with pytest.raises(ValueError, match="outside canonical cohort"):
        RawCohort.from_staged("2026-08", "run-a", tmp_path, staged)


def test_staged_rejects_noncanonical_leaf(tmp_path, staged):
    name = next(iter(staged))
    path, size, digest = staged[name]
    alias = tmp_path / "wrong-name.zip"
    alias.write_bytes(path.read_bytes())
    staged[name] = (alias, size, digest)
    with pytest.raises(ValueError, match="outside canonical cohort"):
        RawCohort.from_staged("2026-08", "run-a", tmp_path, staged)


def test_staged_rejects_symlink_leaf(tmp_path, staged):
    name = next(iter(staged))
    path, _, _ = staged[name]
    copied = tmp_path / "target.zip"
    path.rename(copied)
    try:
        path.symlink_to(copied)
    except (OSError, NotImplementedError):
        pytest.skip("file symlinks unavailable")
    with pytest.raises(ValueError, match="not a regular file"):
        RawCohort.from_staged("2026-08", "run-a", tmp_path, staged)


def test_admission_hashes_each_pin_once_but_consumption_checks_twice(tmp_path, staged, monkeypatch):
    real_digest = hashlib.file_digest
    calls = []

    def counted(handle, *args, **kwargs):
        calls.append(handle.fileno())
        return real_digest(handle, *args, **kwargs)

    monkeypatch.setattr(hashlib, "file_digest", counted)
    cohort = RawCohort.from_staged("2026-08", "run-a", tmp_path, staged)
    assert len(calls) == 37
    calls.clear()
    with cohort.open_verified(cohort.pins[0].name) as handle:
        assert handle.read()
    assert len(calls) == 2
