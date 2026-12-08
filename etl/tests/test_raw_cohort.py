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


def test_real_extract_all_uses_pins(tmp_path, staged):
    from ficha_etl.transform import extract_all

    cohort = RawCohort.from_staged("2026-08", "run-a", tmp_path, staged)
    results = extract_all("2026-08", None, tmp_path / "extracted", cohort=cohort)
    assert len(results) == 37
    assert {item.zip_name: item.csv_path.read_text() for item in results} == {
        pin.name: pin.name for pin in cohort.pins
    }
    with pytest.raises(ValueError, match="matching month"):
        extract_all("2026-07", None, tmp_path / "other", cohort=cohort)
