import hashlib
import sqlite3
from contextlib import closing
from io import BytesIO
from zipfile import ZipFile

import pytest

from ficha_etl.raw_cohort import RawCohort, RawPin
from ficha_etl.raw_cohort_readback import observe_readback
from ficha_etl.sources import canonical_inventory


@pytest.fixture
def fixture(tmp_path):
    names = [spec.name for spec in canonical_inventory()]
    pins = []
    objects = {}
    for name in names:
        stream = BytesIO()
        with ZipFile(stream, "w") as z:
            z.writestr("data.csv", name)
        data = stream.getvalue()
        sha = hashlib.sha256(data).hexdigest()
        pins.append(RawPin(name, len(data), sha))
        objects[sha] = data
    return RawCohort("2026-08", "run-a", tmp_path, tuple(pins)), objects


def test_readback(tmp_path, fixture):
    cohort, objects = fixture
    checkpoint = tmp_path / "readback.db"
    read = []

    def open_object(pin):
        read.append(pin.name)
        return BytesIO(objects[pin.sha256])

    observation = observe_readback(cohort, "a" * 64, open_object, checkpoint)
    assert observation.cohort_sha256 == cohort.identity
    assert read == [pin.name for pin in cohort.pins]
    observe_readback(cohort, "b" * 64, open_object, checkpoint)
    observe_readback(cohort, "a" * 64, open_object, checkpoint)
    assert len(read) == 111
    last = cohort.pins[-1]
    objects[last.sha256] = b"x" * last.size
    with pytest.raises(ValueError, match="differs"):
        observe_readback(cohort, "a" * 64, open_object, checkpoint)
    assert len(read) == 148
    with closing(sqlite3.connect(checkpoint)) as db:
        assert db.execute("SELECT count(*) FROM raw_readback_observation").fetchone() == (2,)


@pytest.mark.parametrize("failure", ["missing", "short", "long", "wrong", "descriptor"])
def test_no_checkpoint_on_failure(tmp_path, fixture, failure):
    cohort, objects = fixture
    checkpoint = tmp_path / "readback.db"
    last = cohort.pins[-1]
    if failure == "missing":
        del objects[last.sha256]
    elif failure == "short":
        objects[last.sha256] = objects[last.sha256][:-1]
    elif failure == "long":
        objects[last.sha256] += b"x"
    elif failure == "wrong":
        objects[last.sha256] = b"x" * last.size
    descriptor = "invalid" if failure == "descriptor" else "a" * 64
    with pytest.raises(KeyError if failure == "missing" else ValueError):
        observe_readback(cohort, descriptor, lambda pin: BytesIO(objects[pin.sha256]), checkpoint)
    assert not checkpoint.exists()
