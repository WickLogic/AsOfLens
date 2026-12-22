import pytest

from asoflens import DataEngine


@pytest.fixture
def engine(tmp_path):
    with DataEngine(tmp_path / "db") as db:
        yield db
