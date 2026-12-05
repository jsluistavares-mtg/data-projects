import pytest

from src.session import get_spark, stop_spark


@pytest.fixture(scope="session")
def spark():
    session = get_spark()
    yield session
    stop_spark()
