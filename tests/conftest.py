import pytest

from perflab import generator
from perflab.config import load_config
from perflab.local import local_session


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    session = local_session(tmp_path_factory.mktemp("spark"), cores="2", memory="2g")
    session.conf.set("spark.sql.shuffle.partitions", "4")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def cfg():
    return load_config(profile="test", catalog=None, warmups=0, repetitions=1)


@pytest.fixture(scope="session")
def lab(spark, cfg):
    """All tables, generated once. Treat them as read-only."""
    generator.generate_all(spark, cfg)
    yield cfg
    generator.drop_all(spark, cfg)
