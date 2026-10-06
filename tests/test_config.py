from common.config import settings


def test_defaults_load():
    assert settings.cdc_topic.startswith("cdc.")
