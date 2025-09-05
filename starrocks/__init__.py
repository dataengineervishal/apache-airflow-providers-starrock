"""StarRocks Airflow provider initialization."""

from .version import __version__

def get_provider_info():
    return {
        "package-name": "apache-airflow-providers-starrocks",
        "name": "StarRocks",
        "description": "Third-party Apache Airflow provider for StarRocks database",
        "hook-class-names": ["starrocks.hooks.starrocks.StarRocksHook"],
        "version": __version__,
    }