"""Prepare the core image context from an extracted runtime archive."""

from pathlib import Path
import shutil
import sys


CORE_PIPELINE_CONNECTORS = {"mysql", "postgres", "sqlserver", "starrocks"}
PIPELINE_PREFIX = "flink-cdc-pipeline-connector-"
SQL_PREFIX = "flink-sql-connector-"
# MongoDB CDC also bundles the driver classes used by DiagnosticService.
CORE_SQL_CONNECTOR_PREFIXES = ("flink-sql-connector-mongodb-cdc-",)


def is_excluded(name):
    if name.startswith(PIPELINE_PREFIX):
        connector = name.removeprefix(PIPELINE_PREFIX).split("-", 1)[0]
        return connector not in CORE_PIPELINE_CONNECTORS
    return (name.startswith(SQL_PREFIX) and "-cdc-" in name
            and not name.startswith(CORE_SQL_CONNECTOR_PREFIXES))


def main():
    source, destination = (Path(arg) for arg in sys.argv[1:])
    libs = source / "target" / "runtime-libs"
    if not all(any(libs.glob(f"{PIPELINE_PREFIX}{connector}-*.jar"))
               for connector in CORE_PIPELINE_CONNECTORS):
        raise SystemExit("Runtime archive is missing a required core connector")
    shutil.copytree(source, destination, copy_function=shutil.copyfile)
    removed = 0
    for jar in (destination / "target" / "runtime-libs").glob("*.jar"):
        if is_excluded(jar.name):
            removed += jar.stat().st_size
            jar.unlink()
    print(f"Core image context excludes {removed / 2**20:.1f} MiB of connector JARs")


if __name__ == "__main__":
    main()
