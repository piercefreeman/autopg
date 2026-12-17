import os
import subprocess
from contextlib import closing
from pathlib import Path
from time import monotonic, sleep

import psycopg
import pytest

from autopg.constants import DOCKER_DB_VERSIONS
from autopg.diagnostics import DiagnosticController

# CI runs one major per job. Local runs cover every image by default.
versions = (
    [int(os.environ["POSTGRES_VERSION"])]
    if "POSTGRES_VERSION" in os.environ
    else DOCKER_DB_VERSIONS
)


def build_docker_image(postgres_version: int) -> str:
    """Build the AutoPG image for one PostgreSQL major."""
    test_tag = f"autopg:test-{postgres_version}"
    subprocess.run(
        [
            "docker",
            "build",
            "--pull",
            "--build-arg",
            f"POSTGRES_VERSION={postgres_version}",
            "-t",
            test_tag,
            ".",
        ],
        cwd=Path(__file__).resolve().parents[2],
        check=True,
    )
    return test_tag


def wait_for_postgres(container_id: str) -> None:
    """Wait for TCP so the socket-only init server cannot signal readiness."""
    deadline = monotonic() + 60
    while monotonic() < deadline:
        result = subprocess.run(
            ["docker", "exec", container_id, "pg_isready", "-h", "127.0.0.1", "-U", "test_user"]
        )
        if result.returncode == 0:
            return
        sleep(1)
    raise TimeoutError("PostgreSQL did not start within 60 seconds")


@pytest.fixture
def postgres_container(request: pytest.FixtureRequest, postgres_version: int) -> str:
    """Run a disposable AutoPG server and capture its logs during teardown."""
    assert postgres_version in DOCKER_DB_VERSIONS
    test_tag = build_docker_image(postgres_version)
    container_id = subprocess.check_output(
        [
            "docker",
            "run",
            "-d",
            "-p",
            "127.0.0.1::5432",
            "-e",
            "POSTGRES_USER=test_user",
            "-e",
            "POSTGRES_PASSWORD=test_password",
            "-e",
            "AUTOPG_NUM_CONNECTIONS=45",
            "-e",
            "AUTOPG_TOTAL_MEMORY_MB=1024",
            "-e",
            "AUTOPG_CPU_COUNT=4",
            test_tag,
        ],
        text=True,
    ).strip()

    request.addfinalizer(lambda: subprocess.run(["docker", "rm", "-fv", container_id], check=True))
    request.addfinalizer(lambda: subprocess.run(["docker", "logs", container_id]))
    wait_for_postgres(container_id)
    return container_id


@pytest.mark.integration
@pytest.mark.parametrize("postgres_version", versions)
def test_docker_postgres(postgres_version: int, postgres_container: str) -> None:
    """Verify the built image, generated settings, and diagnostics against a live server."""
    address = subprocess.check_output(["docker", "port", postgres_container, "5432"], text=True)
    params = {
        "host": "127.0.0.1",
        "port": address.strip().split(":")[1],
        "user": "test_user",
        "password": "test_password",
        "dbname": "test_user",
        "connect_timeout": 5,
    }
    with psycopg.connect(**params) as conn:
        assert conn.info.server_version // 10000 == postgres_version
        assert conn.execute("SHOW max_connections").fetchone() == ("45",)
        assert conn.execute("SHOW shared_buffers").fetchone() == ("256MB",)
        assert conn.execute("SHOW max_parallel_workers").fetchone() == ("4",)
        assert conn.execute("SHOW pg_stat_statements.track").fetchone() == ("all",)
        conn.execute("CREATE TABLE autopg_probe (id integer PRIMARY KEY)")
        conn.execute("INSERT INTO autopg_probe VALUES (1)")
        assert conn.execute("SELECT id FROM autopg_probe").fetchone() == (1,)

    with closing(DiagnosticController(params)) as diagnostics:
        table = diagnostics.analyze_table("autopg_probe")
        assert table.indexes and table.columns
        assert any(plan.rows_actual == 1 for plan in table.explain_results)
