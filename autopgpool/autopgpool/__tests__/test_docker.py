import os
import subprocess
from pathlib import Path
from time import monotonic, sleep
from typing import TypeVar
from uuid import uuid4

import psycopg
import pytest
import tomli_w

from autopgpool.config import MainConfig, PgbouncerConfig, Pool, User

T = TypeVar("T")


def build_autopgpool_docker_image(project_root: Path) -> str:
    """Build the pool image from the AutoPGPool project directory."""
    test_tag = "autopgpool:test"
    subprocess.run(
        [
            "docker",
            "build",
            "-t",
            test_tag,
            ".",
        ],
        cwd=project_root,
        check=True,
    )
    return test_tag


def create_docker_network() -> str:
    """Create an isolated network for the pool and its database."""
    network_name = f"autopgpool-test-{uuid4().hex}"
    subprocess.run(
        ["docker", "network", "create", network_name],
        check=True,
    )
    return network_name


def remove_docker_network(network_name: str) -> None:
    """Remove the test network after both containers are gone."""
    subprocess.run(
        ["docker", "network", "rm", network_name],
        check=True,
    )


def start_postgres_container(network_name: str, postgres_version: int) -> tuple[str, str]:
    """Start the selected PostgreSQL major on the private test network."""
    container_name = f"postgres-{uuid4().hex}"

    container_id = (
        subprocess.check_output(
            [
                "docker",
                "run",
                "--pull=always",
                "-d",
                "--name",
                container_name,
                "--network",
                network_name,
                "-e",
                "POSTGRES_USER=test_user",
                "-e",
                "POSTGRES_PASSWORD=test_password",
                "-e",
                "POSTGRES_DB=test_db",
                f"postgres:{postgres_version}",
            ],
        )
        .decode()
        .strip()
    )

    return container_id, container_name


def wait_for_postgres(container_id: str, port: int) -> None:
    """Wait for the PostgreSQL or PgBouncer TCP listener."""
    deadline = monotonic() + 60
    while monotonic() < deadline:
        result = subprocess.run(
            [
                "docker",
                "exec",
                container_id,
                "pg_isready",
                "-d",
                f"postgresql://test_user@127.0.0.1:{port}/test_db",
            ]
        )
        if result.returncode == 0:
            return
        sleep(1)
    raise TimeoutError(f"Container {container_id} not ready on port {port} after 60 seconds")


def create_test_config(tmp_path: Path, postgres_host: str, postgres_port: int) -> Path:
    """Write a pool configuration pointing at the test database."""
    # Create the user model
    test_user = User(username="test_user", password="test_password", grants=["test_db"])

    # Create the pool model for test_db
    test_pool = Pool(
        remote=Pool.RemoteDatabase(
            host=postgres_host,
            port=postgres_port,
            database="test_db",
            username="test_user",
            password="test_password",
        ),
        pool_mode="transaction",
    )

    # Create pgbouncer config
    pgbouncer_config = PgbouncerConfig(
        listen_addr="0.0.0.0",
        listen_port=6432,
        auth_type="md5",
        pool_mode="transaction",
        max_client_conn=100,
        default_pool_size=20,
        ignore_startup_parameters=["extra_float_digits"],
        # Explicitly set these to empty lists instead of None
        admin_users=[],
        stats_users=[],
    )

    # Create the main config
    main_config = MainConfig(
        users=[test_user], pools={"test_db": test_pool}, pgbouncer=pgbouncer_config
    )

    # Convert to dictionary and then to TOML
    config_dict = main_config.model_dump(mode="json")

    # Helper function to recursively remove None values from a dict
    def remove_none_values(d: T) -> T:
        if not isinstance(d, dict):
            return d
        return {k: remove_none_values(v) for k, v in d.items() if v is not None}  # type: ignore

    # Clean the dict before serializing
    clean_config_dict = remove_none_values(config_dict)
    config_toml = tomli_w.dumps(clean_config_dict)

    # Write to file
    config_path = tmp_path / "test_config.toml"
    with open(config_path, "wb") as f:
        f.write(config_toml.encode())

    return config_path


def start_autopgpool_container(
    image_tag: str,
    config_path: Path,
    network_name: str,
) -> str:
    """Start AutoPGPool with a temporary configuration and a loopback port."""
    container_id = (
        subprocess.check_output(
            [
                "docker",
                "run",
                "-d",
                "--network",
                network_name,
                "-p",
                "127.0.0.1::6432",
                "-v",
                f"{config_path}:/etc/autopgpool/autopgpool.toml:ro",
                image_tag,
            ],
        )
        .decode()
        .strip()
    )

    return container_id


def register_container_cleanup(request: pytest.FixtureRequest, container_id: str) -> None:
    """Run finalizers in reverse order so log failures cannot prevent removal."""
    request.addfinalizer(lambda: subprocess.run(["docker", "rm", "-fv", container_id], check=True))
    request.addfinalizer(lambda: subprocess.run(["docker", "logs", container_id]))


@pytest.fixture
def pgbouncer_container(
    request: pytest.FixtureRequest, project_root: Path, tmp_path: Path
) -> tuple[str, int]:
    """Start PostgreSQL and PgBouncer with independent cleanup for each resource."""
    postgres_version = int(os.environ.get("POSTGRES_VERSION", "19"))
    network_name = create_docker_network()
    request.addfinalizer(lambda: remove_docker_network(network_name))

    postgres_id, postgres_host = start_postgres_container(network_name, postgres_version)
    register_container_cleanup(request, postgres_id)
    wait_for_postgres(postgres_id, 5432)

    config_path = create_test_config(tmp_path, postgres_host, 5432)
    image_tag = build_autopgpool_docker_image(project_root)
    pool_id = start_autopgpool_container(image_tag, config_path, network_name)
    register_container_cleanup(request, pool_id)
    wait_for_postgres(pool_id, 6432)
    return pool_id, postgres_version


@pytest.mark.integration
def test_autopgpool_connection(pgbouncer_container: tuple[str, int]) -> None:
    """Verify that AutoPGPool routes queries to the expected PostgreSQL major."""
    pgbouncer_container_id, postgres_version = pgbouncer_container
    address = subprocess.check_output(["docker", "port", pgbouncer_container_id, "6432"], text=True)
    with psycopg.connect(
        host="127.0.0.1",
        port=address.strip().split(":")[1],
        user="test_user",
        password="test_password",
        dbname="test_db",
        connect_timeout=5,
    ) as conn:
        result = conn.execute("SELECT current_setting('server_version_num')::int / 10000")
        assert result.fetchone() == (postgres_version,)
