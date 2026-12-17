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
from autopgpool.logging import CONSOLE

T = TypeVar("T")


def build_autopgpool_docker_image(project_root: Path) -> str:
    """
    Build the AutoPGPool Docker image for testing.

    :param project_root: AutoPGPool project directory
    :return: Docker image tag
    """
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
    """
    Create a Docker network for testing.

    :return: Network name
    """
    network_name = f"autopgpool-test-{uuid4().hex}"
    subprocess.run(
        ["docker", "network", "create", network_name],
        check=True,
    )
    return network_name


def remove_docker_network(network_name: str) -> None:
    """
    Remove a Docker network.

    :param network_name: Name of the network to remove
    """
    subprocess.run(
        ["docker", "network", "rm", network_name],
        check=True,
    )


def start_postgres_container(network_name: str, postgres_version: int) -> tuple[str, str]:
    """
    Start a PostgreSQL container for testing.

    :param postgres_version: PostgreSQL major version
    :param network_name: Docker network name to connect to
    :return: Container ID and container name
    """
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
    """
    Create a test configuration file for autopgpool using the pydantic models.

    :param tmp_path: Temporary directory for the test configuration
    :param postgres_host: Hostname of the PostgreSQL container
    :param postgres_port: Port of the PostgreSQL container
    :return: Path to the configuration file
    """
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
    """
    Start an autopgpool container for testing.

    :param image_tag: Docker image tag to run
    :param config_path: Path to the configuration file
    :param network_name: Docker network name to connect to
    :return: Container ID
    """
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


def cleanup_container(container_id: str) -> None:
    """
    Stop and remove a Docker container.

    :param container_id: Docker container ID
    """
    subprocess.run(["docker", "stop", container_id], check=True)
    subprocess.run(["docker", "rm", "-v", container_id], check=True)


@pytest.mark.integration
def test_autopgpool_connection(project_root: Path, tmp_path: Path) -> None:
    """
    Test that AutoPGPool correctly routes connections to PostgreSQL.

    This test:
    1. Creates a Docker network
    2. Starts a PostgreSQL container on the network
    3. Builds and starts the AutoPGPool container on the same network
    4. Verifies that connections can be made through the pool

    :param project_root: AutoPGPool project directory
    """
    postgres_version = int(os.environ.get("POSTGRES_VERSION", "19"))
    postgres_container_id: str | None = None
    pgbouncer_container_id: str | None = None
    network_name: str | None = None

    try:
        # Create Docker network
        network_name = create_docker_network()
        CONSOLE.print(f"Created Docker network: {network_name}")

        # Start PostgreSQL container
        postgres_container_id, postgres_container_name = start_postgres_container(
            network_name, postgres_version
        )
        wait_for_postgres(postgres_container_id, 5432)

        # Create test configuration - using the container name as hostname
        config_path = create_test_config(tmp_path, postgres_container_name, 5432)

        # Build and start AutoPGPool container
        autopgpool_tag = build_autopgpool_docker_image(project_root)
        pgbouncer_container_id = start_autopgpool_container(
            autopgpool_tag,
            config_path,
            network_name,
        )
        wait_for_postgres(pgbouncer_container_id, 6432)

        # Verify connection through pgbouncer
        address = subprocess.check_output(
            ["docker", "port", pgbouncer_container_id, "6432"], text=True
        )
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

    except Exception as e:
        CONSOLE.print(f"Error: {e}")

        # Print logs from containers
        if pgbouncer_container_id:
            CONSOLE.print("PgBouncer logs:")
            subprocess.run(["docker", "logs", pgbouncer_container_id], check=True)

        if postgres_container_id:
            CONSOLE.print("PostgreSQL logs:")
            subprocess.run(["docker", "logs", postgres_container_id], check=True)

        raise
    finally:
        # Clean up containers
        if pgbouncer_container_id:
            cleanup_container(pgbouncer_container_id)
        if postgres_container_id:
            cleanup_container(postgres_container_id)
        # Clean up network
        if network_name:
            remove_docker_network(network_name)
