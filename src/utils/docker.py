"""
Docker Compose utilities for deploying RisingWave and target systems.

Wraps docker compose commands for starting, stopping, and checking
the health of the deployment infrastructure.
"""

import logging
import subprocess
import time
from pathlib import Path

logger = logging.getLogger(__name__)


def compose_up(
    compose_file: Path,
    detach: bool = True,
    build: bool = False,
    wait_seconds: int = 40,
) -> None:
    """Start services defined in a Docker Compose file.

    Args:
        compose_file: Path to the docker-compose.yml file.
        detach: Run containers in the background.
        build: Build images before starting.
        wait_seconds: Seconds to wait after starting for services to
            become healthy.

    Raises:
        FileNotFoundError: If the compose file does not exist.
        subprocess.CalledProcessError: If docker compose fails.
    """
    compose_file = Path(compose_file)
    if not compose_file.exists():
        raise FileNotFoundError(f"Compose file not found: {compose_file}")

    cmd = ["docker", "compose", "-f", str(compose_file), "up"]
    if detach:
        cmd.append("-d")
    if build:
        cmd.append("--build")

    logger.info("Starting services from %s", compose_file.name)
    subprocess.run(cmd, check=True, cwd=compose_file.parent)

    if wait_seconds > 0:
        logger.info("Waiting %d seconds for services to be ready...", wait_seconds)
        time.sleep(wait_seconds)


def compose_down(compose_file: Path, volumes: bool = True) -> None:
    """Stop and remove services defined in a Docker Compose file.

    Args:
        compose_file: Path to the docker-compose.yml file.
        volumes: Also remove named volumes declared in the compose file.
    """
    compose_file = Path(compose_file)
    cmd = ["docker", "compose", "-f", str(compose_file), "down"]
    if volumes:
        cmd.append("-v")

    logger.info("Stopping services from %s", compose_file.name)
    subprocess.run(cmd, check=True, cwd=compose_file.parent)


def compose_ps(compose_file: Path) -> str:
    """List running services from a Docker Compose file.

    Args:
        compose_file: Path to the docker-compose.yml file.

    Returns:
        The output of docker compose ps.
    """
    compose_file = Path(compose_file)
    cmd = ["docker", "compose", "-f", str(compose_file), "ps"]
    result = subprocess.run(cmd, capture_output=True, text=True, check=True,
                            cwd=compose_file.parent)
    return result.stdout
