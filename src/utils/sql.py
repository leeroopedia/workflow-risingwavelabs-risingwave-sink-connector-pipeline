"""
SQL utility functions for interacting with RisingWave.

Provides helpers for executing SQL statements against a RisingWave
instance via the PostgreSQL wire protocol.
"""

import logging
import subprocess
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)


def execute_sql(
    sql: str,
    host: str = "localhost",
    port: int = 4566,
    database: str = "dev",
    user: str = "root",
) -> str:
    """Execute a SQL statement against RisingWave via psql.

    Args:
        sql: The SQL statement(s) to execute.
        host: RisingWave frontend host.
        port: RisingWave frontend port.
        database: Target database name.
        user: Database user.

    Returns:
        The stdout output from psql.

    Raises:
        subprocess.CalledProcessError: If the SQL execution fails.
    """
    cmd = [
        "psql",
        "-h", host,
        "-p", str(port),
        "-d", database,
        "-U", user,
        "--no-password",
        "-v", "ON_ERROR_STOP=1",
        "-c", sql,
    ]
    logger.debug("Executing SQL: %s", sql[:200])
    result = subprocess.run(cmd, capture_output=True, text=True, check=True)
    if result.stdout.strip():
        logger.debug("SQL output: %s", result.stdout.strip()[:500])
    return result.stdout


def execute_sql_file(
    file_path: Path,
    host: str = "localhost",
    port: int = 4566,
    database: str = "dev",
    user: str = "root",
) -> str:
    """Execute a SQL file against RisingWave via psql.

    Args:
        file_path: Path to the .sql file.
        host: RisingWave frontend host.
        port: RisingWave frontend port.
        database: Target database name.
        user: Database user.

    Returns:
        The stdout output from psql.

    Raises:
        FileNotFoundError: If the SQL file does not exist.
        subprocess.CalledProcessError: If the SQL execution fails.
    """
    file_path = Path(file_path)
    if not file_path.exists():
        raise FileNotFoundError(f"SQL file not found: {file_path}")

    cmd = [
        "psql",
        "-h", host,
        "-p", str(port),
        "-d", database,
        "-U", user,
        "--no-password",
        "-v", "ON_ERROR_STOP=1",
        "-f", str(file_path),
    ]
    logger.info("Executing SQL file: %s", file_path.name)
    result = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return result.stdout


def check_connection(
    host: str = "localhost",
    port: int = 4566,
    database: str = "dev",
    user: str = "root",
) -> bool:
    """Check if a RisingWave instance is reachable.

    Args:
        host: RisingWave frontend host.
        port: RisingWave frontend port.
        database: Target database name.
        user: Database user.

    Returns:
        True if the connection succeeds, False otherwise.
    """
    try:
        execute_sql("SELECT 1;", host=host, port=port, database=database, user=user)
        return True
    except (subprocess.CalledProcessError, FileNotFoundError):
        return False


def render_sql_template(
    template_path: Path,
    variables: Optional[dict] = None,
) -> str:
    """Read a SQL file and optionally substitute Jinja2 template variables.

    Args:
        template_path: Path to the SQL template file.
        variables: Dictionary of template variables to substitute.

    Returns:
        The rendered SQL string.
    """
    from jinja2 import Template

    template_path = Path(template_path)
    raw = template_path.read_text()
    if variables:
        template = Template(raw)
        return template.render(**variables)
    return raw
