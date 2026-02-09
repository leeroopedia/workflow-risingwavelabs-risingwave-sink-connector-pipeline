"""
Data delivery verification tools.

Provides checkers for each supported target system to verify that
streaming data has been delivered correctly by the sink connector.
"""

import json
import logging
import subprocess
from typing import Optional

logger = logging.getLogger(__name__)


class SinkChecker:
    """Verify data delivery to various target systems.

    Each check method queries the target system and asserts that at
    least the expected number of rows have been delivered.

    Example:
        checker = SinkChecker()
        checker.check_postgres(
            host="localhost", port=5432,
            database="mydb", user="myuser",
            table="target_count",
            min_rows=1,
        )
    """

    @staticmethod
    def check_postgres(
        host: str = "localhost",
        port: int = 5432,
        database: str = "mydb",
        user: str = "myuser",
        password: str = "123456",
        table: str = "target_table",
        min_rows: int = 1,
    ) -> bool:
        """Verify rows exist in a PostgreSQL target table.

        Args:
            host: PostgreSQL host.
            port: PostgreSQL port.
            database: Target database.
            user: Database user.
            password: Database password.
            table: Table name to check.
            min_rows: Minimum expected row count.

        Returns:
            True if the table has at least min_rows rows.
        """
        env = {"PGPASSWORD": password}
        cmd = [
            "psql", "-h", host, "-p", str(port),
            "-U", user, database,
            "-t", "-A",
            "-c", f"SELECT COUNT(*) FROM {table};",
        ]
        result = subprocess.run(cmd, capture_output=True, text=True, env=env)
        if result.returncode != 0:
            logger.error("PostgreSQL check failed: %s", result.stderr)
            return False

        count = int(result.stdout.strip())
        passed = count >= min_rows
        logger.info(
            "PostgreSQL %s: %d rows (min %d) - %s",
            table, count, min_rows, "PASS" if passed else "FAIL",
        )
        return passed

    @staticmethod
    def check_elasticsearch(
        url: str = "http://localhost:9200",
        index: str = "test",
        username: str = "elastic",
        password: str = "risingwave",
        min_rows: int = 1,
    ) -> bool:
        """Verify documents exist in an Elasticsearch index.

        Args:
            url: Elasticsearch base URL.
            index: Index name to check.
            username: HTTP basic auth username.
            password: HTTP basic auth password.
            min_rows: Minimum expected document count.

        Returns:
            True if the index has at least min_rows documents.
        """
        import requests

        resp = requests.get(
            f"{url}/{index}/_count",
            auth=(username, password),
            timeout=10,
        )
        if resp.status_code != 200:
            logger.error("Elasticsearch check failed: %s", resp.text)
            return False

        count = resp.json().get("count", 0)
        passed = count >= min_rows
        logger.info(
            "Elasticsearch %s: %d docs (min %d) - %s",
            index, count, min_rows, "PASS" if passed else "FAIL",
        )
        return passed

    @staticmethod
    def check_redis(
        host: str = "localhost",
        port: int = 6379,
        min_keys: int = 1,
    ) -> bool:
        """Verify keys exist in a Redis instance.

        Args:
            host: Redis host.
            port: Redis port.
            min_keys: Minimum expected key count.

        Returns:
            True if Redis has at least min_keys keys.
        """
        cmd = ["redis-cli", "-h", host, "-p", str(port), "DBSIZE"]
        result = subprocess.run(cmd, capture_output=True, text=True)
        if result.returncode != 0:
            logger.error("Redis check failed: %s", result.stderr)
            return False

        # Output format: "(integer) 42"
        parts = result.stdout.strip().split()
        count = int(parts[-1]) if parts else 0
        passed = count >= min_keys
        logger.info(
            "Redis: %d keys (min %d) - %s",
            count, min_keys, "PASS" if passed else "FAIL",
        )
        return passed

    @staticmethod
    def check_clickhouse(
        host: str = "localhost",
        port: int = 8123,
        database: str = "default",
        table: str = "target_table",
        user: str = "default",
        password: str = "default",
        min_rows: int = 1,
    ) -> bool:
        """Verify rows exist in a ClickHouse target table.

        Args:
            host: ClickHouse HTTP API host.
            port: ClickHouse HTTP API port.
            database: Target database.
            table: Table name to check.
            user: ClickHouse user.
            password: ClickHouse password.
            min_rows: Minimum expected row count.

        Returns:
            True if the table has at least min_rows rows.
        """
        import requests

        query = f"SELECT count() FROM {database}.{table}"
        resp = requests.get(
            f"http://{host}:{port}/",
            params={"query": query, "user": user, "password": password},
            timeout=10,
        )
        if resp.status_code != 200:
            logger.error("ClickHouse check failed: %s", resp.text)
            return False

        count = int(resp.text.strip())
        passed = count >= min_rows
        logger.info(
            "ClickHouse %s.%s: %d rows (min %d) - %s",
            database, table, count, min_rows, "PASS" if passed else "FAIL",
        )
        return passed
