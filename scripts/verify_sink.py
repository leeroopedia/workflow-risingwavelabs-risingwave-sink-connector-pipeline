#!/usr/bin/env python3
"""
Verify data delivery to a target system.

Runs target-specific checks to confirm that the sink connector has
successfully delivered data.

Usage:
    python scripts/verify_sink.py --target postgres --table bhv_target
    python scripts/verify_sink.py --target elasticsearch --index test
    python scripts/verify_sink.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.validation.checker import SinkChecker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--target",
        type=str,
        required=True,
        choices=["postgres", "elasticsearch", "redis", "clickhouse"],
        help="Target system to verify.",
    )
    parser.add_argument("--host", type=str, default="localhost", help="Target host.")
    parser.add_argument("--port", type=int, default=None, help="Target port.")
    parser.add_argument("--table", type=str, default="bhv_target", help="Table or index name.")
    parser.add_argument("--database", type=str, default="mydb", help="Database name.")
    parser.add_argument("--user", type=str, default=None, help="Username.")
    parser.add_argument("--password", type=str, default=None, help="Password.")
    parser.add_argument("--min-rows", type=int, default=1, help="Minimum expected row count.")

    args = parser.parse_args()
    checker = SinkChecker()

    defaults = {
        "postgres": {"port": 5432, "user": "myuser", "password": "123456"},
        "elasticsearch": {"port": 9200, "user": "elastic", "password": "risingwave"},
        "redis": {"port": 6379},
        "clickhouse": {"port": 8123, "user": "default", "password": "default"},
    }
    d = defaults[args.target]

    passed = False
    if args.target == "postgres":
        passed = checker.check_postgres(
            host=args.host,
            port=args.port or d["port"],
            database=args.database,
            user=args.user or d["user"],
            password=args.password or d["password"],
            table=args.table,
            min_rows=args.min_rows,
        )
    elif args.target == "elasticsearch":
        passed = checker.check_elasticsearch(
            url=f"http://{args.host}:{args.port or d['port']}",
            index=args.table,
            username=args.user or d["user"],
            password=args.password or d["password"],
            min_rows=args.min_rows,
        )
    elif args.target == "redis":
        passed = checker.check_redis(
            host=args.host,
            port=args.port or d["port"],
            min_keys=args.min_rows,
        )
    elif args.target == "clickhouse":
        passed = checker.check_clickhouse(
            host=args.host,
            port=args.port or d["port"],
            database=args.database,
            table=args.table,
            user=args.user or d["user"],
            password=args.password or d["password"],
            min_rows=args.min_rows,
        )

    if not passed:
        logger.error("Verification FAILED for %s", args.target)
        sys.exit(1)

    logger.info("Verification PASSED for %s", args.target)


if __name__ == "__main__":
    main()
