#!/usr/bin/env python3
"""
Generate CREATE SINK SQL for any supported connector.

Prints the SQL statement to stdout so it can be piped to psql or
saved to a file.

Usage:
    python scripts/generate_sink_sql.py --connector postgres --sink-name my_sink --source bhv_mv
    python scripts/generate_sink_sql.py --connector elasticsearch --index events
    python scripts/generate_sink_sql.py --help
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.connectors.registry import SINK_CONNECTORS, get_connector_config


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--connector",
        type=str,
        required=True,
        choices=sorted(SINK_CONNECTORS.keys()),
        help="Target connector type.",
    )
    parser.add_argument(
        "--sink-name",
        type=str,
        default="pipeline_sink",
        help="Name for the sink (default: pipeline_sink).",
    )
    parser.add_argument(
        "--source",
        type=str,
        default="bhv_mv",
        help="Source materialized view or table name (default: bhv_mv).",
    )

    # Allow arbitrary key=value overrides for connector properties
    parser.add_argument(
        "--set",
        nargs="*",
        metavar="KEY=VALUE",
        default=[],
        help="Override connector config parameters (e.g., --set table_name=orders primary_key=order_id).",
    )
    args = parser.parse_args()

    overrides = {}
    for kv in args.set:
        if "=" not in kv:
            parser.error(f"Invalid --set format: {kv!r}. Use KEY=VALUE.")
        key, value = kv.split("=", 1)
        overrides[key] = value

    config = get_connector_config(args.connector, **overrides)
    sql = config.build_create_sink_sql(args.sink_name, args.source)
    print(sql)


if __name__ == "__main__":
    main()
