#!/usr/bin/env python3
"""
Run the RisingWave Sink Connector Pipeline.

Executes the full six-step workflow: deploy infrastructure, prepare
the target system, create streaming sources, define materialized views,
create sink connectors, and verify data delivery.

Usage:
    python scripts/run_pipeline.py --config config/pipeline_config.yaml
    python scripts/run_pipeline.py --config config/pipeline_config.yaml --connector postgres
    python scripts/run_pipeline.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

# Add project root to path so src/ is importable
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.pipeline.executor import PipelineExecutor
from src.connectors.registry import SINK_CONNECTORS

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
        "--config",
        type=Path,
        default=Path("config/pipeline_config.yaml"),
        help="Path to the pipeline configuration YAML file.",
    )
    parser.add_argument(
        "--compose-file",
        type=Path,
        default=None,
        help="Path to a Docker Compose file for deployment. "
             "If omitted, assumes services are already running.",
    )
    parser.add_argument(
        "--sql-dir",
        type=Path,
        default=Path("sql"),
        help="Directory containing SQL subdirectories (sources/, "
             "materialized_views/, sinks/).",
    )
    parser.add_argument(
        "--connector",
        type=str,
        default=None,
        choices=sorted(SINK_CONNECTORS.keys()),
        help="Generate sink SQL from a named connector configuration "
             "instead of using a SQL file.",
    )
    parser.add_argument(
        "--skip-deploy",
        action="store_true",
        help="Skip the deployment step (services already running).",
    )
    parser.add_argument(
        "--teardown",
        action="store_true",
        help="Tear down Docker services after the pipeline completes.",
    )
    args = parser.parse_args()

    executor = PipelineExecutor(
        config_path=args.config,
        compose_file=args.compose_file,
        sql_dir=args.sql_dir,
    )

    try:
        if args.skip_deploy:
            logger.info("Skipping deployment step")
        else:
            executor.step_deploy()

        executor.step_prepare_target()
        executor.step_create_source()
        executor.step_create_materialized_views()
        executor.step_create_sink(connector_config=None if not args.connector else
                                   __import__("src.connectors.registry", fromlist=["get_connector_config"]).get_connector_config(args.connector))
        success = executor.step_verify()

        if not success:
            logger.error("Pipeline verification failed")
            sys.exit(1)

        logger.info("Pipeline completed successfully")
    except Exception:
        logger.exception("Pipeline failed with an error")
        sys.exit(1)
    finally:
        if args.teardown:
            executor.teardown()


if __name__ == "__main__":
    main()
