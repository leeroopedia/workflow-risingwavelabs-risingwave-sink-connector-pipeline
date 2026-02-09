"""
Pipeline executor for the sink connector workflow.

Orchestrates the six-step pipeline: deploy, prepare target, create source,
define materialized views, create sink, and verify delivery.
"""

import logging
import subprocess
import time
from pathlib import Path
from typing import Optional

import yaml

from src.connectors.base import SinkConnectorConfig
from src.connectors.registry import get_connector_config
from src.utils.docker import compose_up, compose_down
from src.utils.sql import execute_sql, execute_sql_file, check_connection

logger = logging.getLogger(__name__)


class PipelineExecutor:
    """Runs the end-to-end sink connector pipeline.

    The pipeline follows six sequential steps matching RisingWave's
    integration test pattern:

    1. Deploy RisingWave and the target system (via Docker Compose)
    2. Prepare the target system (run DDL scripts)
    3. Create streaming sources in RisingWave
    4. Define materialized views for transformation
    5. Create the sink connector
    6. Verify data delivery to the target

    Args:
        config_path: Path to the pipeline YAML configuration file.
        compose_file: Path to the Docker Compose file for deployment.
        sql_dir: Directory containing the SQL files for each step.
    """

    def __init__(
        self,
        config_path: Path,
        compose_file: Optional[Path] = None,
        sql_dir: Optional[Path] = None,
    ):
        self.config_path = Path(config_path)
        with open(self.config_path) as f:
            self.config = yaml.safe_load(f)

        rw = self.config["risingwave"]
        self.rw_host = rw["host"]
        self.rw_port = rw["port"]
        self.rw_database = rw["database"]
        self.rw_user = rw["user"]

        self.compose_file = Path(compose_file) if compose_file else None
        self.sql_dir = Path(sql_dir) if sql_dir else None

        pipeline_cfg = self.config.get("pipeline", {})
        self.startup_wait = pipeline_cfg.get("service_startup_wait", 40)
        self.step_interval = pipeline_cfg.get("step_interval", 10)
        self.sink_decouple = pipeline_cfg.get("sink_decouple", False)

    def _exec_sql(self, sql: str) -> str:
        """Execute SQL against the configured RisingWave instance."""
        return execute_sql(
            sql,
            host=self.rw_host,
            port=self.rw_port,
            database=self.rw_database,
            user=self.rw_user,
        )

    def _exec_sql_file(self, path: Path) -> str:
        """Execute a SQL file against the configured RisingWave instance."""
        return execute_sql_file(
            path,
            host=self.rw_host,
            port=self.rw_port,
            database=self.rw_database,
            user=self.rw_user,
        )

    def _wait_between_steps(self) -> None:
        """Pause between pipeline steps to allow data propagation."""
        if self.step_interval > 0:
            logger.info("Waiting %d seconds between steps...", self.step_interval)
            time.sleep(self.step_interval)

    # ------------------------------------------------------------------
    # Step 1: Deploy
    # ------------------------------------------------------------------
    def step_deploy(self) -> None:
        """Step 1: Deploy RisingWave and the target system.

        Starts Docker Compose services and waits for them to become
        healthy. If no compose file is configured, this step is skipped
        (assumes services are already running).
        """
        logger.info("=== Step 1: Deploy RisingWave and Target System ===")
        if self.compose_file:
            compose_up(
                self.compose_file,
                detach=True,
                build=False,
                wait_seconds=self.startup_wait,
            )
        else:
            logger.info("No compose file specified; assuming services are running")

        if not check_connection(self.rw_host, self.rw_port, self.rw_database, self.rw_user):
            raise ConnectionError(
                f"Cannot connect to RisingWave at {self.rw_host}:{self.rw_port}"
            )
        logger.info("RisingWave is reachable at %s:%d", self.rw_host, self.rw_port)

    # ------------------------------------------------------------------
    # Step 2: Prepare target
    # ------------------------------------------------------------------
    def step_prepare_target(self, prepare_script: Optional[Path] = None) -> None:
        """Step 2: Prepare the target system.

        Runs a shell script (prepare.sh) that creates tables, indices,
        or other structures in the downstream target system.

        Args:
            prepare_script: Path to the preparation script. Falls back
                to sql_dir/prepare.sh.
        """
        logger.info("=== Step 2: Prepare Target System ===")
        if prepare_script is None and self.sql_dir:
            prepare_script = self.sql_dir / "prepare.sh"

        if prepare_script and Path(prepare_script).exists():
            logger.info("Running preparation script: %s", prepare_script)
            subprocess.run(
                ["bash", str(prepare_script)],
                check=True,
                cwd=Path(prepare_script).parent,
            )
        else:
            logger.info("No preparation script found; skipping target preparation")

    # ------------------------------------------------------------------
    # Step 3: Create source
    # ------------------------------------------------------------------
    def step_create_source(self, source_sql: Optional[Path] = None) -> None:
        """Step 3: Create streaming sources in RisingWave.

        Executes the create_source.sql file to register source connectors
        (Kafka, datagen, etc.) in RisingWave.

        Args:
            source_sql: Path to the SQL file. Falls back to
                sql_dir/sources/create_source.sql.
        """
        logger.info("=== Step 3: Create Streaming Source ===")
        if source_sql is None and self.sql_dir:
            source_sql = self.sql_dir / "sources" / "create_source.sql"

        if source_sql and Path(source_sql).exists():
            self._exec_sql_file(source_sql)
            logger.info("Streaming source(s) created")
        else:
            logger.warning("No source SQL file found at %s", source_sql)
        self._wait_between_steps()

    # ------------------------------------------------------------------
    # Step 4: Materialized views
    # ------------------------------------------------------------------
    def step_create_materialized_views(
        self, mv_sql: Optional[Path] = None
    ) -> None:
        """Step 4: Define materialized views for transformation.

        Executes the create_mv.sql file to build transformation logic
        on top of the streaming sources.

        Args:
            mv_sql: Path to the SQL file. Falls back to
                sql_dir/materialized_views/create_mv.sql.
        """
        logger.info("=== Step 4: Define Materialized Views ===")
        if mv_sql is None and self.sql_dir:
            mv_sql = self.sql_dir / "materialized_views" / "create_mv.sql"

        if mv_sql and Path(mv_sql).exists():
            self._exec_sql_file(mv_sql)
            logger.info("Materialized view(s) created")
        else:
            logger.warning("No materialized view SQL file found at %s", mv_sql)
        self._wait_between_steps()

    # ------------------------------------------------------------------
    # Step 5: Create sink
    # ------------------------------------------------------------------
    def step_create_sink(
        self,
        sink_sql: Optional[Path] = None,
        connector_config: Optional[SinkConnectorConfig] = None,
        sink_name: str = "pipeline_sink",
        source_name: str = "bhv_mv",
    ) -> None:
        """Step 5: Create the sink connector.

        Either executes a SQL file containing CREATE SINK statements, or
        generates the SQL from a SinkConnectorConfig.

        Args:
            sink_sql: Path to a SQL file with CREATE SINK statements.
            connector_config: Programmatic sink configuration (used if
                sink_sql is not provided).
            sink_name: Name for the generated sink.
            source_name: Source materialized view / table name.
        """
        logger.info("=== Step 5: Create Sink Connector ===")

        if not self.sink_decouple:
            self._exec_sql("SET sink_decouple = false;")

        if sink_sql and Path(sink_sql).exists():
            self._exec_sql_file(sink_sql)
        elif connector_config:
            sql = connector_config.build_create_sink_sql(sink_name, source_name)
            logger.info("Generated sink SQL:\n%s", sql)
            self._exec_sql(sql)
        elif self.sql_dir:
            default_path = self.sql_dir / "sinks" / "create_sink.sql"
            if default_path.exists():
                self._exec_sql_file(default_path)
            else:
                logger.warning("No sink SQL file found at %s", default_path)
                return

        logger.info("Sink connector created")
        self._wait_between_steps()

    # ------------------------------------------------------------------
    # Step 6: Verify
    # ------------------------------------------------------------------
    def step_verify(self, check_script: Optional[Path] = None) -> bool:
        """Step 6: Verify data delivery to the target system.

        Runs a verification script that queries the target system and
        checks that data has been delivered correctly.

        Args:
            check_script: Path to the verification script. Falls back to
                sql_dir/sink_check.py.

        Returns:
            True if verification passes, False otherwise.
        """
        logger.info("=== Step 6: Verify Data Delivery ===")
        if check_script is None and self.sql_dir:
            check_script = self.sql_dir / "sink_check.py"

        if check_script and Path(check_script).exists():
            try:
                subprocess.run(
                    ["python3", str(check_script)],
                    check=True,
                    cwd=Path(check_script).parent,
                )
                logger.info("Verification PASSED")
                return True
            except subprocess.CalledProcessError:
                logger.error("Verification FAILED")
                return False
        else:
            logger.warning("No verification script found; skipping")
            return True

    # ------------------------------------------------------------------
    # Full pipeline
    # ------------------------------------------------------------------
    def run(
        self,
        connector_name: Optional[str] = None,
        connector_kwargs: Optional[dict] = None,
        **step_overrides,
    ) -> bool:
        """Execute the complete six-step pipeline.

        Args:
            connector_name: If provided, build the sink config from the
                connector registry instead of using a SQL file.
            connector_kwargs: Keyword arguments for the connector config
                builder.
            **step_overrides: Override paths for individual steps. Supported
                keys: prepare_script, source_sql, mv_sql, sink_sql,
                check_script.

        Returns:
            True if the pipeline succeeds including verification.
        """
        logger.info("Starting Sink Connector Pipeline")

        connector_config = None
        if connector_name:
            connector_config = get_connector_config(
                connector_name, **(connector_kwargs or {})
            )

        self.step_deploy()
        self.step_prepare_target(step_overrides.get("prepare_script"))
        self.step_create_source(step_overrides.get("source_sql"))
        self.step_create_materialized_views(step_overrides.get("mv_sql"))
        self.step_create_sink(
            sink_sql=step_overrides.get("sink_sql"),
            connector_config=connector_config,
        )
        result = self.step_verify(step_overrides.get("check_script"))

        if result:
            logger.info("Pipeline completed successfully")
        else:
            logger.error("Pipeline completed with verification failures")

        return result

    def teardown(self) -> None:
        """Stop all services started by the pipeline."""
        if self.compose_file:
            compose_down(self.compose_file)
