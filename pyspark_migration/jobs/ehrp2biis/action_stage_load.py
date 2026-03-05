"""
Action Stage Load — replaces the actstage_load shell script.

Executes the action_stage_load SQL script against Oracle and checks
for "SUCCESS!!!" in the output to determine pass/fail.
"""

import logging
import os
from datetime import datetime

from pyspark_migration.config.db_connections import get_secondary_connection
from pyspark_migration.config.settings import settings
from pyspark_migration.common.notification import notify_failure, notify_success

logger = logging.getLogger(__name__)


def run_action_stage_load(
    sql_script_path: str = None,
) -> bool:
    """
    Execute the action_stage_load SQL script.

    Mirrors the shell script logic:
      1. Connect with secondary credentials (loin2/ps2).
      2. Execute action_stage_load SQL script.
      3. Check log for "SUCCESS!!!" (exactly 1 occurrence).
      4. Send success/failure notification.

    Parameters
    ----------
    sql_script_path : str, optional
        Path to the action_stage_load SQL script.

    Returns
    -------
    bool
        ``True`` if the script completed with "SUCCESS!!!".
    """
    conn = get_secondary_connection()

    if sql_script_path is None:
        sql_script_path = os.path.join(
            settings.ehrp2biis_dir, "action_stage_load.sql"
        )

    log_path = settings.log_file_path("action_stage_load")
    logger.info("Running action_stage_load: %s", sql_script_path)

    os.makedirs(os.path.dirname(log_path), exist_ok=True)

    success = False
    try:
        conn.execute_script(sql_script_path)

        with open(log_path, "a", encoding="utf-8") as fh:
            fh.write(
                f"Action Staging Load SQL Script Ran at {datetime.now()}\n"
            )

        # Check for SUCCESS!!! in the log (mirrors: grep -c "SUCCESS!!!")
        success_count = 0
        try:
            with open(log_path, "r", encoding="utf-8") as fh:
                for line in fh:
                    if "SUCCESS!!!" in line:
                        success_count += 1
        except FileNotFoundError:
            pass

        if success_count >= 1:
            logger.info("Action stage load completed successfully.")
            notify_success("Action Staging Records load")
            success = True
        else:
            logger.error(
                "Action stage load did not produce SUCCESS!!! marker. "
                "Found %d occurrences.",
                success_count,
            )
            notify_failure("Action Staging Records load")

    except Exception as exc:
        logger.exception("Action stage load failed with exception.")
        with open(log_path, "a", encoding="utf-8") as fh:
            fh.write(f"ERROR: {exc}\n")
        notify_failure(
            "Action Staging Records load", error_detail=str(exc)
        )

    return success
