"""
EHRP2BIIS Preload — replaces the ehrp2biis_preload shell script.

Executes the step01 SQL script against Oracle, logs results,
checks for errors, and sends notifications.
"""

import logging
import os
from datetime import datetime

from pyspark_migration.config.db_connections import get_secondary_connection
from pyspark_migration.config.settings import settings
from pyspark_migration.common.error_handler import check_log_for_errors
from pyspark_migration.common.notification import notify_failure, notify_success

logger = logging.getLogger(__name__)


def run_preload(
    sql_script_path: str = None,
) -> bool:
    """
    Execute the EHRP2BIIS preload SQL script.

    Mirrors the shell script logic:
      1. Connect with secondary credentials (loin2/ps2).
      2. Execute step01 SQL script.
      3. Check log for errors.
      4. Send success/failure notification.

    Parameters
    ----------
    sql_script_path : str, optional
        Path to the step01 SQL script.  Defaults to
        ``{ehrp2biis_dir}/step01.sql``.

    Returns
    -------
    bool
        ``True`` if the script completed without errors.
    """
    conn = get_secondary_connection()

    if sql_script_path is None:
        sql_script_path = os.path.join(settings.ehrp2biis_dir, "step01.sql")

    log_path = settings.log_file_path("ehrp2biis_preload")
    logger.info("Running EHRP2BIIS preload: %s", sql_script_path)
    logger.info("Log file: %s", log_path)

    # Ensure log directory exists
    os.makedirs(os.path.dirname(log_path), exist_ok=True)

    success = False
    try:
        # Execute the SQL script
        conn.execute_script(sql_script_path)

        # Write success marker to log
        with open(log_path, "a", encoding="utf-8") as fh:
            fh.write(f"SQL Script Ran Successfully at {datetime.now()}\n")

        # Check for errors in log
        if check_log_for_errors(log_path):
            logger.error("Errors found in preload log file.")
            notify_failure("EHRP2BIIS Preload script")
        else:
            logger.info("EHRP2BIIS preload completed successfully.")
            notify_success("EHRP2BIIS Preload script", log_path=log_path)
            success = True

    except Exception as exc:
        logger.exception("EHRP2BIIS preload failed with exception.")
        # Write error to log
        with open(log_path, "a", encoding="utf-8") as fh:
            fh.write(f"ERROR: {exc}\n")
        notify_failure("EHRP2BIIS Preload script", error_detail=str(exc))

    return success
