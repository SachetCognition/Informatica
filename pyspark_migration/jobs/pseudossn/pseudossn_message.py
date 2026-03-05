"""
Pseudossn message / record count output — replaces the message and
record-count mappings in the Pseudossn workflow.

Generates:
  * PSEUDOSSN_MESSAGE_FILE  — email subject + body
  * PAY_PERIOD_DATE_FILE    — current pay period dates
  * PSEUDO_HDR_DATE_FILE    — header date and record count
"""

import logging
import os
from typing import Optional

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pyspark_migration.config.db_connections import OracleConnection
from pyspark_migration.config.pay_period import format_pp_num
from pyspark_migration.config.settings import settings
from pyspark_migration.common.notification import send_email

logger = logging.getLogger(__name__)


def generate_pseudossn_message(
    spark: SparkSession,
    conn: OracleConnection,
    record_counts: dict,
    output_dir: Optional[str] = None,
) -> None:
    """
    Generate Pseudossn notification files and send email.

    Parameters
    ----------
    record_counts : dict
        Output from ``load_pseudossn_from_sda`` with keys:
        total, headers, trailers, details, good, errors.
    output_dir : str, optional
        Directory to write flat files.  Defaults to ``settings.pseudossn_dir``.
    """
    output_dir = output_dir or settings.pseudossn_dir
    os.makedirs(output_dir, exist_ok=True)

    # Fetch current pay period
    pp_df = conn.read_query(
        spark,
        "SELECT PP_NUM, PP_END_YEAR, PP_START_DTE, PP_END_DTE "
        "FROM HISTDBA.PAY_PERIOD WHERE CURR_PP_FLAG = 'Y'",
    )
    pp_rows = pp_df.collect()
    if not pp_rows:
        logger.error("No current pay period — cannot generate message.")
        return

    pp = pp_rows[0].asDict()
    pp_num_str = format_pp_num(pp["PP_NUM"])

    # --- PSEUDOSSN_MESSAGE_FILE ---
    subject = (
        f"{settings.env_label}Pseudossn Load Completed — "
        f"PP {pp['PP_END_YEAR']}-{pp_num_str}"
    )
    body_lines = [
        f"Pseudossn load completed for Pay Period {pp['PP_END_YEAR']}-{pp_num_str}",
        "",
        f"Total records read:    {record_counts.get('total', 0)}",
        f"Header records:        {record_counts.get('headers', 0)}",
        f"Trailer records:       {record_counts.get('trailers', 0)}",
        f"Detail records:        {record_counts.get('details', 0)}",
        f"Good records loaded:   {record_counts.get('good', 0)}",
        f"Error records:         {record_counts.get('errors', 0)}",
    ]
    body = "\n".join(body_lines)

    msg_path = os.path.join(output_dir, "PSEUDOSSN_MESSAGE_FILE.txt")
    with open(msg_path, "w", encoding="utf-8") as fh:
        fh.write(f"SUBJECT: {subject}\n")
        fh.write(f"MESSAGE:\n{body}\n")
    logger.info("Wrote %s", msg_path)

    # --- PAY_PERIOD_DATE_FILE ---
    pp_date_path = os.path.join(output_dir, "PAY_PERIOD_DATE_FILE.txt")
    start = pp["PP_START_DTE"]
    end = pp["PP_END_DTE"]
    with open(pp_date_path, "w", encoding="utf-8") as fh:
        fh.write(
            f"{pp['PP_NUM']}|{pp['PP_END_YEAR']}|"
            f"{start.strftime('%m/%d/%Y') if start else ''}|"
            f"{end.strftime('%m/%d/%Y') if end else ''}\n"
        )
    logger.info("Wrote %s", pp_date_path)

    # --- PSEUDO_HDR_DATE_FILE ---
    hdr_path = os.path.join(output_dir, "PSEUDO_HDR_DATE_FILE.txt")
    with open(hdr_path, "w", encoding="utf-8") as fh:
        fh.write(f"HEADER_DATE|{record_counts.get('total', 0)}\n")
    logger.info("Wrote %s", hdr_path)

    # Send email notification
    send_email(subject, body)
    logger.info("Pseudossn message sent: %s", subject)
