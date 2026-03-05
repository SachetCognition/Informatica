"""
AFPS Transfer — replaces afps_transfer shell script.

Transfers AFPS output files to the AFPS SFTP outbound directory:
  /opt/app/jail/sa-afps/outbound
"""

import logging
import os

from pyspark_migration.common.file_transfer import transfer_file
from pyspark_migration.config.settings import settings

logger = logging.getLogger(__name__)

AFPS_RECIPIENTS = [
    "mariappan.muthiah@hhs.gov",
    "nathan.knight@hhs.gov",
    "karen.williams@hhs.gov",
    "marvin.simon@hhs.gov",
    "robin.cunningham@hhs.gov",
    "minh.tran@hhs.gov",
]


def transfer_afps(filename: str) -> None:
    """
    Transfer a file for AFPS.

    Replaces afps_transfer shell script.
    """
    local_path = os.path.join(settings.cpm_out_dir, filename)
    logger.info("Transferring AFPS file: %s", local_path)
    transfer_file(
        local_path,
        agency="afps",
        recipients=AFPS_RECIPIENTS,
    )
