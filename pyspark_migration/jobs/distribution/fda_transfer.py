"""
FDA Transfer — replaces fda_transfer shell script.

Transfers FDA output files to the FDA SFTP outbound directory:
  /opt/app/jail/sa-fdausr2/outbound
"""

import logging
import os

from pyspark_migration.common.file_transfer import transfer_file
from pyspark_migration.config.settings import settings

logger = logging.getLogger(__name__)

FDA_RECIPIENTS = [
    "mariappan.muthiah@hhs.gov",
    "nathan.knight@hhs.gov",
    "karen.williams@hhs.gov",
    "marvin.simon@hhs.gov",
    "robin.cunningham@hhs.gov",
    "minh.tran@hhs.gov",
]


def transfer_fda(filename: str) -> None:
    """
    Transfer a file for FDA.

    Replaces fda_transfer shell script.
    """
    local_path = os.path.join(settings.cpm_out_dir, filename)
    logger.info("Transferring FDA file: %s", local_path)
    transfer_file(
        local_path,
        agency="fda",
        recipients=FDA_RECIPIENTS,
    )
