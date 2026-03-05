"""
OIG Transfer — replaces oig_transfer shell script.

Transfers OIG output files to the OIG SFTP outbound directory:
  /opt/app/jail/sa-oig/outbound
"""

import logging
import os

from pyspark_migration.common.file_transfer import transfer_file
from pyspark_migration.config.settings import settings

logger = logging.getLogger(__name__)

OIG_RECIPIENTS = [
    "mariappan.muthiah@hhs.gov",
    "nathan.knight@hhs.gov",
    "karen.williams@hhs.gov",
    "marvin.simon@hhs.gov",
    "robin.cunningham@hhs.gov",
    "minh.tran@hhs.gov",
]


def transfer_oig(filename: str) -> None:
    """
    Transfer a CPM file for OIG.

    Replaces oig_transfer shell script.
    """
    local_path = os.path.join(settings.cpm_out_dir, filename)
    logger.info("Transferring OIG file: %s", local_path)
    transfer_file(
        local_path,
        agency="oig",
        recipients=OIG_RECIPIENTS,
    )
