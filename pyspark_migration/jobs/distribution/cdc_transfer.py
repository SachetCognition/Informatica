"""
CDC Transfer — replaces cdc_transfer shell script.

Transfers CDC output files to the CDC SFTP outbound directory:
  /opt/app/jail/sa-cdcusr/outbound
"""

import logging
import os

from pyspark_migration.common.file_transfer import transfer_file
from pyspark_migration.config.settings import settings

logger = logging.getLogger(__name__)

CDC_RECIPIENTS = [
    "mariappan.muthiah@hhs.gov",
    "nathan.knight@hhs.gov",
    "karen.williams@hhs.gov",
    "marvin.simon@hhs.gov",
    "robin.cunningham@hhs.gov",
    "minh.tran@hhs.gov",
]


def transfer_cdc(filename: str) -> None:
    """
    Transfer a file for CDC.

    Replaces cdc_transfer shell script.
    """
    local_path = os.path.join(settings.cpm_out_dir, filename)
    logger.info("Transferring CDC file: %s", local_path)
    transfer_file(
        local_path,
        agency="cdc",
        recipients=CDC_RECIPIENTS,
    )
