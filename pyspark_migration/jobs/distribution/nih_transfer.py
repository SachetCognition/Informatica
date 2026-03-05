"""
NIH Transfer — replaces nih_cpm_transfer, nih_les_transfer, nih_transfer_les.

Transfers NIH CPM and LES output files to the NIH SFTP outbound directory:
  /opt/app/jail/sa-nihbiisu/outbound
"""

import logging
from typing import Optional

from pyspark_migration.common.file_transfer import transfer_file, transfer_files
from pyspark_migration.config.settings import settings

logger = logging.getLogger(__name__)

# NIH-specific notification recipients
NIH_RECIPIENTS = [
    "mariappan.muthiah@hhs.gov",
    "nathan.knight@hhs.gov",
    "karen.williams@hhs.gov",
    "marvin.simon@hhs.gov",
    "robin.cunningham@hhs.gov",
    "minh.tran@hhs.gov",
]


def transfer_nih_cpm(filename: str) -> None:
    """
    Transfer a CPM file for NIH.

    Replaces nih_cpm_transfer shell script.
    """
    import os
    local_path = os.path.join(settings.cpm_out_dir, filename)
    logger.info("Transferring NIH CPM file: %s", local_path)
    transfer_file(
        local_path,
        agency="nih",
        recipients=NIH_RECIPIENTS,
    )


def transfer_nih_les(filename: str) -> None:
    """
    Transfer a LES file for NIH.

    Replaces nih_les_transfer and nih_transfer_les shell scripts.
    """
    import os
    local_path = os.path.join(settings.les_out_dir, filename)
    logger.info("Transferring NIH LES file: %s", local_path)
    transfer_file(
        local_path,
        agency="nih",
        recipients=NIH_RECIPIENTS,
    )


def transfer_all_nih_files(
    cpm_files: Optional[list[str]] = None,
    les_files: Optional[list[str]] = None,
) -> None:
    """Transfer all NIH CPM and LES files."""
    import os

    if cpm_files:
        cpm_paths = [os.path.join(settings.cpm_out_dir, f) for f in cpm_files]
        transfer_files(cpm_paths, agency="nih", recipients=NIH_RECIPIENTS)

    if les_files:
        les_paths = [os.path.join(settings.les_out_dir, f) for f in les_files]
        transfer_files(les_paths, agency="nih", recipients=NIH_RECIPIENTS)
