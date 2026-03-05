"""
SFTP file distribution.

Replaces the shell transfer scripts in ``Transfer Scripts/`` that use
``/usr/bin/sftp sa-cdirect@m1csv301.hhs.gov`` to deliver files to agency
jail outbound directories.

Uses ``paramiko`` for SFTP operations.
"""

import logging
from pathlib import Path
from typing import Optional

import paramiko

from pyspark_migration.config.settings import settings
from pyspark_migration.common.notification import send_email

logger = logging.getLogger(__name__)

# Known agency outbound directories on the SFTP server
AGENCY_OUTBOUND_DIRS: dict[str, str] = {
    "nih":  "/opt/app/jail/sa-nihbiisu/outbound",
    "oig":  "/opt/app/jail/sa-oig/outbound",
    "fda":  "/opt/app/jail/sa-fdausr2/outbound",
    "cdc":  "/opt/app/jail/sa-cdcusr/outbound",
    "afps": "/opt/app/jail/sa-afps/outbound",
}


def _get_sftp_client(
    host: Optional[str] = None,
    username: Optional[str] = None,
    key_path: Optional[str] = None,
) -> tuple[paramiko.SSHClient, paramiko.SFTPClient]:
    """Open an SSH + SFTP session and return (ssh_client, sftp_client)."""
    host = host or settings.sftp_host
    username = username or settings.sftp_user
    key_path = key_path or settings.sftp_key_path

    ssh = paramiko.SSHClient()
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    connect_kwargs: dict = {"username": username}
    if key_path and Path(key_path).exists():
        connect_kwargs["key_filename"] = key_path
    # If no key file, paramiko will try the SSH agent / default keys.

    ssh.connect(host, **connect_kwargs)
    sftp = ssh.open_sftp()
    return ssh, sftp


def transfer_file(
    local_path: str,
    agency: str,
    remote_dir: Optional[str] = None,
    recipients: Optional[list[str]] = None,
) -> None:
    """
    Transfer a single file to the agency SFTP outbound directory.

    Parameters
    ----------
    local_path : str
        Absolute path to the file to upload.
    agency : str
        Agency key (``nih``, ``oig``, ``fda``, ``cdc``, ``afps``).
    remote_dir : str, optional
        Override the default remote directory.
    recipients : list[str], optional
        Override the default notification recipients.
    """
    local = Path(local_path)
    if not local.exists():
        msg = f"File not found: {local_path}"
        logger.error(msg)
        send_email(
            f"Aborting: File {local_path} not found!",
            msg,
            recipients=recipients,
        )
        raise FileNotFoundError(msg)

    dest_dir = remote_dir or AGENCY_OUTBOUND_DIRS.get(agency)
    if not dest_dir:
        raise ValueError(f"Unknown agency '{agency}' and no remote_dir supplied.")

    remote_path = f"{dest_dir}/{local.name}"

    ssh: Optional[paramiko.SSHClient] = None
    try:
        ssh, sftp = _get_sftp_client()
        logger.info(
            "Transferring %s -> %s:%s",
            local_path, settings.sftp_host, remote_path,
        )
        sftp.put(str(local), remote_path)
        sftp.close()
        logger.info("Transfer complete: %s", remote_path)

        send_email(
            f"File {local.name} transferred to {settings.sftp_host} successfully",
            (
                f"File: {local_path}\n"
                f"Destination: {settings.sftp_host}:{remote_path}\n"
            ),
            recipients=recipients,
        )
    except Exception:
        logger.exception("SFTP transfer failed for %s", local_path)
        raise
    finally:
        if ssh:
            ssh.close()


def transfer_files(
    local_paths: list[str],
    agency: str,
    remote_dir: Optional[str] = None,
    recipients: Optional[list[str]] = None,
) -> None:
    """Transfer multiple files to the same agency directory."""
    for path in local_paths:
        transfer_file(path, agency, remote_dir=remote_dir, recipients=recipients)
