"""
Email notifications.

Replaces ``mailx`` calls from the Informatica shell scripts, e.g.::

    mailx -s "EHRP2BIIS Preload script completed successfully" $p_mailid
    /usr/bin/uuencode $logfile ehrp2biis_prerun_rpt.txt |
        mailx -s "..." $p_mailid
"""

import logging
import smtplib
from email.mime.application import MIMEApplication
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path
from typing import Optional, Sequence

from pyspark_migration.config.settings import settings

logger = logging.getLogger(__name__)


def send_email(
    subject: str,
    body: str,
    recipients: Optional[Sequence[str]] = None,
    attachments: Optional[Sequence[str]] = None,
    mail_from: Optional[str] = None,
) -> None:
    """
    Send a plain-text email, optionally with file attachments.

    Parameters
    ----------
    subject : str
        Email subject line.
    body : str
        Plain-text body.
    recipients : sequence of str, optional
        Email addresses. Falls back to ``settings.default_mail_recipients``.
    attachments : sequence of str, optional
        Absolute paths to files to attach.
    mail_from : str, optional
        Sender address. Falls back to ``settings.mail_from``.
    """
    recipients = list(recipients or settings.default_mail_recipients)
    sender = mail_from or settings.mail_from

    msg = MIMEMultipart()
    msg["From"] = sender
    msg["To"] = ", ".join(recipients)
    msg["Subject"] = subject

    msg.attach(MIMEText(body, "plain"))

    for path_str in attachments or []:
        path = Path(path_str)
        if not path.exists():
            logger.warning("Attachment not found, skipping: %s", path)
            continue
        with open(path, "rb") as fh:
            part = MIMEApplication(fh.read(), Name=path.name)
        part["Content-Disposition"] = f'attachment; filename="{path.name}"'
        msg.attach(part)

    try:
        with smtplib.SMTP(settings.smtp_host, settings.smtp_port) as smtp:
            smtp.sendmail(sender, recipients, msg.as_string())
        logger.info("Email sent: %s -> %s", subject, recipients)
    except Exception:
        logger.exception("Failed to send email: %s", subject)
        raise


def notify_success(process_name: str, log_path: Optional[str] = None) -> None:
    """Send a success notification, optionally attaching the log file."""
    subject = f"{settings.env_label}{process_name} completed successfully"
    body = f"{process_name} completed successfully."
    attachments = [log_path] if log_path else None
    send_email(subject, body, attachments=attachments)


def notify_failure(process_name: str, error_detail: str = "") -> None:
    """Send a failure notification."""
    subject = f"{settings.env_label}{process_name} did not complete successfully"
    body = f"{process_name} failed.\n\n{error_detail}" if error_detail else (
        f"{process_name} did not complete successfully."
    )
    send_email(subject, body)
