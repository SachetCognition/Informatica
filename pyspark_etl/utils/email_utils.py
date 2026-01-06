"""
Email notification utilities for ETL jobs.

This module provides email notification functionality for sending
job completion, error, and status notifications.
"""

import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from typing import Optional, List, Dict, Any
from datetime import datetime

from pyspark_etl.config.settings import Settings, get_settings


def send_email_notification(
    subject: str,
    body: str,
    recipients: Optional[List[str]] = None,
    settings: Optional[Settings] = None,
    html: bool = False,
    attachments: Optional[List[str]] = None
) -> bool:
    """
    Send an email notification.
    
    Args:
        subject: Email subject
        body: Email body
        recipients: List of recipient email addresses (uses settings if not provided)
        settings: Optional Settings object
        html: If True, send as HTML email
        attachments: Optional list of file paths to attach
        
    Returns:
        True if email sent successfully, False otherwise
    """
    if settings is None:
        settings = get_settings()
    
    if recipients is None:
        recipients = settings.email_to
    
    if not recipients:
        return False
    
    try:
        msg = MIMEMultipart()
        msg['From'] = settings.email_from
        msg['To'] = ', '.join(recipients)
        msg['Subject'] = subject
        
        if html:
            msg.attach(MIMEText(body, 'html'))
        else:
            msg.attach(MIMEText(body, 'plain'))
        
        # Add attachments if provided
        if attachments:
            for file_path in attachments:
                try:
                    with open(file_path, 'rb') as f:
                        from email.mime.base import MIMEBase
                        from email import encoders
                        import os
                        
                        part = MIMEBase('application', 'octet-stream')
                        part.set_payload(f.read())
                        encoders.encode_base64(part)
                        part.add_header(
                            'Content-Disposition',
                            f'attachment; filename={os.path.basename(file_path)}'
                        )
                        msg.attach(part)
                except Exception:
                    pass  # Skip failed attachments
        
        with smtplib.SMTP(settings.smtp_host, settings.smtp_port) as server:
            server.sendmail(
                settings.email_from,
                recipients,
                msg.as_string()
            )
        
        return True
    
    except Exception as e:
        print(f"Failed to send email: {e}")
        return False


def build_job_completion_email(
    process_name: str,
    status: str,
    counters: Dict[str, int],
    errors: Optional[List[str]] = None,
    pp_num: Optional[int] = None,
    pp_year: Optional[int] = None,
    start_time: Optional[datetime] = None,
    end_time: Optional[datetime] = None
) -> tuple:
    """
    Build a job completion email.
    
    Args:
        process_name: Name of the ETL process
        status: Job status ('SUCCESS', 'FAILED', 'WARNING')
        counters: Dictionary of counter names to values
        errors: Optional list of error messages
        pp_num: Optional pay period number
        pp_year: Optional pay period year
        start_time: Optional job start time
        end_time: Optional job end time
        
    Returns:
        Tuple of (subject, body)
    """
    if end_time is None:
        end_time = datetime.now()
    
    duration = ""
    if start_time and end_time:
        delta = end_time - start_time
        minutes = int(delta.total_seconds() / 60)
        seconds = int(delta.total_seconds() % 60)
        duration = f"{minutes}m {seconds}s"
    
    subject = f"[{status}] {process_name}"
    if pp_num and pp_year:
        subject += f" - PP {pp_year}-{pp_num:02d}"
    
    lines = [
        f"ETL Job Completion Report",
        f"=" * 50,
        f"",
        f"Process: {process_name}",
        f"Status: {status}",
        f"End Time: {end_time.strftime('%Y-%m-%d %H:%M:%S')}",
    ]
    
    if duration:
        lines.append(f"Duration: {duration}")
    
    if pp_num and pp_year:
        lines.append(f"Pay Period: {pp_year}-{pp_num:02d}")
    
    lines.extend([
        f"",
        f"Record Counts:",
        f"-" * 30
    ])
    
    for name, value in sorted(counters.items()):
        lines.append(f"  {name}: {value:,}")
    
    if errors:
        lines.extend([
            f"",
            f"Errors ({len(errors)}):",
            f"-" * 30
        ])
        for error in errors[:10]:  # Limit to first 10 errors
            lines.append(f"  - {error}")
        if len(errors) > 10:
            lines.append(f"  ... and {len(errors) - 10} more errors")
    
    body = "\n".join(lines)
    
    return subject, body


def build_job_completion_email_html(
    process_name: str,
    status: str,
    counters: Dict[str, int],
    errors: Optional[List[str]] = None,
    pp_num: Optional[int] = None,
    pp_year: Optional[int] = None,
    start_time: Optional[datetime] = None,
    end_time: Optional[datetime] = None
) -> tuple:
    """
    Build a job completion email in HTML format.
    
    Args:
        process_name: Name of the ETL process
        status: Job status ('SUCCESS', 'FAILED', 'WARNING')
        counters: Dictionary of counter names to values
        errors: Optional list of error messages
        pp_num: Optional pay period number
        pp_year: Optional pay period year
        start_time: Optional job start time
        end_time: Optional job end time
        
    Returns:
        Tuple of (subject, body)
    """
    if end_time is None:
        end_time = datetime.now()
    
    duration = ""
    if start_time and end_time:
        delta = end_time - start_time
        minutes = int(delta.total_seconds() / 60)
        seconds = int(delta.total_seconds() % 60)
        duration = f"{minutes}m {seconds}s"
    
    subject = f"[{status}] {process_name}"
    if pp_num and pp_year:
        subject += f" - PP {pp_year}-{pp_num:02d}"
    
    status_color = {
        'SUCCESS': '#28a745',
        'FAILED': '#dc3545',
        'WARNING': '#ffc107'
    }.get(status, '#6c757d')
    
    counter_rows = "\n".join([
        f"<tr><td>{name}</td><td style='text-align:right'>{value:,}</td></tr>"
        for name, value in sorted(counters.items())
    ])
    
    error_section = ""
    if errors:
        error_items = "\n".join([
            f"<li>{error}</li>" for error in errors[:10]
        ])
        if len(errors) > 10:
            error_items += f"<li>... and {len(errors) - 10} more errors</li>"
        
        error_section = f"""
        <h3 style="color: #dc3545;">Errors ({len(errors)})</h3>
        <ul>{error_items}</ul>
        """
    
    body = f"""
    <html>
    <body style="font-family: Arial, sans-serif; max-width: 600px; margin: 0 auto;">
        <h2 style="color: {status_color};">ETL Job Completion Report</h2>
        
        <table style="width: 100%; border-collapse: collapse;">
            <tr>
                <td style="padding: 8px; border-bottom: 1px solid #ddd;"><strong>Process</strong></td>
                <td style="padding: 8px; border-bottom: 1px solid #ddd;">{process_name}</td>
            </tr>
            <tr>
                <td style="padding: 8px; border-bottom: 1px solid #ddd;"><strong>Status</strong></td>
                <td style="padding: 8px; border-bottom: 1px solid #ddd; color: {status_color};">{status}</td>
            </tr>
            <tr>
                <td style="padding: 8px; border-bottom: 1px solid #ddd;"><strong>End Time</strong></td>
                <td style="padding: 8px; border-bottom: 1px solid #ddd;">{end_time.strftime('%Y-%m-%d %H:%M:%S')}</td>
            </tr>
            {"<tr><td style='padding: 8px; border-bottom: 1px solid #ddd;'><strong>Duration</strong></td><td style='padding: 8px; border-bottom: 1px solid #ddd;'>" + duration + "</td></tr>" if duration else ""}
            {"<tr><td style='padding: 8px; border-bottom: 1px solid #ddd;'><strong>Pay Period</strong></td><td style='padding: 8px; border-bottom: 1px solid #ddd;'>" + f"{pp_year}-{pp_num:02d}" + "</td></tr>" if pp_num and pp_year else ""}
        </table>
        
        <h3>Record Counts</h3>
        <table style="width: 100%; border-collapse: collapse;">
            {counter_rows}
        </table>
        
        {error_section}
        
        <hr style="margin-top: 20px;">
        <p style="color: #6c757d; font-size: 12px;">
            This is an automated message from the PySpark ETL system.
        </p>
    </body>
    </html>
    """
    
    return subject, body


class EmailNotifier:
    """Email notifier for ETL jobs."""
    
    def __init__(
        self,
        process_name: str,
        settings: Optional[Settings] = None,
        pp_num: Optional[int] = None,
        pp_year: Optional[int] = None
    ):
        """
        Initialize EmailNotifier.
        
        Args:
            process_name: Name of the ETL process
            settings: Optional Settings object
            pp_num: Optional pay period number
            pp_year: Optional pay period year
        """
        self.process_name = process_name
        self.settings = settings or get_settings()
        self.pp_num = pp_num
        self.pp_year = pp_year
        self.start_time = datetime.now()
    
    def send_success(
        self,
        counters: Dict[str, int],
        html: bool = True
    ) -> bool:
        """
        Send a success notification.
        
        Args:
            counters: Dictionary of counter names to values
            html: If True, send as HTML email
            
        Returns:
            True if email sent successfully
        """
        if html:
            subject, body = build_job_completion_email_html(
                self.process_name,
                "SUCCESS",
                counters,
                pp_num=self.pp_num,
                pp_year=self.pp_year,
                start_time=self.start_time
            )
        else:
            subject, body = build_job_completion_email(
                self.process_name,
                "SUCCESS",
                counters,
                pp_num=self.pp_num,
                pp_year=self.pp_year,
                start_time=self.start_time
            )
        
        return send_email_notification(
            subject, body, settings=self.settings, html=html
        )
    
    def send_failure(
        self,
        counters: Dict[str, int],
        errors: List[str],
        html: bool = True
    ) -> bool:
        """
        Send a failure notification.
        
        Args:
            counters: Dictionary of counter names to values
            errors: List of error messages
            html: If True, send as HTML email
            
        Returns:
            True if email sent successfully
        """
        if html:
            subject, body = build_job_completion_email_html(
                self.process_name,
                "FAILED",
                counters,
                errors=errors,
                pp_num=self.pp_num,
                pp_year=self.pp_year,
                start_time=self.start_time
            )
        else:
            subject, body = build_job_completion_email(
                self.process_name,
                "FAILED",
                counters,
                errors=errors,
                pp_num=self.pp_num,
                pp_year=self.pp_year,
                start_time=self.start_time
            )
        
        return send_email_notification(
            subject, body, settings=self.settings, html=html
        )
    
    def send_warning(
        self,
        counters: Dict[str, int],
        warnings: List[str],
        html: bool = True
    ) -> bool:
        """
        Send a warning notification.
        
        Args:
            counters: Dictionary of counter names to values
            warnings: List of warning messages
            html: If True, send as HTML email
            
        Returns:
            True if email sent successfully
        """
        if html:
            subject, body = build_job_completion_email_html(
                self.process_name,
                "WARNING",
                counters,
                errors=warnings,
                pp_num=self.pp_num,
                pp_year=self.pp_year,
                start_time=self.start_time
            )
        else:
            subject, body = build_job_completion_email(
                self.process_name,
                "WARNING",
                counters,
                errors=warnings,
                pp_num=self.pp_num,
                pp_year=self.pp_year,
                start_time=self.start_time
            )
        
        return send_email_notification(
            subject, body, settings=self.settings, html=html
        )
