"""Email alerts for the sales pipeline (Gmail or any SMTP server with STARTTLS).

Alerts are optional: if SMTP_USER, SMTP_PASSWORD or ALERT_EMAIL_TO is not set,
messages are only printed to the task log. Sending problems are logged but never
raised, so an alert can never break the pipeline itself.
"""

import smtplib
import ssl
from email.message import EmailMessage

from sales_etl import config


def email_configured() -> bool:
    return bool(config.SMTP_USER and config.SMTP_PASSWORD and config.ALERT_EMAIL_TO)


def send_email(subject: str, body: str) -> bool:
    """Send one email. Returns True if it was sent."""
    if not email_configured():
        print(f"[alerts] Email not configured, skipping: {subject}")
        return False

    msg = EmailMessage()
    msg["Subject"] = f"[Mini Data Platform] {subject}"
    msg["From"] = config.SMTP_USER
    msg["To"] = config.ALERT_EMAIL_TO  # comma-separated for several people
    msg.set_content(body)

    try:
        with smtplib.SMTP(config.SMTP_HOST, config.SMTP_PORT, timeout=30) as smtp:
            smtp.starttls(context=ssl.create_default_context())
            smtp.login(config.SMTP_USER, config.SMTP_PASSWORD)
            smtp.send_message(msg)
    except Exception as exc:  # an alert must never fail the task
        print(f"[alerts] Could not send email '{subject}': {exc}")
        return False

    print(f"[alerts] Sent email: {subject}")
    return True


def task_failure_alert(context: dict) -> None:
    """Airflow on_failure_callback: runs once a task has used up all its retries."""
    ti = context["ti"]
    map_index = getattr(ti, "map_index", -1)
    task_label = ti.task_id if map_index in (None, -1) else f"{ti.task_id}[{map_index}]"
    task_url = f"{config.AIRFLOW_BASE_URL}/dags/{ti.dag_id}/runs/{ti.run_id}/tasks/{ti.task_id}"

    body = "\n".join(
        [
            "A task in the sales pipeline failed after all retries.",
            "",
            f"DAG:      {ti.dag_id}",
            f"Task:     {task_label}",
            f"Run:      {ti.run_id}",
            f"Attempt:  {getattr(ti, 'try_number', '?')}",
            f"Error:    {context.get('exception') or 'not provided - see the task logs below'}",
            "",
            f"Logs:     {task_url}",
            "",
            "Files that were not loaded stay in incoming/ and will be retried on the next run.",
        ]
    )
    send_email(f"Task failed: {ti.dag_id}.{task_label}", body)


def reject_rate(stats: dict) -> float:
    """Share of rows rejected by validation, after duplicates were removed."""
    checked = stats["rows_in"] - stats["duplicates_removed"]
    return stats["rows_rejected"] / checked if checked > 0 else 0.0


def check_reject_rate(file_key: str, stats: dict) -> float:
    """Email an alert if a file's reject rate is above the threshold. Returns the rate."""
    rate = reject_rate(stats)
    threshold = config.ALERT_REJECT_RATE
    if rate <= threshold:
        return rate

    body = "\n".join(
        [
            f"File {file_key} had {rate:.1%} of its rows rejected "
            f"(alert threshold: {threshold:.0%}).",
            "",
            f"Rows in file:        {stats['rows_in']}",
            f"Duplicates removed:  {stats['duplicates_removed']}",
            f"Rows rejected:       {stats['rows_rejected']}",
            f"Rows loaded:         {stats['rows_valid']}",
            "",
            "The valid rows were still loaded. Rejected rows and their reasons are in:",
            f"  - MinIO: {config.BUCKET}/{config.REJECTED}{file_key.split('/')[-1]}",
            "  - PostgreSQL: sales.rejected_sales",
        ]
    )
    send_email(f"High reject rate ({rate:.0%}) in {file_key.split('/')[-1]}", body)
    return rate
