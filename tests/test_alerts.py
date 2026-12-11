"""Unit tests for email alerts. SMTP is replaced by a fake, so nothing is sent."""

from types import SimpleNamespace

import pytest
from sales_etl import alerts, config


class FakeSMTP:
    """Records what the code under test does with smtplib.SMTP."""

    instances: list["FakeSMTP"] = []

    def __init__(self, host, port, timeout=None):
        self.host, self.port = host, port
        self.started_tls = False
        self.logged_in_as = None
        self.sent = []
        FakeSMTP.instances.append(self)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def starttls(self, context=None):
        self.started_tls = True

    def login(self, user, password):
        self.logged_in_as = user

    def send_message(self, msg):
        self.sent.append(msg)


@pytest.fixture
def smtp(monkeypatch):
    FakeSMTP.instances = []
    monkeypatch.setattr(alerts.smtplib, "SMTP", FakeSMTP)
    monkeypatch.setattr(config, "SMTP_USER", "pipeline@example.com")
    monkeypatch.setattr(config, "SMTP_PASSWORD", "app-password")
    monkeypatch.setattr(config, "ALERT_EMAIL_TO", "me@example.com")
    monkeypatch.setattr(config, "ALERT_REJECT_RATE", 0.2)
    return FakeSMTP


def sent_messages(smtp):
    return [msg for server in smtp.instances for msg in server.sent]


def stats(rows_in=110, duplicates=10, rejected=5):
    return {
        "rows_in": rows_in,
        "duplicates_removed": duplicates,
        "rows_rejected": rejected,
        "rows_valid": rows_in - duplicates - rejected,
    }


def test_send_email_uses_tls_and_login(smtp):
    assert alerts.send_email("Hello", "Body") is True
    server = smtp.instances[0]
    assert (server.host, server.port) == ("smtp.gmail.com", 587)
    assert server.started_tls
    assert server.logged_in_as == "pipeline@example.com"
    msg = server.sent[0]
    assert msg["Subject"] == "[Mini Data Platform] Hello"
    assert msg["To"] == "me@example.com"


def test_send_email_skips_when_not_configured(smtp, monkeypatch):
    monkeypatch.setattr(config, "SMTP_PASSWORD", "")
    assert alerts.send_email("Hello", "Body") is False
    assert smtp.instances == []


def test_send_email_never_raises(smtp, monkeypatch):
    def broken_login(self, user, password):
        raise OSError("connection refused")

    monkeypatch.setattr(FakeSMTP, "login", broken_login)
    assert alerts.send_email("Hello", "Body") is False


def test_reject_rate_ignores_duplicates():
    # 110 rows, 10 duplicates -> 100 rows checked, 5 rejected -> 5%
    assert alerts.reject_rate(stats()) == pytest.approx(0.05)


def test_low_reject_rate_sends_nothing(smtp):
    alerts.check_reject_rate("incoming/sales_1.csv", stats(rejected=5))
    assert sent_messages(smtp) == []


def test_high_reject_rate_sends_alert(smtp):
    rate = alerts.check_reject_rate("incoming/sales_1.csv", stats(rejected=30))
    assert rate == pytest.approx(0.30)
    (msg,) = sent_messages(smtp)
    assert "High reject rate (30%)" in msg["Subject"]
    assert "sales_1.csv" in msg.get_content()


def test_task_failure_alert(smtp):
    ti = SimpleNamespace(
        dag_id="sales_pipeline",
        task_id="load_to_postgres",
        run_id="manual__2026-12-11",
        map_index=1,
        try_number=3,
    )
    alerts.task_failure_alert({"ti": ti, "exception": ValueError("boom")})
    (msg,) = sent_messages(smtp)
    assert msg["Subject"] == "[Mini Data Platform] Task failed: sales_pipeline.load_to_postgres[1]"
    body = msg.get_content()
    assert "boom" in body
    assert "/dags/sales_pipeline/runs/manual__2026-12-11/tasks/load_to_postgres" in body


def test_task_failure_alert_without_exception(smtp):
    ti = SimpleNamespace(
        dag_id="sales_pipeline", task_id="create_tables", run_id="r1", map_index=-1, try_number=3
    )
    alerts.task_failure_alert({"ti": ti})
    (msg,) = sent_messages(smtp)
    assert msg["Subject"].endswith("Task failed: sales_pipeline.create_tables")
    assert "see the task logs" in msg.get_content()
