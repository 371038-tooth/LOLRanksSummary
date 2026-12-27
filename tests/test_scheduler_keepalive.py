import logging
from datetime import timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from apscheduler.triggers.interval import IntervalTrigger

from src.cogs.scheduler import (
    DB_KEEPALIVE_JOB_ID,
    Scheduler,
    parse_keepalive_interval_hours,
)


@pytest_asyncio.fixture
async def scheduler_cog(monkeypatch):
    monkeypatch.delenv("DB_KEEPALIVE_INTERVAL_HOURS", raising=False)
    cog = Scheduler(MagicMock())
    try:
        yield cog
    finally:
        cog.scheduler.shutdown(wait=False)


@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        (None, 6),
        ("", 6),
        ("   ", 6),
        ("1", 1),
        ("4", 4),
        ("12", 12),
        ("0", 0),
        ("-1", -1),
        ("-6", -6),
    ],
)
def test_parse_keepalive_interval_hours_valid(raw_value, expected):
    assert parse_keepalive_interval_hours(raw_value) == expected


@pytest.mark.parametrize("raw_value", ["abc", "6.5", "NaN"])
def test_parse_keepalive_interval_hours_invalid_warns_and_defaults(caplog, raw_value):
    with caplog.at_level(logging.WARNING, logger="src.cogs.scheduler"):
        result = parse_keepalive_interval_hours(raw_value)

    assert result == 6
    assert any(record.levelno == logging.WARNING for record in caplog.records)


@pytest.mark.asyncio
async def test_reload_schedules_registers_default_keepalive_job(scheduler_cog):
    with patch("src.cogs.scheduler.db.get_all_schedules", new_callable=AsyncMock, return_value=[]):
        await scheduler_cog.reload_schedules()

    job = scheduler_cog.scheduler.get_job(DB_KEEPALIVE_JOB_ID)
    assert job is not None
    assert isinstance(job.trigger, IntervalTrigger)
    assert job.trigger.interval == timedelta(hours=6)
    assert job.coalesce is True
    assert job.max_instances == 1
    assert job.misfire_grace_time == 300


@pytest.mark.asyncio
async def test_reload_schedules_uses_custom_keepalive_interval(scheduler_cog, monkeypatch):
    monkeypatch.setenv("DB_KEEPALIVE_INTERVAL_HOURS", "4")

    with patch("src.cogs.scheduler.db.get_all_schedules", new_callable=AsyncMock, return_value=[]):
        await scheduler_cog.reload_schedules()

    job = scheduler_cog.scheduler.get_job(DB_KEEPALIVE_JOB_ID)
    assert job is not None
    assert isinstance(job.trigger, IntervalTrigger)
    assert job.trigger.interval == timedelta(hours=4)


@pytest.mark.asyncio
@pytest.mark.parametrize("raw_value", ["0", "-3"])
async def test_reload_schedules_disables_keepalive_when_non_positive(scheduler_cog, monkeypatch, raw_value):
    monkeypatch.setenv("DB_KEEPALIVE_INTERVAL_HOURS", raw_value)

    with patch("src.cogs.scheduler.db.get_all_schedules", new_callable=AsyncMock, return_value=[]):
        await scheduler_cog.reload_schedules()

    assert scheduler_cog.scheduler.get_job(DB_KEEPALIVE_JOB_ID) is None
    job_names = {job.name for job in scheduler_cog.scheduler.get_jobs()}
    assert "daily_rank_fetch" in job_names


@pytest.mark.asyncio
async def test_reload_schedules_invalid_interval_warns_and_defaults_to_6h(scheduler_cog, monkeypatch, caplog):
    monkeypatch.setenv("DB_KEEPALIVE_INTERVAL_HOURS", "invalid")

    with (
        caplog.at_level(logging.WARNING, logger="src.cogs.scheduler"),
        patch("src.cogs.scheduler.db.get_all_schedules", new_callable=AsyncMock, return_value=[]),
    ):
        await scheduler_cog.reload_schedules()

    job = scheduler_cog.scheduler.get_job(DB_KEEPALIVE_JOB_ID)
    assert job is not None
    assert isinstance(job.trigger, IntervalTrigger)
    assert job.trigger.interval == timedelta(hours=6)
    assert any(record.levelno == logging.WARNING for record in caplog.records)


@pytest.mark.asyncio
async def test_reload_schedules_repeated_calls_keep_single_keepalive_job(scheduler_cog):
    with patch("src.cogs.scheduler.db.get_all_schedules", new_callable=AsyncMock, return_value=[]):
        await scheduler_cog.reload_schedules()
        await scheduler_cog.reload_schedules()
        await scheduler_cog.reload_schedules()

    keepalive_jobs = [job for job in scheduler_cog.scheduler.get_jobs() if job.id == DB_KEEPALIVE_JOB_ID]
    assert len(keepalive_jobs) == 1


@pytest.mark.asyncio
async def test_reload_schedules_keeps_system_jobs_if_db_fetch_fails(scheduler_cog):
    with patch(
        "src.cogs.scheduler.db.get_all_schedules",
        new_callable=AsyncMock,
        side_effect=RuntimeError("db unavailable"),
    ):
        with pytest.raises(RuntimeError, match="db unavailable"):
            await scheduler_cog.reload_schedules()

    assert scheduler_cog.scheduler.get_job(DB_KEEPALIVE_JOB_ID) is not None
    job_names = {job.name for job in scheduler_cog.scheduler.get_jobs()}
    assert "daily_rank_fetch" in job_names


@pytest.mark.asyncio
async def test_run_db_keepalive_success_no_warning_or_error(scheduler_cog, caplog):
    with (
        caplog.at_level(logging.WARNING, logger="src.cogs.scheduler"),
        patch("src.cogs.scheduler.db.keepalive", new_callable=AsyncMock, return_value=True) as mock_keepalive,
    ):
        await scheduler_cog.run_db_keepalive()

    mock_keepalive.assert_awaited_once()
    assert not caplog.records


@pytest.mark.asyncio
async def test_run_db_keepalive_false_logs_warning(scheduler_cog, caplog):
    with (
        caplog.at_level(logging.WARNING, logger="src.cogs.scheduler"),
        patch("src.cogs.scheduler.db.keepalive", new_callable=AsyncMock, return_value=False) as mock_keepalive,
    ):
        await scheduler_cog.run_db_keepalive()

    mock_keepalive.assert_awaited_once()
    assert any(record.levelno == logging.WARNING for record in caplog.records)


@pytest.mark.asyncio
async def test_run_db_keepalive_exception_is_logged_and_suppressed(scheduler_cog, caplog):
    with (
        caplog.at_level(logging.WARNING, logger="src.cogs.scheduler"),
        patch(
            "src.cogs.scheduler.db.keepalive",
            new_callable=AsyncMock,
            side_effect=RuntimeError("boom"),
        ) as mock_keepalive,
    ):
        await scheduler_cog.run_db_keepalive()

    mock_keepalive.assert_awaited_once()
    assert any(record.levelno == logging.ERROR for record in caplog.records)
