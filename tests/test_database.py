import asyncio
import logging
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest

from src.database import (
    DEFAULT_MAX_INACTIVE_CONNECTION_LIFETIME,
    KEEPALIVE_QUERY,
    Database,
)


ENV_KEYS = (
    "DATABASE_PUBLIC_URL",
    "DATABASE_URL",
    "PGHOST",
    "PGPORT",
    "PGUSER",
    "PGPASSWORD",
    "PGDATABASE",
    "DB_HOST",
    "DB_PORT",
    "DB_USER",
    "DB_PASSWORD",
    "DB_NAME",
    "DB_STATEMENT_CACHE_SIZE",
)


@pytest.fixture
def clean_db_env(monkeypatch):
    for key in ENV_KEYS:
        monkeypatch.delenv(key, raising=False)
    return monkeypatch


def _make_mock_pool(fetchval_mock):
    conn = AsyncMock()
    conn.fetchval = fetchval_mock

    class _MockPool:
        @asynccontextmanager
        async def acquire(self):
            yield conn

    return _MockPool()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("env_vars", "expected_dsn", "expected_cache_size"),
    [
        (
            {"DATABASE_URL": "postgresql://user:pass@aws-0-ap-northeast-1.pooler.supabase.com:6543/postgres"},
            "postgresql://user:pass@aws-0-ap-northeast-1.pooler.supabase.com:6543/postgres",
            0,
        ),
        (
            {
                "DATABASE_PUBLIC_URL": "  postgres://user:pass@public.example.com:6543/db  ",
                "DATABASE_URL": "postgresql://user:pass@private.example.com:5432/db",
            },
            "postgresql://user:pass@public.example.com:6543/db",
            0,
        ),
        (
            {"DATABASE_URL": "postgresql://user:pass@aws-0-ap-northeast-1.pooler.supabase.com:5432/postgres"},
            "postgresql://user:pass@aws-0-ap-northeast-1.pooler.supabase.com:5432/postgres",
            None,
        ),
        (
            {"DATABASE_URL": "postgresql://user:pass@db.example.com/postgres"},
            "postgresql://user:pass@db.example.com/postgres",
            None,
        ),
        (
            {"DATABASE_URL": "postgresql://user:pass@[::1]:6543/postgres"},
            "postgresql://user:pass@[::1]:6543/postgres",
            0,
        ),
        (
            {"DATABASE_URL": "postgresql://user:pass@db.example.com:invalid/postgres"},
            "postgresql://user:pass@db.example.com:invalid/postgres",
            None,
        ),
        (
            {"DATABASE_URL": "postgresql://user:pass@host1:6543,host2:6543/postgres"},
            "postgresql://user:pass@host1:6543,host2:6543/postgres",
            None,
        ),
    ],
)
async def test_connect_dsn_pool_kwargs(clean_db_env, env_vars, expected_dsn, expected_cache_size):
    for key, value in env_vars.items():
        clean_db_env.setenv(key, value)

    database = Database()
    mock_pool = object()
    with (
        patch("src.database.asyncpg.create_pool", new_callable=AsyncMock, return_value=mock_pool) as mock_create_pool,
        patch.object(database, "initialize", new_callable=AsyncMock) as mock_init,
    ):
        await database.connect()

    mock_create_pool.assert_awaited_once()
    args, kwargs = mock_create_pool.call_args
    assert args == (expected_dsn,)
    assert kwargs["max_inactive_connection_lifetime"] == DEFAULT_MAX_INACTIVE_CONNECTION_LIFETIME == 300
    if expected_cache_size is None:
        assert "statement_cache_size" not in kwargs
    else:
        assert kwargs["statement_cache_size"] == expected_cache_size
    assert database.pool is mock_pool
    mock_init.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("env_vars", "expected_port", "expected_cache_size"),
    [
        ({"PGPORT": "6543"}, 6543, 0),
        ({"DB_PORT": "6543"}, 6543, 0),
        ({"PGPORT": "5432"}, 5432, None),
        ({}, 5432, None),
        ({"PGPORT": "", "DB_PORT": ""}, 5432, None),
        ({"PGPORT": "", "DB_PORT": "6543"}, 6543, 0),
    ],
)
async def test_connect_individual_env_pool_kwargs(clean_db_env, env_vars, expected_port, expected_cache_size):
    for key, value in env_vars.items():
        clean_db_env.setenv(key, value)

    database = Database()
    mock_pool = object()
    with (
        patch("src.database.asyncpg.create_pool", new_callable=AsyncMock, return_value=mock_pool) as mock_create_pool,
        patch.object(database, "initialize", new_callable=AsyncMock),
    ):
        await database.connect()

    mock_create_pool.assert_awaited_once()
    args, kwargs = mock_create_pool.call_args
    assert args == ()
    assert kwargs["port"] == expected_port
    assert kwargs["max_inactive_connection_lifetime"] == 300
    if expected_cache_size is None:
        assert "statement_cache_size" not in kwargs
    else:
        assert kwargs["statement_cache_size"] == expected_cache_size


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("port", "override", "expected_cache_size"),
    [
        ("5432", "0", 0),
        ("6543", "50", 50),
        ("5432", "100", 100),
    ],
)
async def test_connect_statement_cache_size_override(clean_db_env, port, override, expected_cache_size):
    clean_db_env.setenv("DATABASE_URL", f"postgresql://user:pass@db.example.com:{port}/postgres")
    clean_db_env.setenv("DB_STATEMENT_CACHE_SIZE", override)

    database = Database()
    with (
        patch("src.database.asyncpg.create_pool", new_callable=AsyncMock, return_value=object()) as mock_create_pool,
        patch.object(database, "initialize", new_callable=AsyncMock),
    ):
        await database.connect()

    _, kwargs = mock_create_pool.call_args
    assert kwargs["max_inactive_connection_lifetime"] == 300
    assert kwargs["statement_cache_size"] == expected_cache_size


@pytest.mark.asyncio
@pytest.mark.parametrize("invalid_value", ["abc", "-1"])
@pytest.mark.parametrize(
    ("port", "expected_cache_size"),
    [
        ("6543", 0),
        ("5432", None),
    ],
)
async def test_connect_statement_cache_size_invalid_fallback(
    clean_db_env, caplog, invalid_value, port, expected_cache_size
):
    clean_db_env.setenv("DATABASE_URL", f"postgresql://user:pass@db.example.com:{port}/postgres")
    clean_db_env.setenv("DB_STATEMENT_CACHE_SIZE", invalid_value)

    database = Database()
    with (
        caplog.at_level(logging.WARNING, logger="src.database"),
        patch("src.database.asyncpg.create_pool", new_callable=AsyncMock, return_value=object()) as mock_create_pool,
        patch.object(database, "initialize", new_callable=AsyncMock),
    ):
        await database.connect()

    _, kwargs = mock_create_pool.call_args
    assert kwargs["max_inactive_connection_lifetime"] == 300
    if expected_cache_size is None:
        assert "statement_cache_size" not in kwargs
    else:
        assert kwargs["statement_cache_size"] == expected_cache_size
    assert any(record.levelno == logging.WARNING for record in caplog.records)


@pytest.mark.asyncio
async def test_keepalive_success_when_users_exist():
    fetchval = AsyncMock(return_value=True)
    database = Database()
    database.pool = _make_mock_pool(fetchval)

    result = await database.keepalive()

    assert result is True
    fetchval.assert_awaited_once_with(KEEPALIVE_QUERY)
    assert KEEPALIVE_QUERY == "SELECT EXISTS (SELECT 1 FROM users)"


@pytest.mark.asyncio
async def test_keepalive_success_when_users_empty():
    fetchval = AsyncMock(return_value=False)
    database = Database()
    database.pool = _make_mock_pool(fetchval)

    result = await database.keepalive()

    assert result is True
    fetchval.assert_awaited_once_with(KEEPALIVE_QUERY)


@pytest.mark.asyncio
async def test_keepalive_pool_uninitialized_returns_false_with_warning(caplog):
    database = Database()
    assert database.pool is None

    with caplog.at_level(logging.WARNING, logger="src.database"):
        result = await database.keepalive()

    assert result is False
    assert any(record.levelno == logging.WARNING for record in caplog.records)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "exc",
    [
        asyncpg.PostgresConnectionError("connection dropped"),
        asyncpg.ConnectionDoesNotExistError("connection closed"),
        asyncpg.InterfaceError("interface error"),
        asyncpg.CannotConnectNowError("starting up"),
        OSError("network unreachable"),
        asyncio.TimeoutError("timed out"),
    ],
)
async def test_keepalive_retries_once_on_transient_error(caplog, exc):
    fetchval = AsyncMock(side_effect=[exc, True])
    database = Database()
    database.pool = _make_mock_pool(fetchval)

    with (
        caplog.at_level(logging.WARNING, logger="src.database"),
        patch("src.database.asyncio.sleep", new_callable=AsyncMock) as mock_sleep,
    ):
        result = await database.keepalive()

    assert result is True
    assert fetchval.await_count == 2
    mock_sleep.assert_awaited_once_with(1.0)
    assert any(record.levelno == logging.WARNING for record in caplog.records)


@pytest.mark.asyncio
async def test_keepalive_returns_false_after_two_transient_failures(caplog):
    fetchval = AsyncMock(
        side_effect=[
            asyncpg.PostgresConnectionError("first failure"),
            asyncpg.PostgresConnectionError("second failure"),
        ]
    )
    database = Database()
    database.pool = _make_mock_pool(fetchval)

    with (
        caplog.at_level(logging.WARNING, logger="src.database"),
        patch("src.database.asyncio.sleep", new_callable=AsyncMock) as mock_sleep,
    ):
        result = await database.keepalive()

    assert result is False
    assert fetchval.await_count == 2
    mock_sleep.assert_awaited_once_with(1.0)
    assert any(record.levelno == logging.ERROR for record in caplog.records)


@pytest.mark.asyncio
async def test_keepalive_does_not_retry_on_non_transient_error(caplog):
    fetchval = AsyncMock(side_effect=asyncpg.PostgresSyntaxError("syntax error"))
    database = Database()
    database.pool = _make_mock_pool(fetchval)

    with (
        caplog.at_level(logging.WARNING, logger="src.database"),
        patch("src.database.asyncio.sleep", new_callable=AsyncMock) as mock_sleep,
    ):
        result = await database.keepalive()

    assert result is False
    assert fetchval.await_count == 1
    mock_sleep.assert_not_awaited()
    assert any(record.levelno == logging.ERROR for record in caplog.records)
