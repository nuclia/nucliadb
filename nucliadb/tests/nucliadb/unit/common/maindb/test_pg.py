# Copyright (C) 2021 Bosutech XXI S.L.
#
# nucliadb is offered under the AGPL v3.0 and as commercial software.
# For commercial licensing, contact us at info@nuclia.com.
#
# AGPL:
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
# GNU Affero General Public License for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from unittest.mock import MagicMock, patch

import psycopg_pool
import pytest

from nucliadb.common.maindb.pg import PGDriver


class FakePool:
    def __init__(self, timeouts_before_success: int | None):
        self.timeouts_before_success = timeouts_before_success
        self.attempts = 0
        self.released = 0
        self.connection_obj = MagicMock()

    @asynccontextmanager
    async def connection(self, timeout: float) -> AsyncIterator[MagicMock]:
        self.attempts += 1
        if self.timeouts_before_success is None or self.attempts <= self.timeouts_before_success:
            raise psycopg_pool.PoolTimeout()
        try:
            yield self.connection_obj
        finally:
            self.released += 1


def make_driver(pool: FakePool, acquire_timeout_ms: int = 100) -> PGDriver:
    driver = PGDriver(url="postgresql://unused", acquire_timeout_ms=acquire_timeout_ms)
    driver.pool = pool  # type: ignore[assignment]
    return driver


async def test_get_connection_retries_pool_timeouts_with_short_backoff():
    pool = FakePool(timeouts_before_success=2)
    driver = make_driver(pool)

    start = time.monotonic()
    async with driver._get_connection() as conn:
        assert conn is pool.connection_obj
    elapsed = time.monotonic() - start

    assert pool.attempts == 3
    assert pool.released == 1
    # Old behaviour slept a fixed 1s between attempts
    assert elapsed < 0.5


async def test_get_connection_backoff_grows_exponentially_with_jitter_up_to_a_cap() -> None:
    pool = FakePool(timeouts_before_success=6)
    driver = make_driver(pool, acquire_timeout_ms=1000)

    sleeps: list[float] = []

    async def record_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    with patch("nucliadb.common.maindb.pg.asyncio.sleep", side_effect=record_sleep):
        async with driver._get_connection():
            pass

    # Exponential caps from a 50ms base, limited to 500ms
    expected_caps = [0.05, 0.1, 0.2, 0.4, 0.5, 0.5]
    assert len(sleeps) == len(expected_caps)
    for slept, cap in zip(sleeps, expected_caps):
        # Equal jitter: between half the cap and the cap
        assert cap / 2 <= slept <= cap


async def test_get_connection_gives_up_after_deadline():
    pool = FakePool(timeouts_before_success=None)
    driver = make_driver(pool, acquire_timeout_ms=100)

    start = time.monotonic()
    with pytest.raises(psycopg_pool.PoolTimeout):
        async with driver._get_connection():
            pass
    elapsed = time.monotonic() - start

    # 5 x acquire timeout of total budget; the fake pool fails immediately so
    # all the time is spent in backoff
    assert pool.attempts > 1
    assert elapsed <= 0.5 + 0.1


async def test_get_connection_does_not_retry_errors_from_the_caller():
    pool = FakePool(timeouts_before_success=0)
    driver = make_driver(pool)

    with pytest.raises(psycopg_pool.PoolTimeout):
        async with driver._get_connection():
            raise psycopg_pool.PoolTimeout()

    assert pool.attempts == 1
    assert pool.released == 1
