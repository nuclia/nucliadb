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


import asyncio
import time
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from unittest.mock import MagicMock, patch

import psycopg_pool
import pytest

from nucliadb.common.maindb.pg import PGDriver


class FakePool:
    def __init__(self, timeouts: int):
        # Number of attempts that time out before one succeeds
        self.timeouts = timeouts
        self.attempts = 0
        self.released = 0
        self.connection_obj = MagicMock()

    @asynccontextmanager
    async def connection(self, timeout: float) -> AsyncIterator[MagicMock]:
        self.attempts += 1
        if self.attempts <= self.timeouts:
            raise psycopg_pool.PoolTimeout()
        try:
            yield self.connection_obj
        finally:
            self.released += 1


def make_driver(pool: FakePool) -> PGDriver:
    driver = PGDriver(url="postgresql://unused", acquire_timeout_ms=100)
    driver.pool = pool  # type: ignore[assignment,ty:invalid-assignment]
    return driver


async def test_get_connection_gives_up_after_all_attempts_time_out() -> None:
    pool = FakePool(timeouts=10)
    driver = make_driver(pool)

    with (
        patch("nucliadb.common.maindb.pg.pool_acquire_retries") as retries_metric,
        patch("nucliadb.common.maindb.pg.pool_acquire_timeouts") as timeouts_metric,
        pytest.raises(psycopg_pool.PoolTimeout),
    ):
        async with driver._get_connection():
            pass

    assert pool.attempts == 3
    assert retries_metric.inc.call_count == 2
    assert timeouts_metric.inc.call_count == 1


async def test_get_connection_retries_until_a_connection_is_available() -> None:
    pool = FakePool(timeouts=2)
    driver = make_driver(pool)

    with (
        patch("nucliadb.common.maindb.pg.pool_acquire_retries") as retries_metric,
        patch("nucliadb.common.maindb.pg.pool_acquire_timeouts") as timeouts_metric,
    ):
        async with driver._get_connection() as conn:
            assert conn is pool.connection_obj

    assert pool.attempts == 3
    assert pool.released == 1
    assert retries_metric.inc.call_count == 2
    assert timeouts_metric.inc.call_count == 0


async def test_get_connection_does_not_retry_caller_errors() -> None:
    pool = FakePool(timeouts=0)
    driver = make_driver(pool)

    with pytest.raises(ValueError):
        async with driver._get_connection():
            raise ValueError()

    assert pool.attempts == 1
    assert pool.released == 1


async def test_get_connection_acquire_metric_does_not_include_connection_usage() -> None:
    pool = FakePool(timeouts=0)
    driver = make_driver(pool)

    observed_acquires: list[float] = []

    @contextmanager
    def fake_observer(labels: dict[str, str]) -> Iterator[None]:
        start = time.monotonic()
        yield
        observed_acquires.append(time.monotonic() - start)

    usage_seconds = 0.3
    with patch("nucliadb.common.maindb.pg.pg_observer", side_effect=fake_observer):
        async with driver._get_connection() as conn:
            assert conn is pool.connection_obj
            # The acquire has already been observed when the caller gets the connection
            assert len(observed_acquires) == 1
            await asyncio.sleep(usage_seconds)

    assert pool.released == 1
    assert len(observed_acquires) == 1
    assert observed_acquires[0] < usage_seconds
