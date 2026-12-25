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
#
"""Helpers to measure the PG connections and queries a request uses."""

import contextlib
import dataclasses
import re
from collections import Counter
from collections.abc import AsyncGenerator, Iterator
from typing import Any
from unittest.mock import patch

import psycopg

from nucliadb.common.maindb.pg import PGDriver
from nucliadb.ingest.settings import DriverSettings

LARGE_POOL_SIZE = 200


def with_large_pool(settings: DriverSettings) -> DriverSettings:
    """The default test pool (10) would cap what we observe. Make it big
    enough so we measure the real connection demand of a request."""
    return settings.model_copy(
        update={
            "driver_pg_connection_pool_max_size": LARGE_POOL_SIZE,
            "driver_pg_connection_pool_acquire_timeout_ms": 5000,
        }
    )


@dataclasses.dataclass
class PGConnectionStats:
    checkouts: int = 0
    in_flight: int = 0
    peak_in_flight: int = 0
    held: int = 0
    peak_held: int = 0
    queries: Counter[str] = dataclasses.field(default_factory=Counter)


def _normalize_query(query: Any) -> str:
    if not isinstance(query, str):
        return f"<{type(query).__name__}>"
    if query == "":
        return "<empty query: psycopg_pool check_connection on checkout>"
    single_line_query = re.sub(r"\s+", " ", query).strip()
    return single_line_query[:100]


@contextlib.contextmanager
def track_pg_connections() -> Iterator[PGConnectionStats]:
    stats = PGConnectionStats()
    original_get_connection = PGDriver._get_connection
    original_execute = psycopg.AsyncCursor.execute

    @contextlib.asynccontextmanager
    async def tracked_get_connection(self: PGDriver) -> AsyncGenerator[psycopg.AsyncConnection]:
        # in_flight counts tasks waiting for or holding a connection, which is
        # the demand the request puts on the pool, independently of its size
        stats.in_flight += 1
        stats.peak_in_flight = max(stats.peak_in_flight, stats.in_flight)
        try:
            async with original_get_connection(self) as conn:
                stats.checkouts += 1
                stats.held += 1
                stats.peak_held = max(stats.peak_held, stats.held)
                try:
                    yield conn
                finally:
                    stats.held -= 1
        finally:
            stats.in_flight -= 1

    async def tracked_execute(self: psycopg.AsyncCursor, query: Any, *args: Any, **kwargs: Any) -> Any:
        stats.queries[_normalize_query(query)] += 1
        return await original_execute(self, query, *args, **kwargs)

    with (
        patch.object(PGDriver, "_get_connection", tracked_get_connection),
        patch.object(psycopg.AsyncCursor, "execute", tracked_execute),
    ):
        yield stats


def print_report(title: str, stats: PGConnectionStats) -> None:
    print(f"\n===== {title} =====")
    print(f"total connection checkouts:            {stats.checkouts}")
    print(f"peak concurrent demand (wait or held): {stats.peak_in_flight}")
    print(f"peak concurrent connections held:      {stats.peak_held}")
    print(f"total queries:                         {sum(stats.queries.values())}")
    print("top queries:")
    for query, count in stats.queries.most_common(10):
        print(f"  {count:>6}  {query}")
