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


from pydantic import Field

from nucliadb.ingest.settings import DriverSettings


class Settings(DriverSettings):
    search_timeout: float = 10.0
    slow_find_log_threshold: float = Field(
        default=3.0,
        title="Slow query log threshold",
        description="The threshold in seconds for logging slow find queries",
    )

    slow_node_query_log_threshold: float = Field(
        default=2.0,
        title="Slow node query log threshold",
        description="The threshold in seconds for logging slow node queries",
    )
    nidx_address: str | None = Field(default=None)

    predict_reranker_timeout: float = Field(
        default=60.0,
        title="Predict reranker timeout",
        description="The timeout in seconds for the Predict reranker",
    )

    resources_prefetch_batch_size: int = Field(
        default=20,
        title="Resources prefetch batch size",
        description=(
            "Number of resources loaded per query when prefetching resources to hydrate search results"
        ),
    )


settings = Settings()
