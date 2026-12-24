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
from pydantic_settings import BaseSettings


class ResourceReadSettings(BaseSettings):
    search_max_concurrent_hydration_operations: int = Field(
        default=50,
        gt=0,
        description="Maximum concurrent paragraph hydration operations per search request",
    )
    find_max_concurrent_hydration_operations: int = Field(
        default=30,
        gt=0,
        description="Maximum concurrent hydration operations per find request",
    )
    retrieve_max_concurrent_hydration_operations: int = Field(
        default=50,
        gt=0,
        description="Maximum concurrent paragraph hydration operations per retrieve request",
    )
    augment_max_concurrent_operations: int = Field(
        default=50,
        gt=0,
        description="Maximum concurrent augmentation operations per augment request",
    )
    max_parallel_field_serializations: int = Field(
        default=16,
        gt=0,
        description="Maximum concurrent field serializations per resource",
    )


resource_read_settings = ResourceReadSettings()
