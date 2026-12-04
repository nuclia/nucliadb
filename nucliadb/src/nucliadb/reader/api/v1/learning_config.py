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

from fastapi import Header, Request
from fastapi_versioning import version
from nuclia_models.config.proto import ExtractConfig, SplitConfiguration

from nucliadb.learning_proxy import learning_config_proxy
from nucliadb.models.responses import HTTPClientError
from nucliadb.reader.api.v1.router import KB_PREFIX, api
from nucliadb_models.resource import NucliaDBRoles
from nucliadb_utils.authentication import requires_one
from nucliadb_utils.settings import is_onprem_nucliadb


@api.get(
    path=f"/{KB_PREFIX}/{{kbid}}/models/{{model_id}}/{{filename:path}}",
    status_code=200,
    summary="Download the Knowledege Box model",
    description="Download the trained model or any other generated file as a result of a training task on a Knowledge Box.",
    response_model=None,
    tags=["Models"],
)
@requires_one([NucliaDBRoles.READER, NucliaDBRoles.MANAGER])
@version(1)
async def download_model(
    request: Request,
    kbid: str,
    model_id: str,
    filename: str,
):
    return await learning_config_proxy(request, "GET", f"/download/{kbid}/model/{model_id}/{filename}")


@api.get(
    path=f"/{KB_PREFIX}/{{kbid}}/configuration",
    status_code=200,
    summary="Get Knowledge Box models configuration",
    description="Current configuration of models assigned to a Knowledge Box",
    response_model=None,
    tags=["Models"],
)
@requires_one([NucliaDBRoles.READER, NucliaDBRoles.MANAGER])
@version(1)
async def get_configuration(request: Request, kbid: str):
    return await learning_config_proxy(
        request,
        "GET",
        f"/config/{kbid}",
    )


@api.get(
    path=f"/{KB_PREFIX}/{{kbid}}/processing_webhooks/webhook/default",
    status_code=200,
    summary="Get Knowledge Box processing webhooks configuration",
    description="Get the processing webhooks configuration for a Knowledge Box",
    response_model=None,
    tags=["Processing Webhooks"],
)
@requires_one([NucliaDBRoles.READER, NucliaDBRoles.MANAGER])
@version(1)
async def get_processing_webhooks(
    request: Request,
    kbid: str,
):
    return await learning_config_proxy(request, "GET", f"/processing_webhooks/{kbid}/webhook/default")


@api.get(
    path=f"/{KB_PREFIX}/{{kbid}}/models",
    status_code=200,
    summary="Get available models",
    description="Get available models",
    response_model=None,
    tags=["Models"],
)
@requires_one([NucliaDBRoles.READER, NucliaDBRoles.MANAGER])
@version(1)
async def get_models(
    request: Request,
    kbid: str,
):
    return await learning_config_proxy(request, "GET", f"/models/{kbid}")


@api.get(
    path=f"/{KB_PREFIX}/{{kbid}}/model/{{model_id}}",
    status_code=200,
    summary="Get model metadata",
    description="Get metadata for a particular model",
    response_model=None,
    tags=["Models"],
)
@requires_one([NucliaDBRoles.READER, NucliaDBRoles.MANAGER])
@version(1)
async def get_model(
    request: Request,
    kbid: str,
    model_id: str,
):
    return await learning_config_proxy(
        request,
        "GET",
        f"/models/{kbid}/model/{model_id}",
    )


@api.get(
    path=f"/{KB_PREFIX}/{{kbid}}/schema",
    status_code=200,
    summary="Learning configuration schema",
    description="Get jsonschema definition to update the `learning_configuration` of your Knowledge Box",
    response_model=None,
    tags=["Models"],
)
@requires_one([NucliaDBRoles.READER, NucliaDBRoles.MANAGER])
@version(1)
async def get_schema_for_configuration_updates(
    request: Request, kbid: str, x_nucliadb_account: str = Header(default="", include_in_schema=False)
):
    return await learning_config_proxy(
        request,
        "GET",
        f"/schema/{kbid}",
        headers={"account-id": x_nucliadb_account},
    )


@api.get(
    path=f"/{KB_PREFIX}/{{kbid}}/generative_providers",
    status_code=200,
    summary="Available models for a knowledge box",
    description="Get all available models for a knowledge box grouped by provider",
    response_model=None,
    tags=["Models"],
)
@requires_one([NucliaDBRoles.READER, NucliaDBRoles.MANAGER])
@version(1)
async def get_models_group_by_providers(
    request: Request,
    kbid: str,
    x_nucliadb_account: str = Header(default="", include_in_schema=False),
    x_nucliadb_account_type: str = Header(default="", include_in_schema=False),
):
    return await learning_config_proxy(
        request,
        "GET",
        f"/generative_providers/{kbid}",
        headers={
            "account-id": x_nucliadb_account,
            "account-type": x_nucliadb_account_type,
        },
    )


@api.get(
    path=f"/{KB_PREFIX}/{{kbid}}/decision_models",
    status_code=200,
    summary="Available decision models for a knowledge box",
    response_model=None,
    tags=["Models"],
)
@requires_one([NucliaDBRoles.READER, NucliaDBRoles.MANAGER])
@version(1)
async def get_decision_models(request: Request, kbid: str):
    if is_onprem_nucliadb():
        return HTTPClientError(status_code=404, detail="KB-scoped decision models require Nuclia Cloud")
    return await learning_config_proxy(request, "GET", f"/decision_models/{kbid}")


@api.get(
    path=f"/nua/schema",
    status_code=200,
    summary="Learning configuration schema for Knowledge Box creation",
    description="Get jsonschema definition for `learning_configuration` field for the Knowledge Box creation payload",
    response_model=None,
    tags=["Models"],
    include_in_schema=False,
)
@requires_one([NucliaDBRoles.READER, NucliaDBRoles.MANAGER])
@version(1)
async def get_schema_for_configuration_creation(
    request: Request,
):
    if not is_onprem_nucliadb():
        return HTTPClientError(status_code=404, detail="Endpoint not available for Hosted NucliaDB")
    return await learning_config_proxy(request, "GET", f"/schema")


@api.get(
    path=f"/{KB_PREFIX}/{{kbid}}/extract_strategies",
    status_code=200,
    summary="Learning extract strategies",
    description="Get available extract strategies ",
    response_model=dict[str, ExtractConfig],
    tags=["Extract Strategies"],
)
@requires_one([NucliaDBRoles.READER, NucliaDBRoles.MANAGER])
@version(1)
async def get_extract_strategies(
    request: Request,
    kbid: str,
):
    return await learning_config_proxy(request, "GET", f"/extract_strategies/{kbid}")


@api.get(
    path=f"/{KB_PREFIX}/{{kbid}}/extract_strategies/strategy/{{strategy_id}}",
    status_code=200,
    summary="Extract strategy configuration",
    description="Get extract strategy for a given id",
    response_model=None,
    tags=["Extract Strategies"],
)
@requires_one([NucliaDBRoles.READER, NucliaDBRoles.MANAGER])
@version(1)
async def get_extract_strategy_from_id(
    request: Request,
    kbid: str,
    strategy_id: str,
):
    return await learning_config_proxy(
        request, "GET", f"/extract_strategies/{kbid}/strategies/{strategy_id}"
    )


@api.get(
    path=f"/{KB_PREFIX}/{{kbid}}/split_strategies",
    status_code=200,
    summary="Learning split strategies",
    description="Get available split strategies ",
    response_model=dict[str, SplitConfiguration],
    tags=["Split Strategies"],
)
@requires_one([NucliaDBRoles.READER, NucliaDBRoles.MANAGER])
@version(1)
async def get_split_strategies(
    request: Request,
    kbid: str,
):
    return await learning_config_proxy(request, "GET", f"/split_strategies/{kbid}")


@api.get(
    path=f"/{KB_PREFIX}/{{kbid}}/split_strategies/strategy/{{strategy_id}}",
    status_code=200,
    summary="Extract split configuration",
    description="Get split strategy for a given id",
    response_model=None,
    tags=["Split Strategies"],
)
@requires_one([NucliaDBRoles.READER, NucliaDBRoles.MANAGER])
@version(1)
async def get_split_strategy_from_id(
    request: Request,
    kbid: str,
    strategy_id: str,
):
    return await learning_config_proxy(
        request, "GET", f"/split_strategies/{kbid}/strategies/{strategy_id}"
    )
