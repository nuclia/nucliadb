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
import json

import pydantic
from fastapi import Header, HTTPException, Request
from fastapi.responses import Response, StreamingResponse
from fastapi_versioning import version

from nucliadb.common.datamanagers.exceptions import KnowledgeBoxNotFound
from nucliadb.models.responses import HTTPClientError
from nucliadb.search import predict
from nucliadb.search.api.v1.router import KB_PREFIX, api
from nucliadb.search.search.predict_proxy import PredictProxiedEndpoints, predict_proxy
from nucliadb_models.resource import NucliaDBRoles
from nucliadb_models.search import NucliaDBClientType
from nucliadb_utils.authentication import requires
from nucliadb_utils.exceptions import LimitsExceededError

DESCRIPTION = (
    "Convenience endpoint that proxies requests to the Predict API."
    " It adds the Knowledge Box configuration settings as headers to"
    " the predict API request. Refer to the Predict API documentation"
    " for more details about the request and response models:"
    " https://docs.nuclia.dev/docs/nua-api#tag/Predict"
)


@api.get(
    path=f"/{KB_PREFIX}/{{kbid}}/predict/{{endpoint}}",
    status_code=200,
    summary="Predict API Proxy",
    description=DESCRIPTION,
    response_model=None,
    tags=["Search"],
)
@api.post(
    path=f"/{KB_PREFIX}/{{kbid}}/predict/{{endpoint}}",
    status_code=200,
    summary="Predict API Proxy",
    description=DESCRIPTION,
    response_model=None,
    tags=["Search"],
)
@requires(NucliaDBRoles.READER)
@version(1)
async def predict_proxy_endpoint(
    request: Request,
    kbid: str,
    endpoint: PredictProxiedEndpoints,
    x_nucliadb_user: str = Header(""),
    x_ndb_client: NucliaDBClientType = Header(NucliaDBClientType.API),
    x_forwarded_for: str = Header(""),
) -> Response | StreamingResponse | HTTPClientError:
    if endpoint == PredictProxiedEndpoints.DECISIONS and request.method != "POST":
        raise HTTPException(status_code=405, detail="Method Not Allowed", headers={"Allow": "POST"})

    return await _proxy_predict_request(
        request, kbid, endpoint, x_nucliadb_user, x_ndb_client, x_forwarded_for
    )


@api.post(
    path=f"/{KB_PREFIX}/{{kbid}}/predict/decisions/systemone",
    status_code=200,
    summary="Evaluate decisions using the System One contract",
    response_model=None,
    tags=["Search"],
)
@requires(NucliaDBRoles.READER)
@version(1)
async def predict_systemone_decisions(
    request: Request,
    kbid: str,
    x_nucliadb_user: str = Header(""),
    x_ndb_client: NucliaDBClientType = Header(NucliaDBClientType.API),
    x_forwarded_for: str = Header(""),
) -> Response | StreamingResponse | HTTPClientError:
    return await _proxy_predict_request(
        request,
        kbid,
        PredictProxiedEndpoints.DECISIONS_SYSTEMONE,
        x_nucliadb_user,
        x_ndb_client,
        x_forwarded_for,
    )


async def _proxy_predict_request(
    request: Request,
    kbid: str,
    endpoint: PredictProxiedEndpoints,
    user_id: str,
    client_type: NucliaDBClientType,
    origin: str,
) -> Response | StreamingResponse | HTTPClientError:
    try:
        json_payload = await request.json()
    except json.JSONDecodeError:
        json_payload = None

    try:
        response = await predict_proxy(
            kbid,
            endpoint,
            request.method,
            params=request.query_params,
            json_payload=json_payload,
            headers=dict(request.headers),
            user_id=user_id,
            client_type=client_type,
            origin=origin,
        )

        return response
    except KnowledgeBoxNotFound:
        return HTTPClientError(status_code=404, detail="Knowledge box not found")
    except LimitsExceededError as exc:
        return HTTPClientError(status_code=exc.status_code, detail=exc.detail)
    except predict.ProxiedPredictAPIError as err:
        return HTTPClientError(
            status_code=err.status,
            detail=err.detail,
        )
    except pydantic.ValidationError as err:
        return HTTPClientError(
            status_code=422,
            detail=err.json(),
        )
