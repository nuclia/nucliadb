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
from unittest import mock
from unittest.mock import Mock

import pytest
from starlette.requests import Request

from nucliadb.models.responses import HTTPClientError
from nucliadb.search import predict
from nucliadb.search.api.v1.predict_proxy import predict_proxy_endpoint
from nucliadb.search.app import application
from nucliadb.search.search.predict_proxy import PredictProxiedEndpoints
from nucliadb_models.resource import NucliaDBRoles
from nucliadb_utils.exceptions import LimitsExceededError
from tests.ndbfixtures.utils import create_api_client_factory
from tests.utils.aiohttp_session import get_mocked_session

MODULE = "nucliadb.search.api.v1.predict_proxy"
make_client = create_api_client_factory(application)


@pytest.mark.parametrize(
    "endpoint,payload",
    [
        (
            "remi",
            {
                "user_id": "test-user",
                "question": "What is the capital of France?",
                "answer": "Paris.",
                "contexts": ["Paris is the capital of France."],
            },
        ),
        (
            "decisions",
            {
                "model": "gpt-6-luna-decisions",
                "input": "Where is my order?",
                "questions": [
                    {
                        "type": "choice",
                        "instructions": "Select the matching category.",
                        "choices": [{"value": "orders"}, {"value": "FALLBACK"}],
                    }
                ],
            },
        ),
        (
            "decisions/systemone",
            {
                "model": "progress-decision-1.0",
                "state": {"question": "Where is my order?"},
                "questions": {
                    "route": {
                        "type": "choice",
                        "instructions": "Select the matching category.",
                        "criteria": {"orders": "Order questions", "fallback": "Other questions"},
                    }
                },
            },
        ),
    ],
)
async def test_predict_proxy_sends_authenticated_account(endpoint, payload):
    kbid = "bc717c30-010f-490f-ad22-b8ecbbeb4587"
    engine = predict.PredictEngine(cluster_url="http://predict", onprem=False)
    engine.session = get_mocked_session(
        "POST",
        200,
        read='{"context_relevance":[5],"groundedness":[5]}',
        headers={"Content-Type": "application/json"},
        context_manager=False,
    )
    with (
        mock.patch("nucliadb.search.search.predict_proxy.exists_kb", return_value=True),
        mock.patch("nucliadb.search.search.predict_proxy.get_predict", return_value=engine),
    ):
        async with make_client(
            roles=[NucliaDBRoles.READER],
            extra_headers={
                "X-NUCLIADB-ACCOUNT": "authenticated-account",
                "X-STF-ACCOUNT": "untrusted-account",
            },
        ) as client:
            response = await client.post(
                f"/kb/{kbid}/predict/{endpoint}",
                json=payload,
            )

    assert response.status_code == 200
    assert (
        engine.session.post.call_args.kwargs["url"] == f"http://predict/api/internal/predict/{endpoint}"
    )
    assert engine.session.post.call_args.kwargs["json"] == payload
    assert engine.session.post.call_args.kwargs["headers"] == {
        "X-STF-KBID": kbid,
        "X-STF-ACCOUNT": "authenticated-account",
        "accept": "*/*",
    }


@pytest.mark.parametrize("endpoint", ["decisions", "decisions/systemone"])
@pytest.mark.parametrize("method,expected_status", [("GET", 405), ("POST", 404)])
async def test_decisions_proxy_does_not_call_predict_onprem(endpoint, method, expected_status):
    engine = predict.DummyPredictEngine()
    with (
        mock.patch("nucliadb.search.search.predict_proxy.exists_kb", return_value=True),
        mock.patch("nucliadb.search.search.predict_proxy.get_predict", return_value=engine),
        mock.patch.object(engine, "make_request") as make_request,
    ):
        async with make_client(roles=[NucliaDBRoles.READER]) as client:
            response = await client.request(
                method,
                f"/kb/bc717c30-010f-490f-ad22-b8ecbbeb4587/predict/{endpoint}",
            )

    assert response.status_code == expected_status
    if method == "GET":
        assert response.headers["Allow"] == "POST"
    make_request.assert_not_called()


async def test_predict_proxy_rejects_unknown_nested_endpoint(predict_proxy):
    async with make_client(roles=[NucliaDBRoles.READER]) as client:
        response = await client.post(
            "/kb/bc717c30-010f-490f-ad22-b8ecbbeb4587/predict/decisions/unknown"
        )

    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["path", "endpoint"]
    predict_proxy.assert_not_called()


class DummyTestRequest(Request):
    @property
    def auth(self):
        return Mock(scopes=["READER"])

    @property
    def user(self):
        return Mock(display_name="username")

    async def json(self):
        raise json.JSONDecodeError("test", "test", 0)


@pytest.fixture(scope="function")
def dummy_request():
    return DummyTestRequest(
        scope={
            "type": "http",
            "http_version": "1.1",
            "method": "GET",
            "headers": [],
            "query_string": "",
        }
    )


@pytest.fixture(scope="function")
def predict_proxy():
    with mock.patch(f"{MODULE}.predict_proxy") as mocked:
        yield mocked


@pytest.mark.parametrize(
    "predict_error,http_error_response",
    [
        (
            LimitsExceededError(402, "over the quota"),
            HTTPClientError(status_code=402, detail="over the quota"),
        ),
        (
            predict.ProxiedPredictAPIError(status=500, detail="Temporary error"),
            HTTPClientError(
                status_code=500,
                detail="Temporary error",
            ),
        ),
    ],
)
async def test_predict_proxy_endpoint_error_handling(
    predict_proxy,
    predict_error,
    http_error_response,
    dummy_request,
):
    predict_proxy.side_effect = predict_error
    response = await predict_proxy_endpoint(
        request=dummy_request,
        kbid="kbid",
        endpoint=PredictProxiedEndpoints.CHAT,
    )
    assert response.status_code == http_error_response.status_code
