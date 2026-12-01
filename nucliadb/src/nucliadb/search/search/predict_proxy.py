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
import base64
import binascii
import json
from enum import Enum
from typing import Any, Type

import aiohttp
from fastapi.datastructures import QueryParams
from fastapi.responses import Response, StreamingResponse
from google.protobuf.message import DecodeError
from multidict import CIMultiDictProxy
from nuclia_models.predict.generative_responses import (
    GenerativeChunk,
    JSONGenerativeResponse,
    ReasoningGenerativeResponse,
    StatusGenerativeResponse,
    TextGenerativeResponse,
)
from pydantic import BaseModel, ValidationError

from nucliadb.common import datamanagers
from nucliadb.common.models_utils import to_proto
from nucliadb.search import logger
from nucliadb.search.predict import (
    NUCLIA_GUARDRAIL_AUDIT_HEADER,
    NUCLIA_LEARNING_ID_HEADER,
    NUCLIA_LEARNING_MODEL_HEADER,
    AnswerStatusCode,
    PredictEngine,
    ProxiedPredictAPIError,
)
from nucliadb.search.search.metrics import PredictChatMetrics
from nucliadb.search.utilities import get_predict
from nucliadb_models.search import (
    NucliaDBClientType,
)
from nucliadb_protos.audit_pb2 import GuardrailAudit
from nucliadb_utils.audit.stream import AuditedChatRequest
from nucliadb_utils.utilities import get_audit


class PredictProxiedEndpoints(str, Enum):
    """
    Enum for the different endpoints that are proxied to the Predict API
    """

    TOKENS = "tokens"
    CHAT = "chat"
    DECISIONS = "decisions"
    DECISIONS_SYSTEMONE = "decisions/systemone"
    REPHRASE = "rephrase"
    RUN_AGENTS_TEXT = "run-agents-text"
    SUMMARIZE = "summarize"
    RERANK = "rerank"
    REMI = "remi"


# We only validate the chat request proactively because it is the sole proxied endpoint
# whose request body is written to NucliaDB-owned audit stream.
request_models: dict[PredictProxiedEndpoints, Type[BaseModel]] = {
    PredictProxiedEndpoints.CHAT: AuditedChatRequest,
}


def validate_json_payload(payload: Any, endpoint: PredictProxiedEndpoints) -> None:
    request_model = request_models.get(endpoint)
    if request_model is not None:
        request_model.model_validate(payload)


ALLOWED_HEADERS = [
    "Accept",  # To allow 'application/x-ndjson' on the /chat endpoint
    "X-show-consumption",  # To show token consumption in the response
]

PREDICT_ANSWER_METRIC = "predict_answer_proxy_metric"


async def predict_proxy(
    kbid: str,
    endpoint: PredictProxiedEndpoints,
    method: str,
    params: QueryParams,
    user_id: str,
    client_type: NucliaDBClientType,
    origin: str,
    json_payload: Any | None = None,
    headers: dict[str, str] = {},
) -> Response | StreamingResponse:
    if not await exists_kb(kbid=kbid):
        raise datamanagers.exceptions.KnowledgeBoxNotFound()

    if json_payload is not None:
        validate_json_payload(json_payload, endpoint)

    predict: PredictEngine = get_predict()
    if predict.onprem and endpoint in (
        PredictProxiedEndpoints.DECISIONS,
        PredictProxiedEndpoints.DECISIONS_SYSTEMONE,
    ):
        raise ProxiedPredictAPIError(status=404, detail="KB-scoped Decisions requires Nuclia Cloud")
    predict_headers = predict.get_predict_headers(kbid)
    user_headers = {k: v for k, v in headers.items() if k.capitalize() in ALLOWED_HEADERS}

    metrics = PredictChatMetrics()
    # Proxy the request to predict API
    predict_response = await predict.make_request(
        method=method,
        url=predict.get_predict_url(endpoint, kbid),
        json=json_payload,
        params=params,
        headers={**user_headers, **predict_headers},
    )

    status_code = predict_response.status

    guardrail_audit = parse_guardrail_audit(predict_response.headers.get(NUCLIA_GUARDRAIL_AUDIT_HEADER))
    should_audit = endpoint == PredictProxiedEndpoints.CHAT and (
        200 <= status_code < 300 or guardrail_audit is not None
    )

    media_type = predict_response.headers.get("Content-Type")
    response: Response | StreamingResponse
    user_query = json_payload.get("question") if json_payload is not None else ""
    if predict_response.headers.get("Transfer-Encoding") == "chunked":
        if should_audit:
            streaming_generator = chat_streaming_generator(
                predict_response=predict_response,
                kbid=kbid,
                user_id=user_id,
                client_type=client_type,
                origin=origin,
                user_query=user_query,
                is_ndjson_stream="json" in (media_type or ""),
                metrics=metrics,
                guardrail_audit=guardrail_audit,
            )
        else:
            streaming_generator = predict_response.content.iter_any()

        response = StreamingResponse(
            content=streaming_generator,
            status_code=status_code,
            media_type=media_type,
        )
    else:
        with metrics.time(PREDICT_ANSWER_METRIC):
            content = await predict_response.read()

        if should_audit:
            if 200 <= status_code < 300:
                try:
                    llm_status_code = int(content[-1:].decode())  # Decode just the last char
                    if llm_status_code != 0:
                        llm_status_code = -llm_status_code
                except ValueError:
                    llm_status_code = -1
                text_answer: bytes | None = content
            else:
                llm_status_code = int(AnswerStatusCode.ERROR.value)
                text_answer = None

            audit_predict_proxy_endpoint(
                predict_response.headers,
                kbid=kbid,
                user_id=user_id,
                user_query=user_query,
                client_type=client_type,
                origin=origin,
                text_answer=text_answer,
                text_reasoning=None,
                generative_answer_time=metrics[PREDICT_ANSWER_METRIC],
                generative_answer_first_chunk_time=None,
                generative_reasoning_first_chunk_time=None,
                status_code=AnswerStatusCode(str(llm_status_code)),
                guardrail_audit=guardrail_audit,
            )

        response = Response(
            content=content,
            status_code=status_code,
            media_type=media_type,
        )

    nuclia_learning_id = predict_response.headers.get("NUCLIA-LEARNING-ID")
    if nuclia_learning_id:
        response.headers["NUCLIA-LEARNING-ID"] = nuclia_learning_id
        response.headers["Access-Control-Expose-Headers"] = "NUCLIA-LEARNING-ID"
    return response


async def exists_kb(kbid: str) -> bool:
    async with datamanagers.with_ro_transaction() as txn:
        return await datamanagers.kb.exists(txn, kbid=kbid)


async def chat_streaming_generator(
    predict_response: aiohttp.ClientResponse,
    kbid: str,
    user_id: str,
    client_type: NucliaDBClientType,
    origin: str,
    user_query: str,
    is_ndjson_stream: bool,
    metrics: PredictChatMetrics,
    guardrail_audit: GuardrailAudit | None,
):
    first = True
    first_reasoning = True
    status_code = AnswerStatusCode.ERROR.value
    text_answer = ""
    text_reasoning = ""
    json_object = None
    with metrics.time(PREDICT_ANSWER_METRIC):
        async for chunk in predict_response.content:
            yield chunk
            if is_ndjson_stream:
                try:
                    parsed_chunk = GenerativeChunk.model_validate_json(chunk).chunk
                    if first and isinstance(
                        parsed_chunk,
                        (TextGenerativeResponse, JSONGenerativeResponse, StatusGenerativeResponse),
                    ):
                        metrics.record_first_chunk_yielded()
                        first = False

                    if isinstance(parsed_chunk, TextGenerativeResponse):
                        text_answer += parsed_chunk.text
                    elif isinstance(parsed_chunk, ReasoningGenerativeResponse):
                        if first_reasoning:
                            metrics.record_first_reasoning_chunk_yielded()
                            first_reasoning = False
                        text_reasoning += parsed_chunk.text
                    elif isinstance(parsed_chunk, JSONGenerativeResponse):
                        json_object = parsed_chunk.object
                    elif isinstance(parsed_chunk, StatusGenerativeResponse):
                        status_code = parsed_chunk.code
                except ValidationError:
                    logger.exception(
                        f"Unexpected item in predict answer stream: {chunk.decode()}",
                        extra={"kbid": kbid},
                    )
            else:
                text_answer += chunk.decode()
                if first:
                    metrics.record_first_chunk_yielded()
                    first = False

    if is_ndjson_stream is False and chunk:  # Ensure chunk is not empty before decoding
        # If response is text the status_code comes at the last chunk of data
        last_chunk = chunk.decode()
        if last_chunk[-1] == "0":
            status_code = "0"
        else:
            status_code = last_chunk[-2:]

    audit_predict_proxy_endpoint(
        headers=predict_response.headers,
        kbid=kbid,
        user_id=user_id,
        user_query=user_query,
        client_type=client_type,
        origin=origin,
        text_answer=text_answer.encode() if json_object is None else json.dumps(json_object).encode(),
        text_reasoning=text_reasoning if text_reasoning else None,
        generative_answer_time=metrics[PREDICT_ANSWER_METRIC],
        generative_answer_first_chunk_time=metrics.get_first_chunk_time(),
        generative_reasoning_first_chunk_time=metrics.get_first_reasoning_chunk_time(),
        status_code=AnswerStatusCode(status_code),
        guardrail_audit=guardrail_audit,
    )


def audit_predict_proxy_endpoint(
    headers: CIMultiDictProxy,
    kbid: str,
    user_id: str,
    user_query: str,
    client_type: NucliaDBClientType,
    origin: str,
    text_answer: bytes | None,
    text_reasoning: str | None,
    generative_answer_time: float,
    generative_answer_first_chunk_time: float | None,
    generative_reasoning_first_chunk_time: float | None,
    status_code: AnswerStatusCode,
    guardrail_audit: GuardrailAudit | None,
):
    maybe_audit_chat(
        kbid=kbid,
        user_id=user_id,
        client_type=client_type,
        origin=origin,
        user_query=user_query,
        rephrased_query=None,
        retrieval_rephrase_query=None,
        learning_id=headers.get(NUCLIA_LEARNING_ID_HEADER),
        model=headers.get(NUCLIA_LEARNING_MODEL_HEADER),
        text_answer=text_answer,
        text_reasoning=text_reasoning,
        generative_answer_time=generative_answer_time,
        generative_answer_first_chunk_time=generative_answer_first_chunk_time or 0,
        generative_reasoning_first_chunk_time=generative_reasoning_first_chunk_time,
        status_code=status_code,
        guardrail_audit=guardrail_audit,
    )


def maybe_audit_chat(
    *,
    kbid: str,
    user_id: str,
    client_type: NucliaDBClientType,
    origin: str,
    generative_answer_time: float,
    generative_answer_first_chunk_time: float,
    generative_reasoning_first_chunk_time: float | None,
    user_query: str,
    rephrased_query: str | None,
    retrieval_rephrase_query: str | None,
    text_answer: bytes | None,
    text_reasoning: str | None,
    status_code: AnswerStatusCode,
    learning_id: str | None,
    model: str | None,
    guardrail_audit: GuardrailAudit | None,
):
    audit = get_audit()
    if audit is None:
        return

    audit_answer = parse_audit_answer(text_answer, status_code)

    audit.chat(
        kbid,
        user_id,
        to_proto.client_type(client_type),
        origin,
        question=user_query,
        generative_answer_time=generative_answer_time,
        generative_answer_first_chunk_time=generative_answer_first_chunk_time,
        generative_reasoning_first_chunk_time=generative_reasoning_first_chunk_time,
        rephrase_time=None,
        rephrased_question=rephrased_query,
        retrieval_rephrased_question=retrieval_rephrase_query,
        chat_context=[],
        retrieved_context=[],
        answer=audit_answer,
        reasoning=text_reasoning,
        learning_id=learning_id,
        status_code=int(status_code.value),
        model=model,
        guardrail=guardrail_audit,
    )


def parse_audit_answer(
    raw_text_answer: bytes | None,
    status_code: AnswerStatusCode,
) -> str | None:
    if raw_text_answer is None:
        return None
    if status_code == AnswerStatusCode.NO_CONTEXT or status_code == AnswerStatusCode.NO_RETRIEVAL_DATA:
        # We don't want to audit "Not enough context to answer this." and instead set a None.
        return None
    return raw_text_answer.decode()


def parse_guardrail_audit(value: str | None) -> GuardrailAudit | None:
    if value is None:
        return None
    try:
        return GuardrailAudit.FromString(base64.urlsafe_b64decode(value))
    except (binascii.Error, DecodeError):
        logger.exception("Invalid Guardrail audit metadata returned by Predict")
        return None
