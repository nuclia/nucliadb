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

from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from nidx_protos import nodereader_pb2, noderesources_pb2

from nucliadb.common.ids import ParagraphId
from nucliadb.common.settings import ResourceReadSettings
from nucliadb.models.internal.augment import AugmentedParagraph
from nucliadb.search.augmentor.models import ResourceHydrationOptions, TextBlockHydrationOptions
from nucliadb.search.search.find_merge import build_find_response
from nucliadb.search.search.query_parser.models import (
    KeywordQuery,
    Query,
    ReciprocalRankFusion,
    SemanticQuery,
    UnitRetrieval,
)
from nucliadb.search.search.rerankers import PredictReranker
from nucliadb.search.search.retrieval import text_block_search
from nucliadb_models.internal.predict import RerankModel, RerankResponse
from nucliadb_models.resource import Resource
from nucliadb_models.search import SCORE_TYPE, ResourceProperties


@pytest.mark.parametrize(("configured_limit", "expected_limit"), [(None, 30), ("2", 2)])
async def test_find_post_index_search(
    expected_find_response: dict[str, Any],
    predict_mock: AsyncMock,
    monkeypatch: pytest.MonkeyPatch,
    configured_limit: str | None,
    expected_limit: int,
) -> None:
    if configured_limit is None:
        monkeypatch.delenv("FIND_MAX_CONCURRENT_HYDRATION_OPERATIONS", raising=False)
    else:
        monkeypatch.setenv("FIND_MAX_CONCURRENT_HYDRATION_OPERATIONS", configured_limit)

    query = "How should I validate this?"
    search_response = nodereader_pb2.SearchResponse(
        shard_ids=["my-queried-shard"],
        paragraph=nodereader_pb2.ParagraphSearchResponse(
            total=1,
            results=[
                nodereader_pb2.ParagraphResult(
                    uuid="rid-1",
                    field="/f/field-a",
                    start=10,
                    end=20,
                    index=3,
                    paragraph="rid-1/f/field-a/10-20",
                    score=nodereader_pb2.ResultScore(
                        bm25=1.125,
                    ),
                    labels=["/a/title"],
                ),
                nodereader_pb2.ParagraphResult(
                    uuid="rid-2",
                    field="/f/field-b",
                    split="subfield-x",
                    start=100,
                    end=150,
                    index=0,
                    paragraph="rid-2/f/field-b/subfield-x/100-150",
                    score=nodereader_pb2.ResultScore(
                        bm25=0.64,
                    ),
                ),
                nodereader_pb2.ParagraphResult(
                    uuid="rid-2",
                    field="/f/field-b",
                    split="subfield-y",
                    start=0,
                    end=17,
                    index=10,
                    paragraph="rid-2/f/field-b/subfield-y/0-17",
                    score=nodereader_pb2.ResultScore(
                        bm25=0.7025,
                    ),
                    metadata=noderesources_pb2.ParagraphMetadata(
                        position=noderesources_pb2.Position(
                            index=2, start=0, end=17, page_number=10, in_page=True
                        ),
                        page_with_visual=True,
                        representation=noderesources_pb2.Representation(
                            is_a_table=True,
                            file="myfile.pdf",
                        ),
                    ),
                ),
            ],
            query=query,
            next_page=False,
        ),
        vector=nodereader_pb2.VectorSearchResponse(
            documents=[
                nodereader_pb2.DocumentScored(
                    doc_id=nodereader_pb2.DocumentVectorIdentifier(
                        id="rid-3/t/field-c/5/0-30",
                    ),
                    score=1.5,
                    labels=["u/link", "/k/text"],
                    metadata=noderesources_pb2.SentenceMetadata(
                        position=noderesources_pb2.Position(index=5, start=0, end=30)
                    ),
                ),
                nodereader_pb2.DocumentScored(
                    doc_id=nodereader_pb2.DocumentVectorIdentifier(
                        id="rid-2/f/field-b/subfield-y/10/0-17",
                    ),
                    score=0.89,
                    metadata=noderesources_pb2.SentenceMetadata(
                        position=noderesources_pb2.Position(index=10, start=0, end=17)
                    ),
                ),
            ],
        ),
    )

    async def mock_augment_resources(kbid: str, given: list[str], *args, **kwargs):
        return {rid: Resource(id=rid) for rid in given}

    async def mock_augment_paragraph(kbid: str, paragraph_id: ParagraphId, select, metadata):
        return AugmentedParagraph(
            id=paragraph_id,
            text="extracted text",
            position=None,
            source_image_path=None,
            table_image_path=None,
            page_preview_path=None,
            related=None,
        )

    async def fake_reranking(
        kbid: str, item: RerankModel, timeout: float | None = None
    ) -> RerankResponse:
        return RerankResponse(
            context_scores={
                "rid-2/f/field-b/subfield-y/0-17": 10,
                "rid-3/t/field-c/0-30": 8,
                "rid-1/f/field-a/10-20": 4,
                "rid-2/f/field-b/subfield-x/100-150": 1,
            }
        )

    retrieval = UnitRetrieval(
        query=Query(
            keyword=KeywordQuery(
                query=query,
                is_synonyms_query=False,
                min_score=0.2,
            ),
            semantic=SemanticQuery(
                query=[1, 2, 3],  # unused
                vectorset="my-model",  # unused
                min_score=0.4,
            ),
        ),
        top_k=20,
        rank_fusion=ReciprocalRankFusion(window=20),
    )

    with (
        patch("nucliadb.search.search.retrieval.convert_retrieval_to_proto"),
        patch("nucliadb.search.search.retrieval.nidx_query", return_value=search_response),
    ):
        text_blocks, _, _, _ = await text_block_search("kbid", retrieval)

    with (
        patch("nucliadb.search.search.find_merge.resource_read_settings", ResourceReadSettings()),
        patch("nucliadb.search.search.find.get_external_index_manager", return_value=None),
        patch(
            "nucliadb.search.search.find_merge.augment_resources_deep",
            side_effect=mock_augment_resources,
        ) as resource_hydration,
        patch(
            "nucliadb.search.augmentor.augmentor.augment_paragraph",
            side_effect=mock_augment_paragraph,
        ),
        patch("nucliadb.search.augmentor.augmentor.extracted_texts"),
        patch.object(predict_mock, "rerank", AsyncMock(side_effect=fake_reranking)),
    ):
        resource_hydration_options = ResourceHydrationOptions(
            show=[ResourceProperties.BASIC], extracted=[], field_type_filter=[]
        )
        text_block_hydration_options = TextBlockHydrationOptions(highlight=True, ematches=[])
        find_response = await build_find_response(
            search_response,
            text_blocks,
            search_response.graph,
            retrieval=retrieval,
            kbid="kbid",
            query=query,
            rephrased_query=None,
            resource_hydration_options=resource_hydration_options,
            text_block_hydration_options=text_block_hydration_options,
            reranker=PredictReranker(window=20),
        )
        resp = find_response.model_dump()
        assert expected_find_response == resp

    before_rerank, after_rerank = resource_hydration.await_args_list
    semaphore = before_rerank.kwargs["concurrency_control"]
    assert after_rerank.kwargs["concurrency_control"] is semaphore
    for _ in range(expected_limit):
        assert not semaphore.locked()
        await semaphore.acquire()
    assert semaphore.locked()


@pytest.fixture
def expected_find_response():
    """This is the expected find response previous to a refactor on
    find_merge.py code.

    Resource ids have been fixed, as there was a bug on resource id setting
    fixed by resource metadata serialization (which we aren't mocking)
    """
    yield {
        "autofilters": [],
        "best_matches": [
            "rid-2/f/field-b/subfield-y/0-17",
            "rid-3/t/field-c/0-30",
            "rid-1/f/field-a/10-20",
            "rid-2/f/field-b/subfield-x/100-150",
        ],
        "min_score": {"bm25": 0.2, "semantic": 0.4},
        "next_page": False,
        "nodes": None,
        "page_number": 0,
        "page_size": 20,
        "query": "How should I validate this?",
        "rephrased_query": None,
        "relations": {"entities": {}},
        "resources": {
            "rid-1": {
                "computedmetadata": None,
                "created": None,
                "data": None,
                "extra": None,
                "fieldmetadata": None,
                "fields": {
                    "/f/field-a": {
                        "paragraphs": {
                            "rid-1/f/field-a/10-20": {
                                "fuzzy_result": False,
                                "id": "rid-1/f/field-a/10-20",
                                "is_a_table": False,
                                "labels": ["/a/title"],
                                "order": 2,
                                "page_with_visual": False,
                                "position": {
                                    "end": 20,
                                    "end_seconds": [],
                                    "index": 0,
                                    "page_number": 0,
                                    "start": 10,
                                    "start_seconds": [],
                                },
                                "reference": None,
                                "relevant_relations": None,
                                "score": 4.0,
                                "score_type": SCORE_TYPE.RERANKER,
                                "text": "extracted text",
                            }
                        }
                    }
                },
                "hidden": None,
                "icon": None,
                "id": "rid-1",
                "last_account_seq": None,
                "last_seqid": None,
                "metadata": None,
                "modified": None,
                "origin": None,
                "queue": None,
                "relations": None,
                "security": None,
                "slug": None,
                "summary": None,
                "thumbnail": None,
                "title": None,
                "usermetadata": None,
            },
            "rid-2": {
                "computedmetadata": None,
                "created": None,
                "data": None,
                "extra": None,
                "fieldmetadata": None,
                "fields": {
                    "/f/field-b": {
                        "paragraphs": {
                            "rid-2/f/field-b/subfield-x/100-150": {
                                "fuzzy_result": False,
                                "id": "rid-2/f/field-b/subfield-x/100-150",
                                "is_a_table": False,
                                "labels": [],
                                "order": 3,
                                "page_with_visual": False,
                                "position": {
                                    "end": 150,
                                    "end_seconds": [],
                                    "index": 0,
                                    "page_number": 0,
                                    "start": 100,
                                    "start_seconds": [],
                                },
                                "reference": None,
                                "relevant_relations": None,
                                "score": 1.0,
                                "score_type": SCORE_TYPE.RERANKER,
                                "text": "extracted text",
                            },
                            "rid-2/f/field-b/subfield-y/0-17": {
                                "fuzzy_result": False,
                                "id": "rid-2/f/field-b/subfield-y/0-17",
                                "is_a_table": True,
                                "labels": [],
                                "order": 0,
                                "page_with_visual": True,
                                "position": {
                                    "end": 17,
                                    "end_seconds": [],
                                    "index": 2,
                                    "page_number": 10,
                                    "start": 0,
                                    "start_seconds": [],
                                },
                                "reference": "myfile.pdf",
                                "relevant_relations": None,
                                "score": 10.0,
                                "score_type": SCORE_TYPE.RERANKER,
                                "text": "extracted text",
                            },
                        }
                    }
                },
                "hidden": None,
                "icon": None,
                "id": "rid-2",
                "last_account_seq": None,
                "last_seqid": None,
                "metadata": None,
                "modified": None,
                "origin": None,
                "queue": None,
                "relations": None,
                "security": None,
                "slug": None,
                "summary": None,
                "thumbnail": None,
                "title": None,
                "usermetadata": None,
            },
            "rid-3": {
                "computedmetadata": None,
                "created": None,
                "data": None,
                "extra": None,
                "fieldmetadata": None,
                "fields": {
                    "/t/field-c": {
                        "paragraphs": {
                            "rid-3/t/field-c/0-30": {
                                "fuzzy_result": False,
                                "id": "rid-3/t/field-c/0-30",
                                "is_a_table": False,
                                "labels": ["u/link", "/k/text"],
                                "order": 1,
                                "page_with_visual": False,
                                "position": {
                                    "end": 30,
                                    "end_seconds": [],
                                    "index": 5,
                                    "page_number": 0,
                                    "start": 0,
                                    "start_seconds": [],
                                },
                                "reference": None,
                                "relevant_relations": None,
                                "score": 8.0,
                                "score_type": SCORE_TYPE.RERANKER,
                                "text": "extracted text",
                            }
                        }
                    }
                },
                "hidden": None,
                "icon": None,
                "id": "rid-3",
                "last_account_seq": None,
                "last_seqid": None,
                "metadata": None,
                "modified": None,
                "origin": None,
                "queue": None,
                "relations": None,
                "security": None,
                "slug": None,
                "summary": None,
                "thumbnail": None,
                "title": None,
                "usermetadata": None,
            },
        },
        "shards": None,
        "total": 1,
        "metrics": None,
        "search_after": None,
    }
