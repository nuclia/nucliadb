# Copyright 2021 Bosutech XXI S.L.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Embedded nidx demo backed by SQLite: no PostgreSQL, NATS or nidx service needed.

Starts nidx in-process through ``nidx_binding`` with a SQLite metadata database and a
local-filesystem object store, indexes a few documents (text + vectors), runs keyword and
semantic searches and finally restarts nidx to show that everything persisted on disk.

Requirements (from the repository root):

    pip install maturin grpcio ./nucliadb_protos ./nidx/nidx_protos
    cd nidx/nidx_binding && maturin develop --release

Usage:

    python nidx/nidx_binding/examples/sqlite_demo.py [DATA_DIR]
"""

import shutil
import sys
import tempfile
import uuid
from pathlib import Path

import grpc
import nidx_binding
from nidx_protos.nidx_pb2_grpc import NidxApiStub, NidxSearcherStub
from nidx_protos.nodereader_pb2 import SearchRequest, SearchResponse
from nidx_protos.noderesources_pb2 import (
    IndexParagraph,
    IndexParagraphs,
    Resource,
    ResourceID,
    TextInformation,
    VectorSentence,
    VectorsetSentences,
)
from nidx_protos.nodewriter_pb2 import (
    IndexMessage,
    NewShardRequest,
    TypeMessage,
    VectorIndexConfig,
)

from nucliadb_protos.utils_pb2 import VectorSimilarity

VECTORSET = "toy"
KBID = uuid.uuid4().hex

# Toy 4-dimensional "embeddings": [space, cooking, sports, music]
DOCUMENTS = [
    ("The little prince", "A young prince travels between planets and stars", [0.9, 0.0, 0.1, 0.0]),
    ("Pasta recipes", "How to cook fresh pasta with tomato sauce and basil", [0.0, 0.95, 0.0, 0.05]),
    (
        "Football final",
        "The team won the final match after a dramatic penalty shootout",
        [0.0, 0.0, 1.0, 0.1],
    ),
    (
        "Jazz on the moon",
        "A saxophone concert played for astronauts on a space station",
        [0.6, 0.0, 0.0, 0.8],
    ),
]


class EmbeddedNidx:
    def __init__(self, data_dir: Path):
        segments_dir = data_dir / "segments"
        messages_dir = data_dir / "messages"
        segments_dir.mkdir(parents=True, exist_ok=True)
        messages_dir.mkdir(parents=True, exist_ok=True)
        self.messages_dir = messages_dir

        self.binding = nidx_binding.NidxBinding(
            {
                "METADATA__DATABASE_URL": f"sqlite://{data_dir / 'nidx.db'}",
                # Where index segments are stored (persistent)
                "STORAGE__OBJECT_STORE": "file",
                "STORAGE__FILE_PATH": str(segments_dir),
                # Where the indexer reads the serialized resources to index from
                "INDEXER__OBJECT_STORE": "file",
                "INDEXER__FILE_PATH": str(messages_dir),
                "SEARCHER__METADATA_REFRESH_INTERVAL": "0.5",
            }
        )
        self.api = NidxApiStub(grpc.insecure_channel(f"localhost:{self.binding.api_port}"))
        self.searcher = NidxSearcherStub(
            grpc.insecure_channel(f"localhost:{self.binding.searcher_port}")
        )

    def create_shard(self) -> str:
        request = NewShardRequest(kbid=KBID)
        request.vectorsets_configs[VECTORSET].CopyFrom(
            VectorIndexConfig(similarity=VectorSimilarity.COSINE, vector_dimension=4)
        )
        return self.api.NewShard(request).id

    def index(self, shard_id: str, title: str, body: str, vector: list[float]) -> str:
        rid = uuid.uuid4().hex
        resource = Resource(
            shard_id=shard_id,
            resource=ResourceID(shard_id=shard_id, uuid=rid),
            status=Resource.ResourceStatus.PROCESSED,
        )
        resource.metadata.created.GetCurrentTime()
        resource.metadata.modified.GetCurrentTime()

        for field, text, sentence_vector in (("a/title", title, None), ("a/summary", body, vector)):
            resource.texts[field].CopyFrom(TextInformation(text=text))
            paragraph_id = f"{rid}/{field}/0-{len(text)}"
            paragraph = IndexParagraph(start=0, end=len(text), field=field)
            if sentence_vector is not None:
                paragraph.vectorsets_sentences[VECTORSET].CopyFrom(
                    VectorsetSentences(sentences={paragraph_id: VectorSentence(vector=sentence_vector)})
                )
            resource.paragraphs[field].CopyFrom(IndexParagraphs(paragraphs={paragraph_id: paragraph}))

        # The indexer downloads the resource from the indexer object store
        storage_key = f"{rid}.pb"
        (self.messages_dir / storage_key).write_bytes(resource.SerializeToString())
        message = IndexMessage(
            shard=shard_id,
            resource=rid,
            kbid=KBID,
            typemessage=TypeMessage.CREATION,
            storage_key=storage_key,
        )
        self.binding.index(message.SerializeToString())
        return rid

    def search(self, request: SearchRequest) -> SearchResponse:
        return self.searcher.Search(request)

    def close(self):
        del self.binding


def keyword_search(nidx: EmbeddedNidx, shard_id: str, query: str) -> SearchResponse:
    return nidx.search(
        SearchRequest(shard_ids=[shard_id], body=query, paragraph=True, document=True, result_per_page=5)
    )


def vector_search(nidx: EmbeddedNidx, shard_id: str, vector: list[float]) -> SearchResponse:
    return nidx.search(
        SearchRequest(shard_ids=[shard_id], vector=vector, vectorset=VECTORSET, result_per_page=2)
    )


def print_keyword_results(query: str, response: SearchResponse, titles: dict[str, str]):
    print(f"\nKeyword search {query!r}: {response.paragraph.total} paragraph(s)")
    for result in response.paragraph.results:
        print(f"  [bm25={result.score.bm25:.3f}] {titles[result.uuid]!r} field={result.field}")


def print_vector_results(label: str, response: SearchResponse, titles: dict[str, str]):
    print(f"\nVector search {label}:")
    for doc in response.vector.documents:
        rid = doc.doc_id.id.split("/")[0]
        print(f"  [score={doc.score:.3f}] {titles[rid]!r} ({doc.doc_id.id})")


def main():
    if len(sys.argv) > 1:
        data_dir = Path(sys.argv[1]).resolve()
        cleanup = False
    else:
        data_dir = Path(tempfile.mkdtemp(prefix="nidx-sqlite-demo-"))
        cleanup = True
    print(f"Data directory: {data_dir}")

    try:
        nidx = EmbeddedNidx(data_dir)
        shard_id = nidx.create_shard()
        print(f"Created shard {shard_id}")

        titles = {}
        for title, body, vector in DOCUMENTS:
            rid = nidx.index(shard_id, title, body, vector)
            titles[rid] = title
            print(f"Indexed {title!r} as {rid}")
        nidx.binding.wait_for_sync()

        response = keyword_search(nidx, shard_id, "prince planets")
        print_keyword_results("prince planets", response, titles)
        assert titles[response.paragraph.results[0].uuid] == "The little prince"

        response = keyword_search(nidx, shard_id, "pasta")
        print_keyword_results("pasta", response, titles)
        assert {titles[r.uuid] for r in response.paragraph.results} == {"Pasta recipes"}

        response = vector_search(nidx, shard_id, [0.7, 0.0, 0.0, 0.7])
        print_vector_results("near [space + music]", response, titles)
        assert titles[response.vector.documents[0].doc_id.id.split("/")[0]] == "Jazz on the moon"

        nidx.close()
        print("\nRestarting nidx from the same SQLite database and segment store...")
        db_size = sum(f.stat().st_size for f in data_dir.glob("nidx.db*"))
        print(
            f"nidx.db (+WAL): {db_size} bytes, segments: {len(list((data_dir / 'segments').rglob('*')))} files"
        )

        nidx = EmbeddedNidx(data_dir)
        # The searcher rebuilds its local cache from the persisted segments on startup
        nidx.binding.wait_for_sync()
        response = keyword_search(nidx, shard_id, "football")
        print_keyword_results("football (after restart)", response, titles)
        assert titles[response.paragraph.results[0].uuid] == "Football final"

        response = vector_search(nidx, shard_id, [0.0, 0.1, 0.9, 0.0])
        print_vector_results("near [sports] (after restart)", response, titles)
        assert titles[response.vector.documents[0].doc_id.id.split("/")[0]] == "Football final"

        nidx.close()
        print("\nDemo completed successfully")
    finally:
        if cleanup:
            shutil.rmtree(data_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
