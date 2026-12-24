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
#
"""End-to-end embedded nidx demo backed by SQLite + local file object stores.

Usage:
    .venv/bin/python nidx/nidx_binding/examples/sqlite_demo.py [DATA_DIR]
"""

from __future__ import annotations

import shutil
import sys
import tempfile
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

import grpc
import nidx_binding
from google.protobuf.timestamp_pb2 import Timestamp
from nidx_protos.nidx_pb2 import ExtractedTextsRequest
from nidx_protos.nidx_pb2_grpc import NidxApiStub, NidxSearcherStub
from nidx_protos.nodereader_pb2 import SearchRequest
from nidx_protos.noderesources_pb2 import (
    IndexMetadata,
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
    VectorType,
)

from nucliadb_protos.utils_pb2 import VectorSimilarity

VECTORSET_NAME = "demo_3d"
VECTOR_DIM = 3


@dataclass(frozen=True)
class SampleDoc:
    rid: str
    title: str
    summary: str
    vector: list[float]


def build_settings(data_dir: Path) -> dict[str, str]:
    messages_dir = data_dir / "messages"
    segments_dir = data_dir / "segments"
    messages_dir.mkdir(parents=True, exist_ok=True)
    segments_dir.mkdir(parents=True, exist_ok=True)
    db_path = data_dir / "nidx.db"
    return {
        "METADATA__DATABASE_URL": f"sqlite://{db_path}",
        "INDEXER__OBJECT_STORE": "file",
        "INDEXER__FILE_PATH": str(messages_dir),
        "STORAGE__OBJECT_STORE": "file",
        "STORAGE__FILE_PATH": str(segments_dir),
        "SEARCHER__METADATA_REFRESH_INTERVAL": "0.2",
    }


def build_resource(shard_id: str, doc: SampleDoc) -> Resource:
    now_ts = Timestamp(seconds=int(time.time()))
    title_para_id = f"{doc.rid}/a/title/0-{len(doc.title)}"
    summary_para_id = f"{doc.rid}/a/summary/0-{len(doc.summary)}"

    summary_paragraph = IndexParagraph(
        start=0,
        end=len(doc.summary),
        field="a/summary",
        vectorsets_sentences={
            VECTORSET_NAME: VectorsetSentences(
                sentences={
                    summary_para_id: VectorSentence(vector=doc.vector),
                }
            )
        },
    )

    return Resource(
        shard_id=shard_id,
        resource=ResourceID(shard_id=shard_id, uuid=doc.rid),
        status=Resource.PROCESSED,
        metadata=IndexMetadata(created=now_ts, modified=now_ts),
        labels=["/s/p/en"],
        texts={
            "a/title": TextInformation(text=doc.title),
            "a/summary": TextInformation(text=doc.summary),
        },
        paragraphs={
            "a/title": IndexParagraphs(
                paragraphs={
                    title_para_id: IndexParagraph(
                        start=0,
                        end=len(doc.title),
                        field="a/title",
                    )
                }
            ),
            "a/summary": IndexParagraphs(paragraphs={summary_para_id: summary_paragraph}),
        },
    )


def parse_vector_doc_id(doc_id: str) -> ExtractedTextsRequest.ParagraphId:
    # Format: {rid}/{field_type}/{field_name}/{start}-{end}
    rid, field_type, field_name, span = doc_id.split("/")
    start_str, end_str = span.split("-")
    return ExtractedTextsRequest.ParagraphId(
        rid=rid,
        field_type=field_type,
        field_name=field_name,
        paragraph_start=int(start_str),
        paragraph_end=int(end_str),
    )


def run_searches_and_assert(
    searcher_port: int,
    shard_id: str,
    docs: list[SampleDoc],
    phase: str,
) -> None:
    print(f"\n=== Running searches ({phase}) ===")
    with grpc.insecure_channel(f"localhost:{searcher_port}") as channel:
        searcher = NidxSearcherStub(channel)

        # 1. Keyword search
        keyword_query = "volcanic"
        kw_response = searcher.Search(
            SearchRequest(
                shard_ids=[shard_id],
                body=keyword_query,
                paragraph=True,
                document=True,
                result_per_page=10,
            )
        )
        kw_paragraphs = list(kw_response.paragraph.results)
        assert len(kw_paragraphs) >= 1, f"{phase}: expected keyword results for {keyword_query!r}"
        assert kw_paragraphs[0].uuid == docs[1].rid, (
            f"{phase}: expected top keyword hit {docs[1].rid}, got {kw_paragraphs[0].uuid}"
        )

        kw_paragraph_ids = []
        for para in kw_paragraphs:
            field_type, field_name = para.field.lstrip("/").split("/", 1)
            kw_paragraph_ids.append(
                ExtractedTextsRequest.ParagraphId(
                    rid=para.uuid,
                    field_type=field_type,
                    field_name=field_name,
                    paragraph_start=para.start,
                    paragraph_end=para.end,
                )
            )
        kw_texts = searcher.ExtractedTexts(
            ExtractedTextsRequest(shard_id=shard_id, paragraph_ids=kw_paragraph_ids)
        )
        assert len(kw_texts.paragraphs) == len(kw_paragraph_ids), (
            f"{phase}: expected {len(kw_paragraph_ids)} keyword extracted texts, got {len(kw_texts.paragraphs)}"
        )
        print(f"Keyword search for {keyword_query!r} -> {len(kw_paragraphs)} hit(s):")
        for pid, text in kw_texts.paragraphs.items():
            print(f"  [{pid}] {text}")
            assert "volcanic" in text.lower(), f"{phase}: expected 'volcanic' in {text!r}"

        # 2. Vector search (query closest to docs[2]: marine biology)
        vec_response = searcher.Search(
            SearchRequest(
                shard_ids=[shard_id],
                vectorset=VECTORSET_NAME,
                vector=[0.0, 0.0, 1.0],
                result_per_page=3,
            )
        )
        vec_docs = list(vec_response.vector.documents)
        assert len(vec_docs) == len(docs), (
            f"{phase}: expected {len(docs)} vector hits, got {len(vec_docs)}"
        )
        top_doc_id = vec_docs[0].doc_id.id
        assert top_doc_id.startswith(docs[2].rid), (
            f"{phase}: expected top vector hit {docs[2].rid}, got {top_doc_id}"
        )

        vec_paragraph_ids = [parse_vector_doc_id(hit.doc_id.id) for hit in vec_docs]
        vec_texts = searcher.ExtractedTexts(
            ExtractedTextsRequest(shard_id=shard_id, paragraph_ids=vec_paragraph_ids)
        )
        assert len(vec_texts.paragraphs) == len(vec_docs), (
            f"{phase}: expected {len(vec_docs)} vector extracted texts, got {len(vec_texts.paragraphs)}"
        )
        print("Vector search for [0.0, 0.0, 1.0] -> ranked hits:")
        for hit in vec_docs:
            text = vec_texts.paragraphs[hit.doc_id.id]
            print(f"  score={hit.score:.4f} [{hit.doc_id.id}] {text}")
        top_text = vec_texts.paragraphs[top_doc_id]
        assert top_text == docs[2].summary, f"{phase}: unexpected top vector text: {top_text!r}"


def persisted_stats(data_dir: Path) -> tuple[int, int]:
    db_files = [
        data_dir / "nidx.db",
        data_dir / "nidx.db-wal",
        data_dir / "nidx.db-shm",
    ]
    total_db_bytes = sum(p.stat().st_size for p in db_files if p.exists())
    segments_dir = data_dir / "segments" / "segment"
    segment_count = sum(1 for p in segments_dir.iterdir() if p.is_file()) if segments_dir.exists() else 0
    return total_db_bytes, segment_count


def main() -> None:
    managed_temp_dir: Path | None = None
    if len(sys.argv) > 1:
        data_dir = Path(sys.argv[1]).resolve()
        data_dir.mkdir(parents=True, exist_ok=True)
    else:
        managed_temp_dir = Path(tempfile.mkdtemp(prefix="nidx_sqlite_demo_"))
        data_dir = managed_temp_dir

    try:
        settings = build_settings(data_dir)
        print(f"Using data directory: {data_dir}")
        print(f"SQLite metadata URL:  {settings['METADATA__DATABASE_URL']}")

        docs = [
            SampleDoc(
                rid=uuid.uuid4().hex,
                title="Orbital Mechanics Primer",
                summary="Satellites maintain stable orbits by balancing gravitational attraction and tangential velocity.",
                vector=[1.0, 0.0, 0.0],
            ),
            SampleDoc(
                rid=uuid.uuid4().hex,
                title="Icelandic Geology Notes",
                summary="Volcanic basalt plateaus and geothermal vents shape the central highlands of Iceland.",
                vector=[0.0, 1.0, 0.0],
            ),
            SampleDoc(
                rid=uuid.uuid4().hex,
                title="Deep-Sea Coral Reefs",
                summary="Cold-water coral ecosystems thrive along continental shelves far below sunlit ocean layers.",
                vector=[0.0, 0.0, 1.0],
            ),
        ]

        # Session 1: start embedded nidx, create shard, index documents, search
        binding = nidx_binding.NidxBinding(settings)
        kbid = str(uuid.uuid4())
        with grpc.insecure_channel(f"localhost:{binding.api_port}") as api_channel:
            api = NidxApiStub(api_channel)
            created = api.NewShard(
                NewShardRequest(
                    kbid=kbid,
                    vectorsets_configs={
                        VECTORSET_NAME: VectorIndexConfig(
                            similarity=VectorSimilarity.DOT,
                            normalize_vectors=True,
                            vector_type=VectorType.DENSE_F32,
                            vector_dimension=VECTOR_DIM,
                        )
                    },
                )
            )
            shard_id = created.id
        print(f"Created shard {shard_id} for kbid {kbid}")

        messages_dir = Path(settings["INDEXER__FILE_PATH"])
        for txid, doc in enumerate(docs, start=1):
            resource = build_resource(shard_id, doc)
            storage_key = f"msg/{doc.rid}.pb"
            msg_path = messages_dir / storage_key
            msg_path.parent.mkdir(parents=True, exist_ok=True)
            msg_path.write_bytes(resource.SerializeToString())

            index_msg = IndexMessage(
                shard=shard_id,
                txid=txid,
                resource=doc.rid,
                typemessage=TypeMessage.CREATION,
                storage_key=storage_key,
                kbid=kbid,
            )
            seq = binding.index(index_msg.SerializeToString())
            print(f"Indexed document {doc.rid} ({doc.title!r}) at seq={seq}")

        binding.wait_for_sync()
        run_searches_and_assert(binding.searcher_port, shard_id, docs, phase="before restart")

        # Close and inspect persisted state on disk
        binding.close()
        total_db_bytes, segment_count = persisted_stats(data_dir)
        print(
            f"\nClosed NidxBinding. Persisted SQLite DB (+WAL/SHM): {total_db_bytes} bytes, "
            f"segments on disk: {segment_count}"
        )
        assert total_db_bytes > 0, "Expected non-empty SQLite DB on disk"
        assert segment_count > 0, "Expected persisted segments on disk"

        # Session 2: restart from the same directory and verify persistence
        restarted = nidx_binding.NidxBinding(settings)
        try:
            restarted.wait_for_sync()
            run_searches_and_assert(restarted.searcher_port, shard_id, docs, phase="after restart")
        finally:
            restarted.close()

        print("\nSQLite embedded demo passed (including full restart persistence)!")
    finally:
        if managed_temp_dir is not None:
            shutil.rmtree(managed_temp_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
