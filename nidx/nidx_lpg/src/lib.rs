//! Tantivy segments for the two named indexes of a labeled property graph.

use std::path::Path;

use anyhow::{Context, Result};
use nidx_tantivy::{
    TantivyIndexer, TantivyMeta, TantivySegmentMetadata,
    index_reader::{DeletionQueryBuilder, open_index_with_deletions},
    utils::json_field_options,
};
use nidx_types::OpenIndexMetadata;
use serde_json::Value;
use tantivy::{
    Index, IndexReader, ReloadPolicy, TantivyDocument, Term,
    directory::MmapDirectory,
    indexer::merge_indices,
    query::{Query, TermSetQuery},
    schema::{FAST, Facet, Field, INDEXED, OwnedValue, STORED, STRING, Schema},
};

pub const NODES: &str = "nodes";
pub const EDGES: &str = "edges";

pub struct Record {
    pub id: i64,
    pub labels: Vec<String>,
    pub properties: Value,
    pub entity: Entity,
}

pub enum Entity {
    Node { taxonomies: Vec<String> },
    Edge { source: i64, destination: i64 },
}

struct Fields {
    schema: Schema,
    id: Field,
    labels: Field,
    properties: Field,
    taxonomies: Field,
    source: Field,
    destination: Field,
}

impl Fields {
    fn new() -> Self {
        let mut builder = Schema::builder();
        let id = builder.add_i64_field("id", INDEXED | FAST | STORED);
        let labels = builder.add_text_field("labels", STRING | FAST | STORED);
        let properties = builder.add_json_field("properties", json_field_options());
        let taxonomies = builder.add_facet_field("taxonomies", STORED);
        let source = builder.add_i64_field("source", INDEXED | FAST | STORED);
        let destination = builder.add_i64_field("destination", INDEXED | FAST | STORED);
        Self {
            schema: builder.build(),
            id,
            labels,
            properties,
            taxonomies,
            source,
            destination,
        }
    }
}

struct DeleteIds(Field);

impl DeletionQueryBuilder for DeleteIds {
    fn query<'a>(&self, keys: impl Iterator<Item = &'a String>) -> Box<dyn Query> {
        Box::new(TermSetQuery::new(
            keys.filter_map(|k| k.parse().ok())
                .map(|id| Term::from_field_i64(self.0, id)),
        ))
    }
}

pub fn index_record(path: &Path, record: Record) -> Result<TantivySegmentMetadata> {
    let fields = Fields::new();
    let mut doc = TantivyDocument::default();
    doc.add_i64(fields.id, record.id);
    for label in record.labels {
        doc.add_text(fields.labels, label);
    }
    anyhow::ensure!(record.properties.is_object(), "properties must be a JSON object");
    doc.add_field_value(fields.properties, &OwnedValue::from(record.properties));
    match record.entity {
        Entity::Node { taxonomies } => {
            for taxonomy in taxonomies {
                anyhow::ensure!(!taxonomy.contains('\0'), "invalid NUL in taxonomy");
                doc.add_facet(fields.taxonomies, Facet::from_text(&taxonomy)?);
            }
        }
        Entity::Edge { source, destination } => {
            doc.add_i64(fields.source, source);
            doc.add_i64(fields.destination, destination);
        }
    }
    let mut writer = TantivyIndexer::new(path.to_path_buf(), fields.schema)?;
    writer.add_document(doc)?;
    writer.finalize()?.context("record produced no segment")
}

fn open(inputs: impl OpenIndexMetadata<TantivyMeta>) -> Result<Index> {
    let fields = Fields::new();
    open_index_with_deletions(fields.schema, inputs, DeleteIds(fields.id))
}

/// A merge with no live documents retires its inputs without publishing a segment.
pub fn merge(path: &Path, inputs: impl OpenIndexMetadata<TantivyMeta>) -> Result<Option<TantivySegmentMetadata>> {
    let index = open(inputs)?;
    if index.searchable_segment_metas()?.iter().all(|s| s.num_docs() == 0) {
        return Ok(None);
    }
    let output = merge_indices(&[index], MmapDirectory::open(path)?)?;
    let segments = output.searchable_segment_metas()?;
    let segment = segments.first().context("missing merged LPG segment")?;
    Ok(Some(TantivySegmentMetadata {
        path: path.to_path_buf(),
        records: segment.num_docs() as usize,
        index_metadata: TantivyMeta {
            segment_id: segment.id().uuid_string(),
        },
    }))
}

pub struct LpgSearcher {
    pub reader: IndexReader,
}

impl LpgSearcher {
    pub fn open(inputs: impl OpenIndexMetadata<TantivyMeta>) -> Result<Self> {
        Ok(Self {
            reader: open(inputs)?
                .reader_builder()
                .reload_policy(ReloadPolicy::Manual)
                .try_into()?,
        })
    }

    pub fn space_usage(&self) -> usize {
        self.reader
            .searcher()
            .space_usage()
            .map_or(0, |s| s.total().get_bytes() as usize)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nidx_types::Seq;
    use tantivy::{collector::Count, query::TermQuery, schema::IndexRecordOption};

    struct Inputs {
        segments: Vec<(TantivySegmentMetadata, Seq)>,
        deletions: Vec<(String, Seq)>,
    }

    impl OpenIndexMetadata<TantivyMeta> for &Inputs {
        fn segments(&self) -> impl DoubleEndedIterator<Item = (TantivySegmentMetadata, Seq)> {
            self.segments.iter().cloned()
        }
        fn deletions(&self) -> impl DoubleEndedIterator<Item = (&String, Seq)> {
            self.deletions.iter().map(|(key, seq)| (key, *seq))
        }
    }

    #[test]
    fn replacement_and_facets_survive_merge() -> Result<()> {
        let mut inputs = Inputs {
            segments: Vec::new(),
            deletions: Vec::new(),
        };
        let dirs = [tempfile::tempdir()?, tempfile::tempdir()?];
        for (i, label) in ["old", "new"].into_iter().enumerate() {
            let seq = Seq::from(i as i64 + 1);
            let segment = index_record(
                dirs[i].path(),
                Record {
                    id: -42,
                    labels: vec![label.into()],
                    properties: serde_json::json!({"weight": 3.5}),
                    entity: Entity::Node {
                        taxonomies: vec!["/parent/child".into()],
                    },
                },
            )?;
            inputs.segments.push((segment, seq));
            inputs.deletions.push(("-42".into(), seq));
        }
        let assert_queries = |inputs: &Inputs| -> Result<()> {
            let searcher = LpgSearcher::open(inputs)?.reader.searcher();
            let schema = Fields::new();
            for (term, expected) in [
                (Term::from_field_text(schema.labels, "old"), 0),
                (Term::from_field_text(schema.labels, "new"), 1),
                (Term::from_facet(schema.taxonomies, &Facet::from("/parent")), 1),
                (Term::from_field_i64(schema.id, -42), 1),
            ] {
                assert_eq!(
                    searcher.search(&TermQuery::new(term, IndexRecordOption::Basic), &Count)?,
                    expected
                );
            }
            Ok(())
        };
        assert_queries(&inputs)?;
        let out = tempfile::tempdir()?;
        let merged = merge(out.path(), &inputs)?.unwrap();
        inputs.segments = vec![(merged, 2_i64.into())];
        assert_queries(&inputs)?;
        inputs.deletions.push(("-42".into(), 3_i64.into()));
        assert!(merge(tempfile::tempdir()?.path(), &inputs)?.is_none());
        Ok(())
    }
}
