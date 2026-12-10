// Copyright 2021 Bosutech XXI S.L.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//

use std::{collections::HashSet, fs::File, io::BufWriter, path::Path, sync::Arc};

use fst::{IntoStreamer, Map, Streamer};
use memmap2::{Mmap, MmapOptions};

use crate::VectorR;

use super::map::{InvertedMapReader, InvertedMapWriter};

/// A full inverted index mapping from keys to set of vector_ids (stored in a map file)
pub struct FstIndexWriter<'a> {
    writer: fst::MapBuilder<BufWriter<File>>,
    map_writer: &'a mut InvertedMapWriter,
}

impl<'a> FstIndexWriter<'a> {
    pub fn new(path: &Path, map_writer: &'a mut InvertedMapWriter) -> VectorR<Self> {
        Ok(Self {
            writer: fst::MapBuilder::new(BufWriter::new(File::create(path)?))?,
            map_writer,
        })
    }

    /// Insert a key to this index. This method must be called with keys sorted
    pub fn write(&mut self, key: &[u8], vector_ids: &[u32]) -> VectorR<()> {
        let map_pos = self.map_writer.write(vector_ids)?;

        Ok(self.writer.insert(key, map_pos)?)
    }

    pub fn finish(self) -> VectorR<()> {
        self.writer.finish()?;
        Ok(())
    }
}

pub struct FstIndexReader {
    fst: Map<Mmap>,
    map_reader: Arc<InvertedMapReader>,
}

impl FstIndexReader {
    pub fn open(path: &Path, map_reader: Arc<InvertedMapReader>, prewarm: bool) -> VectorR<Self> {
        let mut options = MmapOptions::new();
        if prewarm {
            options.populate();
        }

        Ok(Self {
            fst: Map::new(unsafe { options.map(&File::open(path)?)? })?,
            map_reader,
        })
    }

    /// Gets a set of vector ids given the index key
    pub fn get(&self, key: &[u8]) -> Option<Vec<u32>> {
        self.fst.get(key).map(|pos| self.map_reader.get(pos))
    }

    /// Gets a set of vector ids given a key prefix
    pub fn get_prefix(&self, key: &[u8]) -> HashSet<u32> {
        let mut results = HashSet::new();
        self.for_each_prefix(key, |id| {
            results.insert(id);
        });
        results
    }

    /// Calls `f` with every vector id under a key prefix. A bounded range
    /// stream seeks directly to the prefix, unlike a prefix automaton, which
    /// tests every transition on the path and is ~10x slower per lookup.
    pub fn for_each_prefix(&self, key: &[u8], mut f: impl FnMut(u32)) {
        let upper = prefix_successor(key);
        let mut range = self.fst.range().ge(key);
        if let Some(upper) = &upper {
            range = range.lt(upper);
        }
        let mut stream = range.into_stream();
        while let Some((_key, pos)) = stream.next() {
            self.map_reader.get(pos).into_iter().for_each(&mut f);
        }
    }

    pub fn space_usage(&self) -> usize {
        self.fst.as_fst().as_bytes().len()
    }
}

/// The smallest key greater than every key starting with `prefix`, if any.
fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = prefix.to_vec();
    while let Some(last) = upper.pop() {
        if last < u8::MAX {
            upper.push(last + 1);
            return Some(upper);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, sync::Arc};

    use rand::RngExt;
    use tempfile::NamedTempFile;

    use crate::{
        VectorR,
        inverted_index::map::{InvertedMapReader, InvertedMapWriter},
    };

    use super::{FstIndexReader, FstIndexWriter};

    #[test]
    fn test_fst_index_write_read() -> VectorR<()> {
        // Create some random entries for the map
        let mut rng = rand::rng();
        let mut entries: BTreeMap<Vec<u8>, Vec<u32>> = BTreeMap::new();

        for _ in 0..20 {
            let len = rng.random_range(1..2000);
            let mut ids = Vec::new();
            for _ in 0..len {
                ids.push(rng.random());
            }
            let mut key = [0; 16];
            for k in &mut key {
                *k = rng.random();
            }
            entries.insert(key.to_vec(), ids);
        }

        // Write the map
        let tmp = NamedTempFile::new()?;
        let tmp_map = NamedTempFile::new()?;
        let mut map_writer = InvertedMapWriter::new(tmp_map.path())?;
        let mut writer = FstIndexWriter::new(tmp.path(), &mut map_writer)?;

        for e in &entries {
            writer.write(e.0, e.1)?;
        }
        writer.finish()?;
        map_writer.finish()?;

        // Check the map has the same contents we initialized
        let map_reader = Arc::new(InvertedMapReader::open(tmp_map.path(), false)?);
        let reader = FstIndexReader::open(tmp.path(), map_reader, false)?;

        for (key, value) in entries {
            let indexed = reader.get(&key);
            assert_eq!(indexed.unwrap(), value);
        }

        // A random key search does not return anything
        let key = "abcdefgh".as_bytes();
        assert!(reader.get(key).is_none());

        Ok(())
    }

    #[test]
    fn test_fst_index_prefix() -> VectorR<()> {
        let keys: [&[u8]; 6] = [b"a", b"ab", b"ab\xff", b"ab\xff\x00", b"ac", b"\xff\xff"];
        let tmp = NamedTempFile::new()?;
        let tmp_map = NamedTempFile::new()?;
        let mut map_writer = InvertedMapWriter::new(tmp_map.path())?;
        let mut writer = FstIndexWriter::new(tmp.path(), &mut map_writer)?;
        for (id, key) in keys.iter().enumerate() {
            writer.write(key, &[id as u32])?;
        }
        writer.finish()?;
        map_writer.finish()?;
        let map_reader = Arc::new(InvertedMapReader::open(tmp_map.path(), false)?);
        let reader = FstIndexReader::open(tmp.path(), map_reader, false)?;

        let prefix = |key: &[u8]| {
            let mut ids: Vec<_> = reader.get_prefix(key).into_iter().collect();
            ids.sort();
            ids
        };
        assert_eq!(prefix(b""), vec![0, 1, 2, 3, 4, 5]);
        assert_eq!(prefix(b"a"), vec![0, 1, 2, 3, 4]);
        assert_eq!(prefix(b"ab"), vec![1, 2, 3]);
        assert_eq!(prefix(b"ab\xff"), vec![2, 3]);
        assert_eq!(prefix(b"\xff"), vec![5]);
        assert_eq!(prefix(b"\xff\xff\xff"), Vec::<u32>::new());
        assert_eq!(prefix(b"b"), Vec::<u32>::new());

        Ok(())
    }
}
