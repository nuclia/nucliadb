pub(crate) const CREATE: &str = "INSERT INTO deletions (index_id, seq, keys) VALUES (?, ?, ?) RETURNING *";
pub(crate) const FOR_INDEX_AND_SEQ: &str = "SELECT * FROM deletions WHERE index_id = ? AND seq <= ? ORDER BY seq ASC";
