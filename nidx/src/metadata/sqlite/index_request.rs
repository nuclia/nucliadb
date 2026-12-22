pub(crate) const CREATE: &str = "INSERT INTO index_requests (received_at) VALUES (?) RETURNING seq";
pub(crate) const DELETE: &str = "DELETE FROM index_requests WHERE seq = ?";
pub(crate) const DELETE_OLD: &str = "DELETE FROM index_requests WHERE received_at < ?";
pub(crate) const LAST_ACK_SEQ: &str = "SELECT COALESCE(
                         MIN(seq) - 1,
                         (SELECT seq FROM sqlite_sequence WHERE name = 'index_requests'),
                         1
                     )
                     FROM index_requests WHERE received_at > ?";
