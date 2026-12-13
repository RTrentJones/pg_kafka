//! The length of the client ids the schema stores as index keys.
//!
//! Group ids and transactional ids are the leading columns of primary keys and indexes
//! (kafka.transactions, kafka.producer_ids, kafka.consumer_offsets, kafka.txn_groups,
//! kafka.txn_partitions, kafka.txn_pending_offsets), and a PostgreSQL btree refuses an
//! index row over about a third of a page (2,704 bytes at the default 8 kB block size):
//! the INSERT fails with an ERROR. PostgreSQL compresses a long key first, so an id of
//! repeated text fits at 32,767 bytes while one that does not compress fails from about
//! 2,700 bytes, or from half that when a key holds both a transactional id and a group id
//! (kafka.txn_groups, kafka.txn_pending_offsets). What fits would depend on what the id
//! compresses to, and a request would find out at its first write.
//!
//! So an id is refused by its length, before any statement that would store it: at most
//! [`MAX_STORED_ID_BYTES`] bytes, with which every key fits whatever the ids hold. Kafka
//! accepts 32,767 bytes (PROTOCOL_DEVIATIONS "Group and transactional ids over 1,024
//! bytes"). Reads take any id: a search key has no such limit, and no stored id matches a
//! longer one.

use crate::kafka::constants::{ERROR_INVALID_GROUP_ID, ERROR_INVALID_REQUEST};
use crate::kafka::error::{KafkaError, Result};

/// The longest group id or transactional id stored, in bytes. Two of them, two INT key
/// columns and the index row's overhead stay well under the 2,704 bytes a btree index
/// row may take, uncompressed.
pub const MAX_STORED_ID_BYTES: usize = 1024;

/// Whether a group id or transactional id is short enough to be stored.
pub fn fits_stored_id(id: &str) -> bool {
    id.len() <= MAX_STORED_ID_BYTES
}

/// Refuse a group id too long to store: INVALID_GROUP_ID.
pub fn check_group_id(group_id: &str) -> Result<()> {
    if fits_stored_id(group_id) {
        return Ok(());
    }
    Err(KafkaError::Protocol {
        code: ERROR_INVALID_GROUP_ID,
        message: format!(
            "group id of {} bytes: over the {MAX_STORED_ID_BYTES} bytes pg_kafka stores",
            group_id.len()
        ),
    })
}

/// Refuse a transactional id too long to store: INVALID_REQUEST (what Kafka answers for
/// a transactional id it does not accept, the empty one).
pub fn check_transactional_id(transactional_id: &str) -> Result<()> {
    if fits_stored_id(transactional_id) {
        return Ok(());
    }
    Err(KafkaError::Protocol {
        code: ERROR_INVALID_REQUEST,
        message: format!(
            "transactional id of {} bytes: over the {MAX_STORED_ID_BYTES} bytes pg_kafka stores",
            transactional_id.len()
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A btree index row may take 2,704 bytes at the 8 kB block size (PostgreSQL's
    /// BTMaxItemSize for index version 4).
    const BTREE_MAX_ROW_BYTES: usize = 2704;

    /// The widest key holds a transactional id, a group id and two INT columns
    /// (txn_pending_offsets_pkey). Uncompressed: an 8-byte index tuple header, a 4-byte
    /// length word and up to 7 bytes of alignment for each text, the two INTs.
    #[test]
    fn two_longest_ids_fit_one_index_row_uncompressed() {
        let widest = 8 + 2 * (4 + MAX_STORED_ID_BYTES + 7) + 8;
        assert!(widest <= BTREE_MAX_ROW_BYTES, "{widest}");
    }

    #[test]
    fn limit_is_counted_in_bytes_and_inclusive() {
        let at_limit = "a".repeat(MAX_STORED_ID_BYTES);
        assert!(check_group_id(&at_limit).is_ok());
        assert!(check_transactional_id(&at_limit).is_ok());
        assert!(check_group_id("").is_ok());
        // 512 two-byte characters fit, 513 do not.
        assert!(fits_stored_id(&"é".repeat(MAX_STORED_ID_BYTES / 2)));
        assert!(!fits_stored_id(&"é".repeat(MAX_STORED_ID_BYTES / 2 + 1)));
    }

    #[test]
    fn longer_ids_are_refused_with_their_kafka_codes() {
        let long = "a".repeat(MAX_STORED_ID_BYTES + 1);
        let group = check_group_id(&long).unwrap_err();
        assert_eq!(group.to_kafka_error_code(), ERROR_INVALID_GROUP_ID);
        let txn = check_transactional_id(&long).unwrap_err();
        assert_eq!(txn.to_kafka_error_code(), ERROR_INVALID_REQUEST);
        // The message names lengths, never the id.
        assert!(!txn.to_string().contains("aaaa"));
    }
}
