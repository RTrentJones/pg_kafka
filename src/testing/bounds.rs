//! [`BoundsRecorder`]: a [`MockKafkaStore`] whose batched offset-bounds read is recorded,
//! for tests of how often and for which partitions a handler reads them.

use super::mocks::MockKafkaStore;
use crate::kafka::error::Result;
use crate::kafka::messages::Record;
use crate::kafka::storage::{
    delegate_maintenance_store, delegate_offset_store, delegate_producer_store,
    delegate_topic_store, delegate_transaction_store, DeletedRecords, FetchedMessage,
    FetchedRecords, IsolationLevel, LogStore, MaintenanceStore, OffsetStore, PartitionBounds,
    ProducerStore, TopicStore, TransactionStore,
};
use std::cell::RefCell;

/// Forwards every storage call to `inner`, and records each
/// [`LogStore::get_partition_bounds`] call (`(topic_id, partition_ids)`) before it answers
/// it with the trait's default, from `inner`'s single-value bound methods.
pub struct BoundsRecorder {
    pub inner: MockKafkaStore,
    pub calls: RefCell<Vec<(i32, Vec<i32>)>>,
}

impl BoundsRecorder {
    pub fn new(inner: MockKafkaStore) -> Self {
        Self {
            inner,
            calls: RefCell::new(Vec::new()),
        }
    }

    /// The recorded bound reads.
    pub fn calls(&self) -> Vec<(i32, Vec<i32>)> {
        self.calls.borrow().clone()
    }
}

impl TopicStore for BoundsRecorder {
    delegate_topic_store!(TopicStore, inner);
}

impl OffsetStore for BoundsRecorder {
    delegate_offset_store!(OffsetStore, inner);
}

impl ProducerStore for BoundsRecorder {
    delegate_producer_store!(ProducerStore, inner);
}

impl TransactionStore for BoundsRecorder {
    delegate_transaction_store!(TransactionStore, inner);
}

impl MaintenanceStore for BoundsRecorder {
    delegate_maintenance_store!(MaintenanceStore, inner);
}

impl LogStore for BoundsRecorder {
    fn insert_records(&self, topic_id: i32, partition_id: i32, records: &[Record]) -> Result<i64> {
        self.inner.insert_records(topic_id, partition_id, records)
    }
    fn fetch_records(
        &self,
        topic_id: i32,
        partition_id: i32,
        fetch_offset: i64,
        max_bytes: i32,
    ) -> Result<Vec<FetchedMessage>> {
        self.inner
            .fetch_records(topic_id, partition_id, fetch_offset, max_bytes)
    }
    fn fetch_records_with_isolation(
        &self,
        topic_id: i32,
        partition_id: i32,
        fetch_offset: i64,
        max_bytes: i32,
        whole_first_record: bool,
        isolation_level: IsolationLevel,
    ) -> Result<FetchedRecords> {
        self.inner.fetch_records_with_isolation(
            topic_id,
            partition_id,
            fetch_offset,
            max_bytes,
            whole_first_record,
            isolation_level,
        )
    }
    fn get_high_watermark(&self, topic_id: i32, partition_id: i32) -> Result<i64> {
        self.inner.get_high_watermark(topic_id, partition_id)
    }
    fn get_earliest_offset(&self, topic_id: i32, partition_id: i32) -> Result<i64> {
        self.inner.get_earliest_offset(topic_id, partition_id)
    }
    fn get_log_start_offset(&self, topic_id: i32, partition_id: i32) -> Result<i64> {
        self.inner.get_log_start_offset(topic_id, partition_id)
    }
    fn get_last_stable_offset(&self, topic_id: i32, partition_id: i32) -> Result<i64> {
        self.inner.get_last_stable_offset(topic_id, partition_id)
    }
    fn get_partition_bounds(
        &self,
        topic_id: i32,
        partition_ids: &[i32],
    ) -> Result<Vec<PartitionBounds>> {
        self.calls
            .borrow_mut()
            .push((topic_id, partition_ids.to_vec()));
        self.inner.get_partition_bounds(topic_id, partition_ids)
    }
    fn get_offset_for_timestamp(
        &self,
        topic_id: i32,
        partition_id: i32,
        timestamp_ms: i64,
    ) -> Result<Option<(i64, i64)>> {
        self.inner
            .get_offset_for_timestamp(topic_id, partition_id, timestamp_ms)
    }
    fn delete_records_before(
        &self,
        topic_id: i32,
        partition_id: i32,
        before_offset: i64,
    ) -> Result<DeletedRecords> {
        self.inner
            .delete_records_before(topic_id, partition_id, before_offset)
    }
}
