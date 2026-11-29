//! `MockKafkaStore`: a mockall double of every storage role, so handler tests set
//! expectations on storage calls instead of needing a database.

pub use store::MockKafkaStore;

#[expect(
    clippy::ref_option_ref,
    reason = "mockall's generated matchers take `Option<&[String]>` arguments by reference"
)]
mod store {
    use crate::kafka::error::Result;
    use crate::kafka::messages::Record;
    use crate::kafka::storage::{
        CommittedOffset, DeletedRecords, FetchedMessage, FetchedRecords, IsolationLevel, LogStore,
        MaintenanceStore, OffsetStore, ProducerBatch, ProducerStore, SequenceCheck, TopicMetadata,
        TopicStore, TransactionState, TransactionStore, TransactionalProducer, TxnPartitions,
    };
    use mockall::mock;
    use mockall::predicate::*;
    use std::time::Duration;

    mock! {
        pub KafkaStore {}

        impl TopicStore for KafkaStore {
            fn get_or_create_topic<'a>(&self, name: &'a str, default_partitions: i32) -> Result<(i32, i32)>;
            fn get_or_create_topics<'a>(&self, names: &'a [String], partition_count: i32) -> Result<Vec<TopicMetadata>>;
            fn get_topic_metadata<'a>(&self, names: Option<&'a [String]>) -> Result<Vec<TopicMetadata>>;
            fn topic_exists<'a>(&self, name: &'a str) -> Result<bool>;
            fn create_topic<'a>(&self, name: &'a str, partition_count: i32) -> Result<i32>;
            fn get_topic_id<'a>(&self, name: &'a str) -> Result<Option<i32>>;
            fn delete_topic(&self, topic_id: i32) -> Result<()>;
            fn get_topic_partition_count<'a>(&self, name: &'a str) -> Result<Option<i32>>;
            fn set_topic_partition_count<'a>(&self, name: &'a str, partition_count: i32) -> Result<()>;
            fn get_topics_retention_ms(&self, topic_ids: &[i32]) -> Result<std::collections::HashMap<i32, Option<i64>>>;
            fn set_topic_retention_ms(&self, topic_id: i32, retention_ms: Option<i64>) -> Result<()>;
                fn colliding_topics<'a>(&self, names: &'a [String]) -> Result<Vec<String>>;
            fn total_partition_count(&self) -> Result<i64>;
        }

        impl LogStore for KafkaStore {
            // get_partition_bounds keeps the trait default, so expectations on the
            // single-value bound methods drive handler tests.
            fn insert_records<'a>(&self, topic_id: i32, partition_id: i32, records: &'a [Record]) -> Result<i64>;
            fn fetch_records(
                &self,
                topic_id: i32,
                partition_id: i32,
                fetch_offset: i64,
                max_bytes: i32,
            ) -> Result<Vec<FetchedMessage>>;
            fn fetch_records_with_isolation(
                &self,
                topic_id: i32,
                partition_id: i32,
                fetch_offset: i64,
                max_bytes: i32,
                whole_first_record: bool,
                isolation_level: IsolationLevel,
            ) -> Result<FetchedRecords>;
            fn get_high_watermark(&self, topic_id: i32, partition_id: i32) -> Result<i64>;
            fn get_earliest_offset(&self, topic_id: i32, partition_id: i32) -> Result<i64>;
            fn get_log_start_offset(&self, topic_id: i32, partition_id: i32) -> Result<i64>;
            fn get_last_stable_offset(&self, topic_id: i32, partition_id: i32) -> Result<i64>;
            fn get_offset_for_timestamp(
                &self,
                topic_id: i32,
                partition_id: i32,
                timestamp_ms: i64,
            ) -> Result<Option<(i64, i64)>>;
            fn delete_records_before(&self, topic_id: i32, partition_id: i32, before_offset: i64) -> Result<DeletedRecords>;
        }

        impl OffsetStore for KafkaStore {
            fn commit_offset<'a>(
                &self,
                group_id: &'a str,
                topic_id: i32,
                partition_id: i32,
                offset: i64,
                metadata: Option<&'a str>,
            ) -> Result<()>;
            fn fetch_all_offsets<'a>(&self, group_id: &'a str, max_metadata_bytes: usize) -> Result<Vec<crate::kafka::storage::GroupTopicOffsets>>;
            fn fetch_offsets<'a>(&self, group_id: &'a str, partitions: &'a [(i32, i32)], max_metadata_bytes: usize) -> Result<Vec<(i32, i32, Option<CommittedOffset>)>>;
            fn delete_consumer_group_offsets<'a>(&self, group_id: &'a str) -> Result<()>;
            fn list_offset_groups(&self, max_bytes: usize) -> Result<crate::kafka::storage::OffsetGroupPage>;
            fn groups_with_offsets<'a>(&self, group_ids: &'a [String]) -> Result<std::collections::HashSet<String>>;
            fn pending_txn_offset_partitions<'a>(&self, group_id: &'a str, partitions: Option<&'a [(i32, i32)]>) -> Result<Vec<(String, i32)>>;
        }

        impl ProducerStore for KafkaStore {
            fn allocate_producer_id<'a>(
                &self,
                client_id: Option<&'a str>,
                transactional_id: Option<&'a str>,
            ) -> Result<(i64, i16)>;
            fn check_and_update_sequence(
                &self,
                producer_id: i64,
                producer_epoch: i16,
                topic_id: i32,
                partition_id: i32,
                base_sequence: i32,
                record_count: i32,
            ) -> Result<SequenceCheck>;
            fn record_producer_batch(&self, batch: ProducerBatch) -> Result<()>;
            fn add_txn_partitions<'a, 'b>(
                &self,
                transactional_id: &'a str,
                partitions: &'b [(i32, i32)],
            ) -> Result<()>;
            fn txn_has_partition<'a>(
                &self,
                transactional_id: &'a str,
                topic_id: i32,
                partition_id: i32,
            ) -> Result<bool>;
            fn add_txn_group<'a, 'b>(&self, transactional_id: &'a str, group_id: &'b str) -> Result<()>;
            fn txn_has_group<'a, 'b>(&self, transactional_id: &'a str, group_id: &'b str) -> Result<bool>;
            fn open_txn_epoch_on_partition(
                &self,
                producer_id: i64,
                topic_id: i32,
                partition_id: i32,
            ) -> Result<Option<i16>>;
            fn record_producer_sequence(
                &self,
                producer_id: i64,
                topic_id: i32,
                partition_id: i32,
                last_sequence: i32,
            ) -> Result<()>;
            fn transactional_producer<'a>(
                &self,
                transactional_id: &'a str,
            ) -> Result<Option<TransactionalProducer>>;
            fn remember_previous_epoch(&self, producer_id: i64, previous_epoch: i16) -> Result<()>;
        }

        impl TransactionStore for KafkaStore {
            fn get_or_create_transactional_producer<'a>(
                &self,
                transactional_id: &'a str,
                transaction_timeout_ms: i32,
                client_id: Option<&'a str>,
            ) -> Result<(i64, i16)>;
            fn begin_transaction<'a>(
                &self,
                transactional_id: &'a str,
                producer_id: i64,
                producer_epoch: i16,
            ) -> Result<()>;
            fn begin_or_continue_transaction<'a>(
                &self,
                transactional_id: &'a str,
                producer_id: i64,
                producer_epoch: i16,
            ) -> Result<()>;
            fn validate_transaction<'a>(
                &self,
                transactional_id: &'a str,
                producer_id: i64,
                producer_epoch: i16,
            ) -> Result<()>;
            fn insert_transactional_records<'a>(
                &self,
                topic_id: i32,
                partition_id: i32,
                records: &'a [Record],
                producer_id: i64,
                producer_epoch: i16,
            ) -> Result<i64>;
            fn store_txn_pending_offset<'a>(
                &self,
                transactional_id: &'a str,
                group_id: &'a str,
                topic_id: i32,
                partition_id: i32,
                offset: i64,
                metadata: Option<&'a str>,
            ) -> Result<()>;
            fn commit_transaction<'a>(
                &self,
                transactional_id: &'a str,
                producer_id: i64,
                producer_epoch: i16,
            ) -> Result<()>;
            fn abort_transaction<'a>(
                &self,
                transactional_id: &'a str,
                producer_id: i64,
                producer_epoch: i16,
            ) -> Result<()>;
            fn get_transaction_state<'a>(&self, transactional_id: &'a str) -> Result<Option<TransactionState>>;
            fn transaction_partitions<'a>(&self, transactional_id: &'a str) -> Result<TxnPartitions>;
        }

        impl MaintenanceStore for KafkaStore {
            fn abort_timed_out_transactions(&self, timeout: Duration) -> Result<Vec<String>>;
            fn cleanup_aborted_messages(&self, older_than: Duration) -> Result<u64>;
        }
    }
}
