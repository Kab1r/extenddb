// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `StreamEngine` trait implementation for `PostgresEngine`.

use aws_sdk_dynamodb_server::model::KeyType as DdbKeyType;
use aws_sdk_dynamodbstreams_server::model::{
    Record as StreamRecord, SequenceNumberRange, Shard, Stream as StreamSummary, StreamDescription,
    StreamStatus,
};
use extenddb_core::types::catalog_serde;
use extenddb_storage::StreamEngine;
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{parse_stream_arn, stream_arn};
use futures::future::BoxFuture;
use sqlx::PgPool;

use crate::PostgresEngine;

/// Number of fixed shards per stream (hash-based assignment).
const SHARDS_PER_STREAM: u32 = 4;

impl PostgresEngine {
    /// Initialize stream shards for a table and set the stream_label.
    ///
    /// Updates the stream label in the catalog (via the provided catalog
    /// transaction) and creates shard rows in the data database within a
    /// data transaction for atomicity.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Internal`] if any query fails.
    pub(crate) async fn init_stream_shards(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        data_pool: &PgPool,
        account_id: &str,
        table_name: &str,
        table_id: &str,
    ) -> Result<String, StorageError> {
        let label: String = sqlx::query_scalar(
            "UPDATE tables SET stream_label = to_char(NOW(), 'YYYY-MM-DD\"T\"HH24:MI:SS') \
             WHERE account_id = $1 AND table_name = $2 \
             RETURNING stream_label",
        )
        .bind(account_id)
        .bind(table_name)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;

        // P54 Bug 1: Stream shards live in the data database for atomic
        // writes with stream records and item data. Use a transaction so
        // all shards are created atomically.
        let mut data_tx = data_pool
            .begin()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        for i in 0..SHARDS_PER_STREAM {
            let shard_id = format!("shardId-{table_name}-{i:012}");
            let start_seq = format!("{:021}", 0);
            sqlx::query(
                "INSERT INTO stream_shards (shard_id, table_id, starting_sequence_number) \
                 VALUES ($1, $2, $3)",
            )
            .bind(&shard_id)
            .bind(table_id)
            .bind(&start_seq)
            .execute(&mut *data_tx)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        }

        data_tx
            .commit()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        Ok(label)
    }
}

impl StreamEngine for PostgresEngine {
    fn write_stream_record(
        &self,
        account_id: &str,
        record: &StreamRecord,
        shard_id: &str,
        table_name: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let account_id = account_id.to_string();
        let record = record.clone();
        let shard_id = shard_id.to_string();
        let table_name = table_name.to_string();
        Box::pin(async move {
            let record_json = catalog_serde::stream_record_to_json(&record);

            // Extract sequence number and event name for indexed columns.
            let sequence_number = record.dynamodb.as_ref()
                .and_then(|d| d.sequence_number.as_ref())
                .map(|s| s.as_str().to_owned())
                .unwrap_or_default();
            let event_name = record.event_name.as_ref()
                .map(|e| format!("{e:?}"))
                .unwrap_or_default();

            let table_id: String = sqlx::query_scalar(
                "SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2",
            )
            .bind(&account_id)
            .bind(&table_name)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            sqlx::query(
                "INSERT INTO stream_records (sequence_number, shard_id, table_id, event_name, record_data) \
                 VALUES ($1, $2, $3, $4, $5)",
            )
            .bind(&sequence_number)
            .bind(&shard_id)
            .bind(&table_id)
            .bind(&event_name)
            .bind(&record_json)
            .execute(&self.data_pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
            Ok(())
        })
    }

    fn get_stream_records(
        &self,
        shard_id: &str,
        after_sequence: Option<&str>,
        limit: i64,
    ) -> BoxFuture<'_, Result<(Vec<StreamRecord>, Option<String>), StorageError>> {
        let shard_id = shard_id.to_string();
        let after_sequence = after_sequence.map(|s| s.to_string());
        Box::pin(async move {
            let rows: Vec<(serde_json::Value,)> = if let Some(after) = after_sequence {
                sqlx::query_as(
                    "SELECT record_data FROM stream_records \
                     WHERE shard_id = $1 AND sequence_number > $2 \
                     ORDER BY sequence_number LIMIT $3",
                )
                .bind(&shard_id)
                .bind(&after)
                .bind(limit)
                .fetch_all(&self.data_pool)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?
            } else {
                sqlx::query_as(
                    "SELECT record_data FROM stream_records \
                     WHERE shard_id = $1 \
                     ORDER BY sequence_number LIMIT $2",
                )
                .bind(&shard_id)
                .bind(limit)
                .fetch_all(&self.data_pool)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?
            };

            let records: Vec<StreamRecord> = rows
                .into_iter()
                .map(|(data,)| {
                    catalog_serde::stream_record_from_json(data)
                        .map_err(|e| StorageError::Internal(e.to_string()))
                })
                .collect::<Result<Vec<_>, _>>()?;

            let last_seq = records.last().and_then(|r| {
                r.dynamodb.as_ref()
                    .and_then(|d| d.sequence_number.as_ref())
                    .map(|s| s.as_str().to_owned())
            });
            Ok((records, last_seq))
        })
    }

    fn describe_stream(
        &self,
        account_id: &str,
        input: &aws_sdk_dynamodbstreams_server::input::DescribeStreamInput,
    ) -> BoxFuture<'_, Result<StreamDescription, StorageError>> {
        let account_id = account_id.to_string();
        let stream_arn_str = input.stream_arn.as_str().to_owned();
        let limit_val = input.limit.as_ref().map(|l| *l.inner()).unwrap_or(100);
        let exclusive_start_shard_id = input.exclusive_start_shard_id.clone();
        Box::pin(async move {
            let (table_name, stream_label) = parse_stream_arn(&stream_arn_str)?;

            let row: Option<(serde_json::Value, serde_json::Value, Option<serde_json::Value>, String, String)> =
                sqlx::query_as(
                    "SELECT key_schema, attribute_definitions, stream_specification, table_status, table_id \
                     FROM tables WHERE account_id = $1 AND table_name = $2 AND stream_label = $3",
                )
                .bind(&account_id)
                .bind(&table_name)
                .bind(&stream_label)
                .fetch_optional(&self.pool)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            let (ks_json, _ad_json, stream_spec_json, table_status, table_id) =
                row.ok_or_else(|| {
                    StorageError::TableNotFound(format!(
                        "Requested resource not found: Stream: {arn} not found.",
                        arn = stream_arn_str
                    ))
                })?;

            // Parse key schema using catalog_serde — gives Vec<dynamodb::KeySchemaElement>.
            // Convert to dynamodbstreams::KeySchemaElement for StreamDescription.
            let ddb_key_schema = catalog_serde::vec_key_schema_element_from_json(ks_json)
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            let streams_key_schema: Option<aws_sdk_dynamodbstreams_server::model::KeySchema> = {
                use aws_sdk_dynamodbstreams_server::model::{
                    KeySchema as StreamsKeySchema,
                    KeySchemaAttributeName as StreamsKeySchemaAttributeName,
                    KeySchemaElement as StreamsKeySchemaElement,
                    KeyType as StreamsKeyType,
                };
                let elements: Result<Vec<StreamsKeySchemaElement>, StorageError> = ddb_key_schema.iter()
                    .map(|ks| {
                        let attr_name = StreamsKeySchemaAttributeName::try_from(ks.attribute_name.as_str().to_owned())
                            .map_err(|e| StorageError::Internal(e.to_string()))?;
                        let key_type = match &ks.key_type {
                            DdbKeyType::Hash => StreamsKeyType::Hash,
                            DdbKeyType::Range => StreamsKeyType::Range,
                            _ => StreamsKeyType::Hash,
                        };
                        StreamsKeySchemaElement::builder()
                            .attribute_name(attr_name)
                            .key_type(key_type)
                            .build()
                            .map_err(|e| StorageError::Internal(e.to_string()))
                    })
                    .collect();
                let elements = elements?;
                StreamsKeySchema::try_from(elements)
                    .ok()
            };

            let stream_view_type: Option<aws_sdk_dynamodbstreams_server::model::StreamViewType> = stream_spec_json
                .and_then(|v| {
                    v.get("StreamViewType")
                        .and_then(|sv| sv.as_str())
                        .and_then(|s| match s {
                            "KEYS_ONLY" => Some(aws_sdk_dynamodbstreams_server::model::StreamViewType::KeysOnly),
                            "NEW_IMAGE" => Some(aws_sdk_dynamodbstreams_server::model::StreamViewType::NewImage),
                            "OLD_IMAGE" => Some(aws_sdk_dynamodbstreams_server::model::StreamViewType::OldImage),
                            "NEW_AND_OLD_IMAGES" => Some(aws_sdk_dynamodbstreams_server::model::StreamViewType::NewAndOldImages),
                            _ => None,
                        })
                });
            // Fallback to KEYS_ONLY if not specified
            let stream_view_type = stream_view_type
                .or(Some(aws_sdk_dynamodbstreams_server::model::StreamViewType::KeysOnly));

            // limit_val captured from closure
            let shard_rows: Vec<(String, Option<String>, String, Option<String>)> = if let Some(
                ref start,
            ) =
                exclusive_start_shard_id
            {
                sqlx::query_as(
                        "SELECT shard_id, parent_shard_id, starting_sequence_number, ending_sequence_number \
                         FROM stream_shards WHERE table_id = $1 AND shard_id > $2 \
                         ORDER BY shard_id LIMIT $3",
                    )
                    .bind(&table_id)
                    .bind(start.as_str())
                    .bind(limit_val + 1)
                    .fetch_all(&self.data_pool)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?
            } else {
                sqlx::query_as(
                        "SELECT shard_id, parent_shard_id, starting_sequence_number, ending_sequence_number \
                         FROM stream_shards WHERE table_id = $1 \
                         ORDER BY shard_id LIMIT $2",
                    )
                    .bind(&table_id)
                    .bind(limit_val + 1)
                    .fetch_all(&self.data_pool)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?
            };

            #[allow(clippy::cast_sign_loss)]
            let limit_usize = limit_val as usize;
            let last_shard_id: Option<String> = if shard_rows.len() > limit_usize {
                shard_rows.get(limit_usize - 1).map(|(id, _, _, _)| id.clone())
            } else {
                None
            };

            let shards: Result<Vec<Shard>, StorageError> = shard_rows
                .into_iter()
                .take(limit_usize)
                .map(|(id, parent, start, end)| {
                    use aws_sdk_dynamodbstreams_server::model::{SequenceNumber, ShardId};
                    let shard_id_val = ShardId::try_from(id)
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                    let parent_shard_id = parent
                        .map(|p| ShardId::try_from(p))
                        .transpose()
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                    let starting_seq = SequenceNumber::try_from(start)
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                    let ending_seq = end
                        .map(|e| SequenceNumber::try_from(e))
                        .transpose()
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                    Ok(Shard {
                        shard_id: Some(shard_id_val),
                        parent_shard_id,
                        sequence_number_range: Some(SequenceNumberRange {
                            starting_sequence_number: Some(starting_seq),
                            ending_sequence_number: ending_seq,
                        }),
                    })
                })
                .collect();
            let shards = shards?;

            let stream_status = if table_status == "DELETING" {
                StreamStatus::Disabling
            } else {
                StreamStatus::Enabled
            };

            // Build the StreamArn (= Option<StreamArn> in the generated type)
            let stream_arn_built = aws_sdk_dynamodbstreams_server::model::StreamArn::try_from(
                stream_arn_str,
            ).ok();

            let table_name_built = aws_sdk_dynamodbstreams_server::model::TableName::try_from(
                table_name,
            ).ok();

            let last_shard_built = last_shard_id
                .map(|id| aws_sdk_dynamodbstreams_server::model::ShardId::try_from(id))
                .transpose()
                .ok()
                .flatten();

            Ok(StreamDescription {
                stream_arn: stream_arn_built,
                stream_label: Some(stream_label),
                stream_status: Some(stream_status),
                stream_view_type,
                creation_request_date_time: None,
                table_name: table_name_built,
                key_schema: streams_key_schema,
                shards: Some(shards),
                last_evaluated_shard_id: last_shard_built,
            })
        })
    }

    fn list_streams(
        &self,
        account_id: &str,
        table_name: Option<&str>,
        limit: i64,
        exclusive_start_stream_arn: Option<&str>,
    ) -> BoxFuture<'_, Result<(Vec<StreamSummary>, Option<String>), StorageError>> {
        let account_id = account_id.to_string();
        let table_name = table_name.map(|s| s.to_string());
        let exclusive_start_stream_arn = exclusive_start_stream_arn.map(|s| s.to_string());
        Box::pin(async move {
            let rows: Vec<(String, String, String)> = match (
                table_name.as_deref(),
                exclusive_start_stream_arn.as_deref(),
            ) {
                (Some(tn), Some(start_arn)) => {
                    let (_, start_label) = parse_stream_arn(start_arn)?;
                    sqlx::query_as(
                        "SELECT table_name, table_arn, stream_label FROM tables \
                         WHERE account_id = $1 AND stream_label IS NOT NULL AND table_name = $2 AND stream_label > $3 \
                         ORDER BY stream_label LIMIT $4",
                    )
                    .bind(&account_id)
                    .bind(tn)
                    .bind(&start_label)
                    .bind(limit + 1)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?
                }
                (Some(tn), None) => sqlx::query_as(
                    "SELECT table_name, table_arn, stream_label FROM tables \
                         WHERE account_id = $1 AND stream_label IS NOT NULL AND table_name = $2 \
                         ORDER BY stream_label LIMIT $3",
                )
                .bind(&account_id)
                .bind(tn)
                .bind(limit + 1)
                .fetch_all(&self.pool)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?,
                (None, Some(start_arn)) => {
                    let (start_table, start_label) = parse_stream_arn(start_arn)?;
                    sqlx::query_as(
                        "SELECT table_name, table_arn, stream_label FROM tables \
                         WHERE account_id = $1 AND stream_label IS NOT NULL \
                           AND (table_name, stream_label) > ($2, $3) \
                         ORDER BY table_name, stream_label LIMIT $4",
                    )
                    .bind(&account_id)
                    .bind(&start_table)
                    .bind(&start_label)
                    .bind(limit + 1)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?
                }
                (None, None) => sqlx::query_as(
                    "SELECT table_name, table_arn, stream_label FROM tables \
                         WHERE account_id = $1 AND stream_label IS NOT NULL \
                         ORDER BY table_name, stream_label LIMIT $2",
                )
                .bind(&account_id)
                .bind(limit + 1)
                .fetch_all(&self.pool)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?,
            };

            #[allow(clippy::cast_sign_loss)]
            let limit_usize = limit as usize;

            let summaries: Vec<StreamSummary> = rows
                .iter()
                .take(limit_usize)
                .map(|(tn, _table_arn, label)| {
                    let arn_str = stream_arn(&self.region, &account_id, tn, label);
                    StreamSummary {
                        stream_arn: aws_sdk_dynamodbstreams_server::model::StreamArn::try_from(arn_str).ok(),
                        stream_label: Some(label.clone()),
                        table_name: aws_sdk_dynamodbstreams_server::model::TableName::try_from(tn.clone()).ok(),
                    }
                })
                .collect();

            let last_arn = if rows.len() > limit_usize {
                summaries.last().and_then(|s| s.stream_arn.as_ref().map(|a| a.as_str().to_owned()))
            } else {
                None
            };

            Ok((summaries, last_arn))
        })
    }

    fn cleanup_expired_stream_records(
        &self,
        retention_hours: i64,
    ) -> BoxFuture<'_, Result<u64, StorageError>> {
        Box::pin(async move {
            let result = sqlx::query(
                "DELETE FROM stream_records \
                 WHERE created_at < NOW() - make_interval(hours => $1::integer)",
            )
            .bind(retention_hours)
            .execute(&self.data_pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
            Ok(result.rows_affected())
        })
    }

    fn assign_shard(
        &self,
        account_id: &str,
        table_name: &str,
        partition_key: &str,
    ) -> BoxFuture<'_, Result<String, StorageError>> {
        let account_id = account_id.to_string();
        let table_name = table_name.to_string();
        let partition_key = partition_key.to_string();
        Box::pin(async move {
            let table_id: String = sqlx::query_scalar(
                "SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2",
            )
            .bind(&account_id)
            .bind(&table_name)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            let shards: Vec<(String,)> = sqlx::query_as(
                "SELECT shard_id FROM stream_shards \
                 WHERE table_id = $1 \
                 ORDER BY shard_id",
            )
            .bind(&table_id)
            .fetch_all(&self.data_pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            if shards.is_empty() {
                return Err(StorageError::Internal(format!(
                    "No stream shards for table {table_name}"
                )));
            }

            let hash = crc32fast::hash(partition_key.as_bytes());
            #[allow(clippy::cast_possible_truncation)]
            let idx = (hash as usize) % shards.len();
            Ok(shards[idx].0.clone())
        })
    }

    fn next_sequence_number(&self, _shard_id: &str) -> BoxFuture<'_, Result<String, StorageError>> {
        Box::pin(async move {
            let (seq_val,): (i64,) = sqlx::query_as("SELECT nextval('stream_seq')")
                .fetch_one(&self.data_pool)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            Ok(format!("{seq_val:021}"))
        })
    }

    fn validate_shard(
        &self,
        account_id: &str,
        stream_arn: &str,
        shard_id: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let account_id = account_id.to_string();
        let stream_arn = stream_arn.to_string();
        let shard_id = shard_id.to_string();
        Box::pin(async move {
            let (table_name, stream_label) = parse_stream_arn(&stream_arn)?;

            let table_id: Option<String> = sqlx::query_scalar(
                "SELECT table_id FROM tables \
                 WHERE account_id = $1 AND table_name = $2 AND stream_label = $3",
            )
            .bind(&account_id)
            .bind(&table_name)
            .bind(&stream_label)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            let Some(table_id) = table_id else {
                return Err(StorageError::TableNotFound(format!(
                    "Requested resource not found: Stream: {stream_arn} not found."
                )));
            };

            let exists: Option<(i32,)> =
                sqlx::query_as("SELECT 1 FROM stream_shards WHERE shard_id = $1 AND table_id = $2")
                    .bind(&shard_id)
                    .bind(&table_id)
                    .fetch_optional(&self.data_pool)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;

            if exists.is_none() {
                return Err(StorageError::TableNotFound(format!(
                    "Requested resource not found: Stream: {stream_arn} not found."
                )));
            }
            Ok(())
        })
    }

    fn latest_sequence_number(
        &self,
        shard_id: &str,
    ) -> BoxFuture<'_, Result<Option<String>, StorageError>> {
        let shard_id = shard_id.to_string();
        Box::pin(async move {
            let row: Option<(String,)> = sqlx::query_as(
                "SELECT sequence_number FROM stream_records \
                 WHERE shard_id = $1 ORDER BY sequence_number DESC LIMIT 1",
            )
            .bind(&shard_id)
            .fetch_optional(&self.data_pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
            Ok(row.map(|(s,)| s))
        })
    }
}
