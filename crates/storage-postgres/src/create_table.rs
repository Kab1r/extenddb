// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `create_table` implementation for `PostgresEngine`.

use aws_sdk_dynamodb_server::model::{IndexStatus, StreamArn, TableId, TableName};
use aws_sdk_dynamodb_server::input::CreateTableInput;
use aws_sdk_dynamodb_server::model::{
    BillingMode, BillingModeSummary, GlobalSecondaryIndexDescription as GsiDescription,
    LocalSecondaryIndexDescription as LsiDescription,
    ProvisionedThroughputDescription, TableDescription, TableStatus,
};
use extenddb_core::types::catalog_serde;
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{index_arn, stream_arn, table_arn};

use crate::PostgresEngine;

impl PostgresEngine {
    /// Core implementation of `create_table` (Fix #4: wrapped in a transaction).
    pub(crate) async fn create_table_impl(
        &self,
        account_id: &str,
        input: CreateTableInput,
    ) -> Result<TableDescription, StorageError> {
        Self::validate_account_id(account_id)?;
        let table_id = uuid::Uuid::new_v4().to_string();
        let table_name_str = input.table_name.as_str().to_owned();
        let table_arn = table_arn(&self.region, account_id, &table_name_str);
        let billing_mode = input.billing_mode.clone().unwrap_or(BillingMode::Provisioned);

        // Serialize key_schema and attribute_definitions using catalog_serde helpers.
        let key_schema_json = input.key_schema.as_ref()
            .map(|ks| catalog_serde::key_schema_to_json(ks));
        let attr_defs_json = input.attribute_definitions.as_ref()
            .map(|ads| catalog_serde::vec_attribute_definition_to_json(ads.as_slice()));

        let billing_str = match &billing_mode {
            BillingMode::Provisioned => "PROVISIONED",
            BillingMode::PayPerRequest => "PAY_PER_REQUEST",
            _ => "PROVISIONED",
        };
        let pt_json = input.provisioned_throughput.as_ref()
            .map(|pt| catalog_serde::provisioned_throughput_to_json(pt));
        let stream_json = catalog_serde::opt_stream_specification_to_json(
            input.stream_specification.as_ref()
        );
        let deletion_protection = input.deletion_protection_enabled.unwrap_or(false);

        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        // Insert table metadata, returning creation timestamp and actual status.
        // Use PG error code 23505 for robust duplicate detection instead of string matching.
        // H-5: Insert as CREATING with a scheduled transition to ACTIVE,
        // or directly as ACTIVE when control_plane_delay_seconds=0 (no async
        // transition needed). This lets external test suites that don't call
        // waitForActive() work correctly.
        let (creation_epoch, actual_status): (f64, String) = sqlx::query_as(
            r"WITH delay AS (
                SELECT COALESCE(
                  (SELECT value::FLOAT8 FROM settings WHERE key = 'control_plane_delay_seconds'), 0.25
                ) AS secs
              )
              INSERT INTO tables
               (account_id, table_name, key_schema, attribute_definitions, billing_mode,
                provisioned_throughput, stream_specification, table_status,
                creation_date_time, table_arn, table_id, deletion_protection_enabled,
                status_transition_at)
               VALUES ($1, $2, $3, $4, $5, $6, $7,
                CASE WHEN (SELECT secs FROM delay) = 0
                     THEN 'ACTIVE' ELSE 'CREATING' END,
                NOW(), $8, $9, $10,
                CASE WHEN (SELECT secs FROM delay) = 0
                     THEN NULL
                     ELSE NOW() + make_interval(secs => (SELECT secs FROM delay))
                END)
               RETURNING EXTRACT(EPOCH FROM creation_date_time)::FLOAT8, table_status",
        )
        .bind(account_id)
        .bind(&table_name_str)
        .bind(&key_schema_json)
        .bind(&attr_defs_json)
        .bind(billing_str)
        .bind(&pt_json)
        .bind(&stream_json)
        .bind(&table_arn)
        .bind(&table_id)
        .bind(deletion_protection)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| match &e {
            sqlx::Error::Database(db_err) if db_err.code().as_deref() == Some("23505") => {
                StorageError::TableAlreadyExists(table_name_str.clone())
            }
            _ => StorageError::Internal(e.to_string()),
        })?;

        // Insert GSI metadata
        // F-1: Store full ProvisionedThroughputDescription (not the input
        // ProvisionedThroughput) so DescribeTable can deserialize it without
        // failing on the missing NumberOfDecreasesToday field.
        let mut gsi_index_ids: Vec<String> = Vec::new();
        if let Some(gsis) = &input.global_secondary_indexes {
            for gsi in gsis {
                let gsi_ks = catalog_serde::key_schema_to_json(&gsi.key_schema);
                let gsi_proj = catalog_serde::projection_to_json(&gsi.projection);
                // Build a ProvisionedThroughputDescription JSON from the input ProvisionedThroughput.
                let gsi_pt: Option<serde_json::Value> = gsi.provisioned_throughput.as_ref().map(|pt| {
                    serde_json::json!({
                        "ReadCapacityUnits": *pt.read_capacity_units.inner(),
                        "WriteCapacityUnits": *pt.write_capacity_units.inner(),
                        "NumberOfDecreasesToday": 0
                    })
                });

                let index_id = uuid::Uuid::new_v4().to_string();
                sqlx::query(
                    r"INSERT INTO indexes
                       (table_id, index_name, index_id, index_type, key_schema, projection,
                        index_status, provisioned_throughput)
                       VALUES ($1, $2, $3, 'GSI', $4, $5, 'ACTIVE', $6)",
                )
                .bind(&table_id)
                .bind(gsi.index_name.as_str())
                .bind(&index_id)
                .bind(&gsi_ks)
                .bind(&gsi_proj)
                .bind(&gsi_pt)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
                gsi_index_ids.push(index_id);
            }
        }

        // Insert LSI metadata
        let mut lsi_index_ids: Vec<String> = Vec::new();
        if let Some(lsis) = &input.local_secondary_indexes {
            for lsi in lsis {
                let lsi_ks = catalog_serde::key_schema_to_json(&lsi.key_schema);
                let lsi_proj = catalog_serde::projection_to_json(&lsi.projection);

                let index_id = uuid::Uuid::new_v4().to_string();
                sqlx::query(
                    r"INSERT INTO indexes
                       (table_id, index_name, index_id, index_type, key_schema, projection,
                        index_status, provisioned_throughput)
                       VALUES ($1, $2, $3, 'LSI', $4, $5, 'ACTIVE', NULL)",
                )
                .bind(&table_id)
                .bind(lsi.index_name.as_str())
                .bind(&index_id)
                .bind(&lsi_ks)
                .bind(&lsi_proj)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
                lsi_index_ids.push(index_id);
            }
        }

        // Insert tags
        if let Some(tags) = &input.tags {
            for tag in tags {
                sqlx::query(
                    "INSERT INTO tags (resource_arn, tag_key, tag_value) VALUES ($1, $2, $3)",
                )
                .bind(&table_arn)
                .bind(tag.key.as_str())
                .bind(tag.value.as_str())
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            }
        }

        // Create the per-DynamoDB-table data table for item storage.
        // P54 Bug 1: Data tables live in the data database, not the catalog.
        // Commit catalog metadata first, then create data tables on data_pool.
        // If data DDL fails, the catalog entry is cleaned up (see below).

        // Initialize stream shards and label if streams are enabled on this table.
        let stream_label = if input
            .stream_specification
            .as_ref()
            .is_some_and(|s| s.stream_enabled)
        {
            let label = Self::init_stream_shards(
                &mut tx,
                &self.data_pool,
                account_id,
                &table_name_str,
                &table_id,
            )
            .await?;
            Some(label)
        } else {
            None
        };

        tx.commit()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        // P54 Bug 1: Create data tables on the data pool after catalog commit.
        let data_ddl_result = async {
            let mut data_tx = self
                .data_pool
                .begin()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            if let (Some(ks), Some(ads)) = (&input.key_schema, &input.attribute_definitions) {
                Self::create_data_table(
                    &mut data_tx,
                    &table_id,
                    ks.inner().as_slice(),
                    ads.as_slice(),
                )
                .await?;

                if let Some(gsis) = &input.global_secondary_indexes {
                    for (i, gsi) in gsis.iter().enumerate() {
                        Self::create_index_data_table(
                            &mut data_tx,
                            &gsi_index_ids[i],
                            gsi.key_schema.inner().as_slice(),
                            ads.as_slice(),
                            ks.inner().as_slice(),
                            ads.as_slice(),
                        )
                        .await?;
                    }
                }
                if let Some(lsis) = &input.local_secondary_indexes {
                    for (i, lsi) in lsis.iter().enumerate() {
                        Self::create_index_data_table(
                            &mut data_tx,
                            &lsi_index_ids[i],
                            lsi.key_schema.inner().as_slice(),
                            ads.as_slice(),
                            ks.inner().as_slice(),
                            ads.as_slice(),
                        )
                        .await?;
                    }
                }
            }

            data_tx
                .commit()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            Ok::<(), StorageError>(())
        }
        .await;

        if let Err(e) = data_ddl_result {
            // Data table creation failed. Clean up the catalog entry so the
            // table name is not permanently stuck in CREATING state.
            tracing::error!(
                "Failed to create data tables for '{}', cleaning up catalog: {e}",
                table_name_str,
            );
            let _ = sqlx::query("DELETE FROM tables WHERE account_id = $1 AND table_name = $2")
                .bind(account_id)
                .bind(&table_name_str)
                .execute(&self.pool)
                .await;
            return Err(e);
        }

        // F-3: Wake the control plane poller so it processes the CREATING →
        // ACTIVE transition without waiting for the idle timeout.
        // If the server crashes between commit and notify, the 60s defensive
        // sweep recovers the transition.
        self.control_plane_notify.notify_one();

        // Build response from in-scope data — avoids post-commit read race
        // (another request could delete the table between commit and read).
        let (rcu, wcu) = input.provisioned_throughput.as_ref().map_or((0i64, 0i64), |pt| {
            (*pt.read_capacity_units.inner(), *pt.write_capacity_units.inner())
        });

        let gsis = input.global_secondary_indexes.as_ref().map(|gs| {
            gs.iter()
                .map(|g| {
                    let pt_desc: Option<ProvisionedThroughputDescription> = g.provisioned_throughput.as_ref()
                        .and_then(|pt| {
                            let json = serde_json::json!({
                                "ReadCapacityUnits": *pt.read_capacity_units.inner(),
                                "WriteCapacityUnits": *pt.write_capacity_units.inner(),
                                "NumberOfDecreasesToday": 0
                            });
                            catalog_serde::provisioned_throughput_description_from_json(json).ok()
                        });
                    GsiDescription {
                        index_name: Some(g.index_name.clone()),
                        key_schema: Some(g.key_schema.clone()),
                        projection: Some(g.projection.clone()),
                        index_status: Some(IndexStatus::Active),
                        backfilling: None,
                        provisioned_throughput: pt_desc,
                        index_size_bytes: Some(0),
                        item_count: Some(0),
                        index_arn: Some(index_arn(
                            &self.region,
                            account_id,
                            &table_name_str,
                            g.index_name.as_str(),
                        )),
                        on_demand_throughput: None,
                        warm_throughput: None,
                    }
                })
                .collect()
        });

        let lsis = input.local_secondary_indexes.as_ref().map(|ls| {
            ls.iter()
                .map(|l| LsiDescription {
                    index_name: Some(l.index_name.clone()),
                    key_schema: Some(l.key_schema.clone()),
                    projection: Some(l.projection.clone()),
                    index_size_bytes: Some(0),
                    item_count: Some(0),
                    index_arn: Some(index_arn(
                        &self.region,
                        account_id,
                        &table_name_str,
                        l.index_name.as_str(),
                    )),
                })
                .collect()
        });

        let billing_mode_summary = if matches!(billing_mode, BillingMode::PayPerRequest) {
            Some(BillingModeSummary {
                billing_mode: Some(BillingMode::PayPerRequest),
                last_update_to_pay_per_request_date_time: Some(
                    aws_smithy_types::DateTime::from_secs_f64(creation_epoch)
                ),
            })
        } else {
            None
        };

        let latest_stream_arn = stream_label
            .as_ref()
            .map(|label| {
                let arn_str = stream_arn(&self.region, account_id, &table_name_str, label);
                StreamArn::try_from(arn_str).ok()
            })
            .flatten();

        let response_status = if actual_status == "ACTIVE" {
            TableStatus::Active
        } else {
            TableStatus::Creating
        };

        let provisioned_throughput_desc = catalog_serde::provisioned_throughput_description_from_json(
            serde_json::json!({
                "ReadCapacityUnits": rcu,
                "WriteCapacityUnits": wcu,
                "NumberOfDecreasesToday": 0
            })
        ).ok();

        let table_name_desc = TableName::try_from(table_name_str.clone()).ok();
        let table_id_desc = TableId::try_from(table_id.clone()).ok();

        Ok(TableDescription {
            table_name: table_name_desc,
            key_schema: input.key_schema,
            attribute_definitions: input.attribute_definitions,
            table_status: Some(response_status),
            creation_date_time: Some(aws_smithy_types::DateTime::from_secs_f64(creation_epoch)),
            table_size_bytes: Some(0),
            item_count: Some(0),
            table_arn: Some(table_arn),
            table_id: table_id_desc,
            provisioned_throughput: provisioned_throughput_desc,
            billing_mode_summary,
            global_secondary_indexes: gsis,
            local_secondary_indexes: lsis,
            stream_specification: input.stream_specification,
            latest_stream_arn,
            latest_stream_label: stream_label,
            deletion_protection_enabled: input.deletion_protection_enabled,
            sse_description: None,
            table_class_summary: None,
            // Generated fields not used by ExtendDB:
            global_table_version: None,
            replicas: None,
            global_table_witnesses: None,
            global_table_settings_replication_mode: None,
            restore_summary: None,
            archival_summary: None,
            on_demand_throughput: None,
            warm_throughput: None,
            multi_region_consistency: None,
        })
    }
}
