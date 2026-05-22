// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Helper types and methods for `TableEngine` operations.

use aws_sdk_dynamodb_server::model::{IndexName, IndexStatus, StreamArn, TableId, TableName};
use aws_sdk_dynamodb_server::model::{
    AttributeDefinition, BillingMode, BillingModeSummary,
    GlobalSecondaryIndexDescription as GsiDescription, KeySchemaElement,
    LocalSecondaryIndexDescription as LsiDescription, Projection,
    ProvisionedThroughputDescription, TableDescription, TableStatus,
};
use extenddb_core::types::catalog_serde;
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{index_arn, stream_arn};

use crate::PostgresEngine;
use crate::data;

/// Row type for table metadata queries.
#[derive(sqlx::FromRow)]
pub(crate) struct TableRow {
    pub table_name: String,
    pub key_schema: serde_json::Value,
    pub attribute_definitions: serde_json::Value,
    pub billing_mode: String,
    pub provisioned_throughput: Option<serde_json::Value>,
    pub stream_specification: Option<serde_json::Value>,
    pub table_status: String,
    pub creation_epoch: Option<f64>,
    pub table_size_bytes: i64,
    pub item_count: i64,
    pub table_arn: String,
    pub table_id: String,
    pub deletion_protection_enabled: bool,
    pub stream_label: Option<String>,
}

/// Row type for index metadata queries.
#[derive(sqlx::FromRow)]
pub(crate) struct IndexRow {
    pub index_name: String,
    pub index_id: String,
    pub index_type: String,
    pub key_schema: serde_json::Value,
    pub projection: serde_json::Value,
    pub index_status: String,
    pub provisioned_throughput: Option<serde_json::Value>,
}

impl PostgresEngine {
    /// SQL table name for a GSI data table (static version for use outside `data` module).
    pub(crate) fn index_table_name_static(index_id: &str) -> String {
        data::index_table_name(index_id)
    }

    /// Backfill existing items from the base table into a newly created GSI.
    ///
    /// Uses batched reads with OFFSET/LIMIT to avoid loading all items into
    /// memory at once (CB-19).
    // S2: Parameters mirror the SQL schema dimensions (account, table, index,
    // key schemas, attribute defs, projection). A wrapper struct would obscure
    // the call site without adding clarity.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn backfill_gsi(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        table_id: &str,
        index_id: &str,
        index_key_schema: &[KeySchemaElement],
        attr_defs: &[AttributeDefinition],
        base_key_schema: &[KeySchemaElement],
        base_attr_defs: &[AttributeDefinition],
        projection: &Projection,
    ) -> Result<(), StorageError> {
        const BATCH_SIZE: i64 = 500;

        let base_table = data::data_table_name(table_id);
        let idx_table = data::index_table_name(index_id);

        let idx_sks = data::all_sort_key_info(index_key_schema, attr_defs);
        let base_sks = data::all_sort_key_info(base_key_schema, base_attr_defs);

        let sql = format!(
            "SELECT item_data FROM {base_table} ORDER BY pk, sk_s, sk_n, sk_b LIMIT $1 OFFSET $2"
        );
        let mut offset: i64 = 0;
        loop {
            let rows: Vec<(serde_json::Value,)> = sqlx::query_as(&sql)
                .bind(BATCH_SIZE)
                .bind(offset)
                .fetch_all(&mut **tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            if rows.is_empty() {
                break;
            }

            // BATCH_SIZE=500, always fits in i64.
            let batch_len = i64::from(u16::try_from(rows.len()).unwrap_or(u16::MAX));

            for (item_json,) in rows {
                let item = data::json_to_item(item_json)?;

                let has_all_keys = index_key_schema
                    .iter()
                    .all(|ks| item.contains_key(ks.attribute_name.as_str()));
                if !has_all_keys {
                    continue;
                }

                let projected = data::project_item_for_index(
                    &item,
                    index_key_schema,
                    base_key_schema,
                    projection,
                );

                data::insert_index_row_multi(
                    tx,
                    &idx_table,
                    &item,
                    &projected,
                    index_key_schema,
                    base_key_schema,
                    attr_defs,
                    &idx_sks,
                    &base_sks,
                )
                .await?;
            }

            if batch_len < BATCH_SIZE {
                break;
            }
            offset += batch_len;
        }

        Ok(())
    }

    // TODO(fidelity): These two queries are not in a transaction. Under concurrent
    // UpdateTable (future phase), the table row and index rows could be read at
    // different points in time, producing an inconsistent snapshot. Wrap in a
    // transaction or use SELECT ... FOR SHARE when concurrent DDL is supported.
    pub(crate) async fn build_table_description(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> Result<TableDescription, StorageError> {
        let row: Option<TableRow> = sqlx::query_as(
            r"SELECT table_name, key_schema, attribute_definitions, billing_mode,
                      provisioned_throughput, stream_specification, table_status,
                      EXTRACT(EPOCH FROM creation_date_time)::FLOAT8 as creation_epoch,
                      table_size_bytes, item_count, table_arn, table_id,
                      deletion_protection_enabled, stream_label
               FROM tables WHERE account_id = $1 AND table_name = $2",
        )
        .bind(account_id)
        .bind(table_name)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;

        let row = row.ok_or_else(|| StorageError::TableNotFound(table_name.to_owned()))?;

        let index_rows: Vec<IndexRow> = sqlx::query_as(
            r"SELECT index_name, index_id, index_type, key_schema, projection,
                      index_status, provisioned_throughput
               FROM indexes WHERE table_id = $1",
        )
        .bind(&row.table_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;

        self.build_table_description_from_row(account_id, row, index_rows)
    }

    pub(crate) fn build_table_description_from_row(
        &self,
        account_id: &str,
        row: TableRow,
        index_rows: Vec<IndexRow>,
    ) -> Result<TableDescription, StorageError> {
        let mut gsis: Vec<GsiDescription> = Vec::new();
        let mut lsis: Vec<LsiDescription> = Vec::new();

        for idx in index_rows {
            let ks = catalog_serde::key_schema_from_json(idx.key_schema)
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            let proj = catalog_serde::projection_from_json(idx.projection)
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            if idx.index_type == "GSI" {
                // F-1: Deserialize ProvisionedThroughputDescription from stored JSON.
                let pt: Option<ProvisionedThroughputDescription> = idx
                    .provisioned_throughput
                    .map(|v| catalog_serde::provisioned_throughput_description_from_json(v))
                    .transpose()
                    .unwrap_or(None);

                let index_name_val = IndexName::try_from(
                    idx.index_name.clone()
                ).ok();

                let index_status_val = match idx.index_status.as_str() {
                    "ACTIVE" => Some(IndexStatus::Active),
                    "CREATING" => Some(IndexStatus::Creating),
                    "UPDATING" => Some(IndexStatus::Updating),
                    "DELETING" => Some(IndexStatus::Deleting),
                    _ => None,
                };

                gsis.push(GsiDescription {
                    index_name: index_name_val,
                    key_schema: Some(ks),
                    projection: Some(proj),
                    index_status: index_status_val,
                    backfilling: None,
                    provisioned_throughput: pt,
                    index_size_bytes: Some(0),
                    item_count: Some(0),
                    index_arn: Some(index_arn(
                        &self.region,
                        account_id,
                        &row.table_name,
                        &idx.index_name,
                    )),
                    on_demand_throughput: None,
                    warm_throughput: None,
                });
            } else {
                let index_name_val = IndexName::try_from(
                    idx.index_name.clone()
                ).ok();
                lsis.push(LsiDescription {
                    index_name: index_name_val,
                    key_schema: Some(ks),
                    projection: Some(proj),
                    index_size_bytes: Some(0),
                    item_count: Some(0),
                    index_arn: Some(index_arn(
                        &self.region,
                        account_id,
                        &row.table_name,
                        &idx.index_name,
                    )),
                });
            }
        }

        let key_schema = catalog_serde::key_schema_from_json(row.key_schema)
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let attr_defs = catalog_serde::vec_attribute_definition_from_json(row.attribute_definitions)
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let stream_spec = row
            .stream_specification
            .map(|v| catalog_serde::stream_specification_from_json(v))
            .transpose()
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        // Extract RCU/WCU from stored provisioned throughput JSON.
        let (rcu, wcu) = match &row.provisioned_throughput {
            Some(v) => {
                let rcu = v.get("ReadCapacityUnits").and_then(|r| r.as_i64()).unwrap_or(0);
                let wcu = v.get("WriteCapacityUnits").and_then(|r| r.as_i64()).unwrap_or(0);
                (rcu, wcu)
            }
            None => (0, 0),
        };

        // Fix #12: Unknown table_status is an error, not a silent fallback
        let table_status = match row.table_status.as_str() {
            "ACTIVE" => TableStatus::Active,
            "CREATING" => TableStatus::Creating,
            "DELETING" => TableStatus::Deleting,
            "UPDATING" => TableStatus::Updating,
            other => {
                return Err(StorageError::Internal(format!(
                    "unknown table status in database: {other}"
                )));
            }
        };

        let creation_epoch = row.creation_epoch.unwrap_or(0.0);

        let billing_mode_summary = if row.billing_mode == "PAY_PER_REQUEST" {
            Some(BillingModeSummary {
                billing_mode: Some(BillingMode::PayPerRequest),
                last_update_to_pay_per_request_date_time: Some(
                    aws_smithy_types::DateTime::from_secs_f64(creation_epoch)
                ),
            })
        } else {
            None
        };

        let latest_stream_arn = row
            .stream_label
            .as_ref()
            .map(|label| {
                let arn = stream_arn(&self.region, account_id, &row.table_name, label);
                StreamArn::try_from(arn).ok()
            })
            .flatten();

        let provisioned_throughput_desc = catalog_serde::provisioned_throughput_description_from_json(
            serde_json::json!({
                "ReadCapacityUnits": rcu,
                "WriteCapacityUnits": wcu,
                "NumberOfDecreasesToday": 0
            })
        ).ok();

        let table_name_desc = TableName::try_from(row.table_name.clone()).ok();
        let table_id_desc = TableId::try_from(row.table_id.clone()).ok();

        Ok(TableDescription {
            table_name: table_name_desc,
            key_schema: Some(key_schema),
            attribute_definitions: Some(attr_defs),
            table_status: Some(table_status),
            creation_date_time: Some(aws_smithy_types::DateTime::from_secs_f64(creation_epoch)),
            table_size_bytes: Some(row.table_size_bytes),
            item_count: Some(row.item_count),
            table_arn: Some(row.table_arn),
            table_id: table_id_desc,
            provisioned_throughput: provisioned_throughput_desc,
            billing_mode_summary,
            global_secondary_indexes: if gsis.is_empty() { None } else { Some(gsis) },
            local_secondary_indexes: if lsis.is_empty() { None } else { Some(lsis) },
            stream_specification: stream_spec,
            latest_stream_arn,
            latest_stream_label: row.stream_label,
            deletion_protection_enabled: Some(row.deletion_protection_enabled),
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
