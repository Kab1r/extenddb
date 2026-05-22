// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DescribeLimits` operation handler.

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use aws_sdk_dynamodb_server::output::DescribeLimitsOutput;

use crate::OperationContext;

/// Handle `DescribeLimits` — return account-level throughput limits.
///
/// REQ-CTRL-019: DescribeLimits returns configured account and table limits.
///
/// # Errors
///
/// Returns `DynamoDbError` on validation failure.
pub fn handle_describe_limits(
    limits: &LimitsConfig,
    _ctx: &OperationContext,
) -> Result<DescribeLimitsOutput, DynamoDbError> {
    use aws_sdk_dynamodb_server::model::PositiveLongObject;
    let to_plo = |v: u64| {
        i64::try_from(v)
            .ok()
            .and_then(|n| PositiveLongObject::try_from(n).ok())
    };
    let output = DescribeLimitsOutput {
        account_max_read_capacity_units: to_plo(limits.per_account_max_rcu),
        account_max_write_capacity_units: to_plo(limits.per_account_max_wcu),
        table_max_read_capacity_units: to_plo(limits.per_table_max_rcu),
        table_max_write_capacity_units: to_plo(limits.per_table_max_wcu),
    };
    Ok(output)
}
