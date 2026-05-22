// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Shared PostgreSQL error classification helpers.

use aws_sdk_dynamodb_server::model::AttributeName;
use aws_sdk_dynamodb_server::model::CancellationReason;
use extenddb_core::types::Item;

/// Check if a sqlx error is a unique constraint violation (PG error code 23505).
pub(crate) fn is_unique_violation(e: &sqlx::Error) -> bool {
    if let sqlx::Error::Database(db_err) = e {
        return db_err.code().as_deref() == Some("23505");
    }
    false
}

/// Check if a sqlx error is a foreign key violation (PG error code 23503).
pub(crate) fn is_fk_violation(e: &sqlx::Error) -> bool {
    if let sqlx::Error::Database(db_err) = e {
        return db_err.code().as_deref() == Some("23503");
    }
    false
}

/// Construct a no-op `CancellationReason` (all fields None — indicates no error for this slot).
pub(crate) fn cancellation_reason_none() -> CancellationReason {
    CancellationReason { item: None, code: None, message: None }
}

/// Construct a `CancellationReason` for a validation error.
pub(crate) fn cancellation_reason_validation_error(msg: String) -> CancellationReason {
    CancellationReason {
        item: None,
        code: Some("ValidationError".to_owned()),
        message: Some(msg),
    }
}

/// Construct a `CancellationReason` for a failed condition check, optionally including
/// the item that failed the check.
pub(crate) fn cancellation_reason_condition_check_failed(item: Option<Item>) -> CancellationReason {
    CancellationReason {
        item: item.map(|i| {
            i.into_iter()
                .filter_map(|(k, v)| AttributeName::try_from(k).ok().map(|ak| (ak, v)))
                .collect()
        }),
        code: Some("ConditionalCheckFailed".to_owned()),
        message: None,
    }
}
