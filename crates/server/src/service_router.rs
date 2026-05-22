// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Axum-compatible router builders for smithy-rs generated services.
//!
//! The generated `service_impl::into_router` functions return services typed as
//! `Route<hyper::body::Incoming>`, which are incompatible with axum's body type
//! (`axum::body::Body`). This module provides equivalent `into_axum_router`
//! functions that produce services using `Route<axum::body::Body>`.
//!
//! The trait impls for `FromRequest<AwsJson1_0, B>` on each generated input type are
//! already generic over `B: HttpBody`, so they work fine with `axum::body::Body`.
//! The only issue is the hardcoded `hyper::body::Incoming` in `into_router`'s return
//! type annotation. We work around that by using the builder API directly with an
//! explicit axum-body return type.

use std::sync::Arc;

use aws_sdk_dynamodb_server::service_impl::DynamoDb20120810Operations;
use aws_sdk_dynamodbstreams_server::service_impl::DynamoDbStreams20120810Operations;
use bytes::Bytes;
use http_body_util::Full;

/// The body type used for smithy services. `Full<Bytes>` has `Error = Infallible`
/// which satisfies the `RequestRejection: From<B::Error>` constraint. The dispatch
/// handler in `target_router.rs` buffers the axum body to `Bytes` before forwarding.
pub(crate) type SmithyBody = Full<Bytes>;

pub(crate) type DdbService = aws_sdk_dynamodb_server::DynamoDb20120810<
    ::aws_smithy_http_server::routing::RoutingService<
        ::aws_smithy_http_server::protocol::aws_json::router::AwsJsonRouter<
            ::aws_smithy_http_server::routing::Route<SmithyBody>,
        >,
        ::aws_smithy_http_server::protocol::aws_json_10::AwsJson1_0,
    >,
>;

pub(crate) type StreamsService = aws_sdk_dynamodbstreams_server::DynamoDbStreams20120810<
    ::aws_smithy_http_server::routing::RoutingService<
        ::aws_smithy_http_server::protocol::aws_json::router::AwsJsonRouter<
            ::aws_smithy_http_server::routing::Route<SmithyBody>,
        >,
        ::aws_smithy_http_server::protocol::aws_json_10::AwsJson1_0,
    >,
>;

/// Build an axum-compatible DynamoDB service from an `ExtendDb` implementor.
///
/// Equivalent to `aws_sdk_dynamodb_server::service_impl::into_router` but produces
/// `Route<axum::body::Body>` instead of `Route<hyper::body::Incoming>`, making it
/// directly usable as an axum tower service.
pub(crate) fn into_ddb_axum_router<T>(svc: T) -> DdbService
where
    T: DynamoDb20120810Operations,
{
    use aws_sdk_dynamodb_server::service_impl::DynamoDb20120810Operations as Ops;
    let svc = Arc::new(svc);
    let config = aws_sdk_dynamodb_server::service_impl::__ConfigBuildOrUnwrap::__build_or_unwrap(
        aws_sdk_dynamodb_server::DynamoDb20120810Config::builder().build(),
    );
    aws_sdk_dynamodb_server::DynamoDb20120810::builder(config)
        .batch_execute_statement({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::batch_execute_statement(&*svc, input).await } }
        })
        .batch_get_item({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::batch_get_item(&*svc, input).await } }
        })
        .batch_write_item({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::batch_write_item(&*svc, input).await } }
        })
        .create_backup({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::create_backup(&*svc, input).await } }
        })
        .create_global_table({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::create_global_table(&*svc, input).await } }
        })
        .create_table({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::create_table(&*svc, input).await } }
        })
        .delete_backup({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::delete_backup(&*svc, input).await } }
        })
        .delete_item({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::delete_item(&*svc, input).await } }
        })
        .delete_resource_policy({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::delete_resource_policy(&*svc, input).await } }
        })
        .delete_table({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::delete_table(&*svc, input).await } }
        })
        .describe_backup({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::describe_backup(&*svc, input).await } }
        })
        .describe_continuous_backups({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::describe_continuous_backups(&*svc, input).await } }
        })
        .describe_contributor_insights({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::describe_contributor_insights(&*svc, input).await } }
        })
        .describe_endpoints({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::describe_endpoints(&*svc, input).await } }
        })
        .describe_export({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::describe_export(&*svc, input).await } }
        })
        .describe_global_table({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::describe_global_table(&*svc, input).await } }
        })
        .describe_global_table_settings({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::describe_global_table_settings(&*svc, input).await } }
        })
        .describe_import({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::describe_import(&*svc, input).await } }
        })
        .describe_kinesis_streaming_destination({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::describe_kinesis_streaming_destination(&*svc, input).await } }
        })
        .describe_limits({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::describe_limits(&*svc, input).await } }
        })
        .describe_table({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::describe_table(&*svc, input).await } }
        })
        .describe_table_replica_auto_scaling({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::describe_table_replica_auto_scaling(&*svc, input).await } }
        })
        .describe_time_to_live({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::describe_time_to_live(&*svc, input).await } }
        })
        .disable_kinesis_streaming_destination({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::disable_kinesis_streaming_destination(&*svc, input).await } }
        })
        .enable_kinesis_streaming_destination({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::enable_kinesis_streaming_destination(&*svc, input).await } }
        })
        .execute_statement({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::execute_statement(&*svc, input).await } }
        })
        .execute_transaction({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::execute_transaction(&*svc, input).await } }
        })
        .export_table_to_point_in_time({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::export_table_to_point_in_time(&*svc, input).await } }
        })
        .get_item({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::get_item(&*svc, input).await } }
        })
        .get_resource_policy({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::get_resource_policy(&*svc, input).await } }
        })
        .import_table({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::import_table(&*svc, input).await } }
        })
        .list_backups({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::list_backups(&*svc, input).await } }
        })
        .list_contributor_insights({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::list_contributor_insights(&*svc, input).await } }
        })
        .list_exports({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::list_exports(&*svc, input).await } }
        })
        .list_global_tables({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::list_global_tables(&*svc, input).await } }
        })
        .list_imports({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::list_imports(&*svc, input).await } }
        })
        .list_tables({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::list_tables(&*svc, input).await } }
        })
        .list_tags_of_resource({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::list_tags_of_resource(&*svc, input).await } }
        })
        .put_item({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::put_item(&*svc, input).await } }
        })
        .put_resource_policy({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::put_resource_policy(&*svc, input).await } }
        })
        .query({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::query(&*svc, input).await } }
        })
        .restore_table_from_backup({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::restore_table_from_backup(&*svc, input).await } }
        })
        .restore_table_to_point_in_time({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::restore_table_to_point_in_time(&*svc, input).await } }
        })
        .scan({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::scan(&*svc, input).await } }
        })
        .tag_resource({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::tag_resource(&*svc, input).await } }
        })
        .transact_get_items({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::transact_get_items(&*svc, input).await } }
        })
        .transact_write_items({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::transact_write_items(&*svc, input).await } }
        })
        .untag_resource({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::untag_resource(&*svc, input).await } }
        })
        .update_continuous_backups({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::update_continuous_backups(&*svc, input).await } }
        })
        .update_contributor_insights({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::update_contributor_insights(&*svc, input).await } }
        })
        .update_global_table({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::update_global_table(&*svc, input).await } }
        })
        .update_global_table_settings({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::update_global_table_settings(&*svc, input).await } }
        })
        .update_item({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::update_item(&*svc, input).await } }
        })
        .update_kinesis_streaming_destination({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::update_kinesis_streaming_destination(&*svc, input).await } }
        })
        .update_table({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::update_table(&*svc, input).await } }
        })
        .update_table_replica_auto_scaling({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::update_table_replica_auto_scaling(&*svc, input).await } }
        })
        .update_time_to_live({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::update_time_to_live(&*svc, input).await } }
        })
        .build_unchecked()
}

/// Build an axum-compatible DynamoDB Streams service from an `ExtendDb` implementor.
pub(crate) fn into_streams_axum_router<T>(svc: T) -> StreamsService
where
    T: DynamoDbStreams20120810Operations,
{
    use aws_sdk_dynamodbstreams_server::service_impl::DynamoDbStreams20120810Operations as Ops;
    let svc = Arc::new(svc);
    let config = aws_sdk_dynamodbstreams_server::service_impl::__ConfigBuildOrUnwrap::__build_or_unwrap(
        aws_sdk_dynamodbstreams_server::DynamoDbStreams20120810Config::builder().build(),
    );
    aws_sdk_dynamodbstreams_server::DynamoDbStreams20120810::builder(config)
        .describe_stream({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::describe_stream(&*svc, input).await } }
        })
        .get_records({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::get_records(&*svc, input).await } }
        })
        .get_shard_iterator({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::get_shard_iterator(&*svc, input).await } }
        })
        .list_streams({
            let svc = Arc::clone(&svc);
            move |input| { let svc = Arc::clone(&svc); async move { Ops::list_streams(&*svc, input).await } }
        })
        .build_unchecked()
}
