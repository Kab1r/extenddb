// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use aws_sdk_dynamodb_server::model::Endpoint;
use aws_sdk_dynamodb_server::output::DescribeEndpointsOutput;
use extenddb_core::error::DynamoDbError;

/// REQ-SDK-002: `DescribeEndpoints` returns the server's own address.
pub fn handle_describe_endpoints(server_addr: &str) -> Result<DescribeEndpointsOutput, DynamoDbError> {
    Ok(DescribeEndpointsOutput {
        endpoints: vec![Endpoint {
            address: server_addr.to_owned(),
            cache_period_in_minutes: 10,
        }],
    })
}
