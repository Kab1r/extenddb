<!-- Copyright 2026 ExtendDB contributors / Kabir Kwatra (downstream fork)
     SPDX-License-Identifier: Apache-2.0 -->

# Integration with `aws-community-server-sdk-rust`

This fork of ExtendDB is structured to be built on top of generated DynamoDB
server crates produced by [`aws-community-server-sdk-rust`][repo] (a sibling
repository that generates Rust *server* SDKs from AWS Smithy models via
smithy-rs's server codegen).

Upstream baseline: this work derives from `ExtendDB/extenddb` commit `85c65f35ed299de3bbdfa2a91a2becc645d997fe`.

## Prerequisite layout

The fork expects this directory arrangement on disk:

```
~/Documents/
├── extenddb/                           ← this repo (the fork)
└── aws-community-server-sdk-rust/      ← sibling clone of the SDK repo
    ├── crates/servers/dynamodb/        ← consumed via path dep
    ├── crates/servers/dynamodbstreams/ ← consumed via path dep
    └── vendor/smithy-rs/               ← consumed via `[patch.crates-io]`
```

Both repos must be cloned with their current default branches. The SDK repo
must be bootstrapped (`cargo xtask bootstrap` from its directory) at least
once so that `vendor/smithy-rs` is populated.

## Why the `[patch.crates-io]` block

`aws-sdk-dynamodb-server` (and its streams sibling) are generated against a
fork of smithy-rs (`Kab1r/smithy-rs`) that carries server-codegen fixes not
yet upstream in `smithy-lang/smithy-rs`. The generated code expects the
patched `aws-smithy-http-server` runtime. Without `[patch.crates-io]`, Cargo
would resolve a published 0.66.4 from crates.io that lacks those fixes, and
linking would fail with missing-symbol errors.

When the fork's patches land in upstream smithy-rs and a release ships, the
patch block can be removed.

## MSRV

The generated crates pin `rust-version = "1.91"`. This is higher than
ExtendDB's upstream MSRV of 1.85. The effective MSRV of this fork is **1.91**
as long as it depends on the generated crates.

## Refreshing from upstream ExtendDB

```sh
git remote add upstream https://github.com/ExtendDB/extenddb.git  # one-time
git fetch upstream
git rebase upstream/main
# Resolve any conflicts in crates/core/src/types/, crates/server/, crates/engine/,
# and crates/storage*. The most common conflict source is upstream renaming or
# adding fields to types we've replaced with generated equivalents.
```

[repo]: https://github.com/Kab1r/aws-community-server-sdk-rust
