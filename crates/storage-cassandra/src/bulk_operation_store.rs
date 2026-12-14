// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `BulkOperationStore` for the Cassandra backend.
//!
//! Bulk operations are not implemented on this backend in this version, so
//! it takes the trait's defaults.

use extenddb_storage::BulkOperationStore;

use crate::CassandraEngine;

impl BulkOperationStore for CassandraEngine {}
