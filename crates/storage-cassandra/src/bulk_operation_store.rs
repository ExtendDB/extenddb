// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `BulkOperationStore` for the Cassandra backend.
//!
//! Bulk operations are not implemented on this backend in this version, so
//! it takes the trait's defaults. They refuse with the unsupported-feature
//! message, which the engine surfaces to the client as a
//! `ValidationException`, matching how this backend reports other
//! capabilities it does not carry, and count no operation on a table.

use extenddb_storage::BulkOperationStore;

use crate::CassandraEngine;

impl BulkOperationStore for CassandraEngine {}
