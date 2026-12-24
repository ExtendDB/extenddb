// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A `jsonb` column that holds an item, read with every member name an
//! ordinary member.
//!
//! `sqlx` reads a `jsonb` value into a `serde_json::Value` with `Value`'s own
//! reader, and with `serde_json`'s `raw_value` feature on (every server build
//! has it) that reader takes an object whose first key is
//! `$serde_json::private::RawValue` for the JSON text its value holds. A map
//! attribute whose one member has that name is such an object, so the stored
//! item would not read back. [`ItemJson`] reads the column through
//! `extenddb_core::plain_json` instead (#2076).

use extenddb_core::plain_json::PlainValue;
use sqlx::postgres::{PgTypeInfo, PgValueRef};
use sqlx::types::Json;
use sqlx::{Decode, Postgres, Type};

/// The value of a `jsonb` column that holds an item or a stream record.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ItemJson(pub(crate) serde_json::Value);

impl From<ItemJson> for serde_json::Value {
    fn from(value: ItemJson) -> Self {
        value.0
    }
}

impl Type<Postgres> for ItemJson {
    fn type_info() -> PgTypeInfo {
        <Json<PlainValue> as Type<Postgres>>::type_info()
    }

    fn compatible(ty: &PgTypeInfo) -> bool {
        <Json<PlainValue> as Type<Postgres>>::compatible(ty)
    }
}

impl<'r> Decode<'r, Postgres> for ItemJson {
    fn decode(value: PgValueRef<'r>) -> Result<Self, sqlx::error::BoxDynError> {
        <Json<PlainValue> as Decode<'r, Postgres>>::decode(value).map(|json| ItemJson(json.0.0))
    }
}
