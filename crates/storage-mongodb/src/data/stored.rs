// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Reading documents whose field names come from item attribute names.
//!
//! The driver turns each document a `Collection<Document>` returns into a
//! [`Document`] through its serde `Deserialize` impl, and that impl reads a
//! field named after a BSON extended JSON key (`$oid`, `$date`,
//! `$numberLong`, `$binary` and the rest) as the start of the typed value
//! that key names. An item's attribute names and map keys are stored as
//! field names, and `DynamoDB` accepts these names, so a document holding
//! one at any depth failed to read: the field's value is the attribute's
//! type wrapper, such as `{"S": "x"}`, not the typed body the key expects,
//! and the read ended with an error such as "invalid type: map, expected
//! hexstring or byte array".
//!
//! [`StoredDoc`] reads the document as raw BSON and converts it element by
//! element, which keeps every field name as a name and every value as the
//! BSON it was stored as. The stored form does not change, so a document
//! any release wrote reads back as it was written.
//!
//! Every collection the backend reads item documents from is typed
//! `Collection<StoredDoc>` where it reads: the data collection of a table
//! or an index, the stream records, and the copies a backup keeps. A handle
//! that only writes or updates may stay `Collection<Document>`, since
//! nothing decodes through it. An aggregation returns `Document`s unless
//! its cursor is retyped to [`StoredDoc`].

use std::borrow::Borrow;
use std::ops::{Deref, DerefMut};

use bson::{Document, RawDocumentBuf};
use serde::{Deserialize, Deserializer, Serialize};

/// A document read from, or written to, a collection that holds item data.
///
/// It writes as the [`Document`] it wraps and reads without the extended
/// JSON reading of field names (see the module documentation).
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(transparent)]
pub(crate) struct StoredDoc(pub(crate) Document);

impl<'de> Deserialize<'de> for StoredDoc {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = RawDocumentBuf::deserialize(deserializer)?;
        Document::try_from(raw.as_ref())
            .map(Self)
            .map_err(serde::de::Error::custom)
    }
}

impl Deref for StoredDoc {
    type Target = Document;

    fn deref(&self) -> &Document {
        &self.0
    }
}

impl DerefMut for StoredDoc {
    fn deref_mut(&mut self) -> &mut Document {
        &mut self.0
    }
}

impl Borrow<Document> for StoredDoc {
    fn borrow(&self) -> &Document {
        &self.0
    }
}

impl From<Document> for StoredDoc {
    fn from(doc: Document) -> Self {
        Self(doc)
    }
}

impl From<StoredDoc> for Document {
    fn from(doc: StoredDoc) -> Self {
        doc.0
    }
}

#[cfg(test)]
mod tests {
    use bson::{Bson, doc};

    use super::*;

    /// Every field name the extended JSON reading of `bson::Document` takes
    /// as a typed value, and names next to them it takes as names.
    const EXTENDED_JSON_KEYS: [&str; 18] = [
        "$oid",
        "$numberLong",
        "$numberInt",
        "$numberDouble",
        "$numberDecimal",
        "$date",
        "$binary",
        "$regularExpression",
        "$minKey",
        "$maxKey",
        "$timestamp",
        "$code",
        "$symbol",
        "$undefined",
        "$uuid",
        "$dbPointer",
        "$scope",
        "$numberDecimalBytes",
    ];

    fn stored(name: &str) -> Document {
        doc! {
            "_id": "p",
            "item_data": {
                "pk": { "S": "p" },
                name: { "S": "x" },
                "m": { "M": { name: { "S": "y" }, "z": { "M": { name: { "N": "1" } } } } },
                "l": { "L": [ { "M": { name: { "BOOL": true } } } ] },
            },
        }
    }

    /// The driver reads a document with `bson::from_slice` on its raw bytes.
    #[test]
    fn a_stored_doc_reads_every_extended_json_key_as_a_name() {
        for name in EXTENDED_JSON_KEYS {
            let doc = stored(name);
            let bytes = RawDocumentBuf::from_document(&doc).expect("raw");
            let read: StoredDoc = bson::from_slice(bytes.as_bytes())
                .unwrap_or_else(|e| panic!("{name}: StoredDoc read failed: {e}"));
            assert_eq!(read.0, doc, "{name}");
        }
    }

    /// The same bytes read as a `Document`, which is how the driver read
    /// them before, fail for every one of these names.
    #[test]
    fn a_document_read_fails_for_every_extended_json_key() {
        for name in EXTENDED_JSON_KEYS {
            let bytes = RawDocumentBuf::from_document(&stored(name)).expect("raw");
            let read: Result<Document, _> = bson::from_slice(bytes.as_bytes());
            assert!(read.is_err(), "{name}: a Document read succeeded");
        }
    }

    /// Values keep their BSON types, including the ones the extended JSON
    /// keys describe, so a document holding them reads back unchanged.
    #[test]
    fn a_stored_doc_keeps_bson_values() {
        let doc = doc! {
            "_id": bson::oid::ObjectId::new(),
            "n": Bson::Decimal128("1.5".parse().expect("decimal")),
            "i": 7_i64,
            "t": bson::DateTime::from_millis(5),
            "b": Bson::Binary(bson::Binary {
                subtype: bson::spec::BinarySubtype::Generic,
                bytes: vec![0, 1],
            }),
            "$oid": { "$numberLong": { "S": "1" } },
        };
        let bytes = RawDocumentBuf::from_document(&doc).expect("raw");
        let read: StoredDoc = bson::from_slice(bytes.as_bytes()).expect("read");
        assert_eq!(read.0, doc);
    }
}
