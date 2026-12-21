# extenddb-storage-couchbase

The Couchbase storage backend of the ExtendDB server (experimental). It is an
internal crate of the `extenddb` binary, built with
`cargo build --release --no-default-features --features couchbase`, and has no API
stability promise.

Setup, settings, Community Edition notes and known limitations are in
[`docs/couchbase-setup.md`](../../docs/couchbase-setup.md).

Items are stored as native Couchbase JSON documents, with the attributes at the top
level of the document and one `_xdb` object for the machinery, so SQL++, Search and
other Couchbase tools can read the data.
