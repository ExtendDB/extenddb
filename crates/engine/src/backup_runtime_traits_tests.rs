// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The auto traits of `BackupRuntime`, checked at compile time in a native
//! build with the `backup` feature (the subsystem's type) and without it
//! (the store-less type of `src/backup_off.rs`). Both are `Send`, `Sync`
//! and `Unpin` and neither `UnwindSafe` nor `RefUnwindSafe`, so turning the
//! feature on removes no trait a caller relies on. A change to the
//! subsystem type's auto traits fails `cargo test -p extenddb-engine`, and
//! one to the store-less type's fails it with `--no-default-features`.

use std::panic::{RefUnwindSafe, UnwindSafe};

use crate::BackupRuntime;

fn send_sync_unpin<T: Send + Sync + Unpin>() {}
const _: fn() = send_sync_unpin::<BackupRuntime>;

// `T: AmbiguousIfUnwindSafe<_>` has one impl for every type and a second
// for an `UnwindSafe` type, so naming the item is ambiguous, and fails to
// compile, exactly when `BackupRuntime` is `UnwindSafe`.
trait AmbiguousIfUnwindSafe<A> {
    fn some_item() {}
}
impl<T: ?Sized> AmbiguousIfUnwindSafe<()> for T {}
impl<T: ?Sized + UnwindSafe> AmbiguousIfUnwindSafe<u8> for T {}
const _: fn() = || {
    let _ = <BackupRuntime as AmbiguousIfUnwindSafe<_>>::some_item;
};

// The same for `RefUnwindSafe`.
trait AmbiguousIfRefUnwindSafe<A> {
    fn some_item() {}
}
impl<T: ?Sized> AmbiguousIfRefUnwindSafe<()> for T {}
impl<T: ?Sized + RefUnwindSafe> AmbiguousIfRefUnwindSafe<u8> for T {}
const _: fn() = || {
    let _ = <BackupRuntime as AmbiguousIfRefUnwindSafe<_>>::some_item;
};
