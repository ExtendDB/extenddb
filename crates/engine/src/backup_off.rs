// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `BackupRuntime` of a native build without the `backup` feature.

/// The type of `OperationContext::backup` in a native build without the
/// `backup` feature. It holds no store, no job slots and no settings, and
/// no operation reads it: such a build does not know the store-backed
/// backup operations and answers them with `UnknownOperationException`.
/// It exists so that a crate that builds an `OperationContext` with a
/// struct literal, `backup:` included, compiles whether or not another
/// crate of the same build turns the feature on.
/// [`BackupRuntime::new`] has the signature of the feature's constructor;
/// every other item of the backup subsystem is compiled only with the
/// feature. It has the auto traits of the feature's type (it is `Send` and
/// `Sync`, and neither `UnwindSafe` nor `RefUnwindSafe`), so that turning
/// the feature on removes no trait a caller relies on.
pub struct BackupRuntime {
    // The feature's type holds its store as `Arc<dyn BackupStore>` inside
    // `ConfiguredStore`; this marker has the same auto traits without
    // naming a store.
    _no_store: std::marker::PhantomData<std::sync::Arc<dyn std::any::Any + Send + Sync>>,
}

impl BackupRuntime {
    /// A runtime that serves nothing. `max_concurrent_jobs` is ignored: it
    /// is taken so that a call compiles with the feature on or off.
    #[must_use]
    pub fn new(max_concurrent_jobs: usize) -> Self {
        let _ = max_concurrent_jobs;
        Self {
            _no_store: std::marker::PhantomData,
        }
    }
}

impl std::fmt::Debug for BackupRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackupRuntime").finish_non_exhaustive()
    }
}
