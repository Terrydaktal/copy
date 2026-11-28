//! Library entry point for the `copy-rs` command and its internal modules.

mod app;
mod cli;
mod domain;
mod output;
mod plan;
mod runtime;
mod transfer;

#[cfg(feature = "jemalloc")]
use jemallocator::Jemalloc;

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

pub fn run() -> i32 {
    app::run()
}

/// Identity of this executable, not of the separately versioned fsx dependency.
pub(crate) fn build_info() -> fsx::build_info::BuildInfo {
    fsx::build_info::BuildInfo {
        git_sha: env!("FSX_APP_GIT_SHA"),
        git_dirty: env!("FSX_APP_GIT_DIRTY") == "true",
        ..fsx::build_info::current(env!("CARGO_PKG_NAME"), env!("CARGO_PKG_VERSION"))
    }
}
