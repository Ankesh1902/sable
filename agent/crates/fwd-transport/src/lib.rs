//! Transport: batching, compression and delivery for the Sable forwarder.
//!
//! Layering, bottom-up:
//!
//! * [`compress`] — zstd envelope, with a stored fallback for incompressible data.
//! * [`batch`] — size/time-bounded batch assembly.
//! * [`backoff`] — jittered exponential retry pacing.
//! * [`driver`] — the delivery state machine (retry vs. halt), tested against a
//!   mock sender so outage behaviour is verified without a network.
//! * [`tls`] — mTLS material loading and verification, shared by the client and
//!   the `sable-ctl` diagnostics command.
//!
//! The wire protocol itself is the gRPC service defined in
//! `api/proto/ingest/v1`; [`driver::Sender`] is the seam the HTTP/2 adapter (and
//! the tests) plug into.

#![forbid(unsafe_code)]

pub mod backoff;
pub mod batch;
pub mod compress;
pub mod driver;
pub mod tls;

pub use batch::{BatchLimits, Batcher};
pub use compress::{compress, decompress, Algorithm};
pub use driver::{Driver, DriverState, Outbound, SendOutcome, Sender};
