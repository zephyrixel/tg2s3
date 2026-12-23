mod cleanup;
mod download;
mod range;
pub(crate) mod segments;
mod sending;
pub(crate) use range::exact_range_stream;
mod upload;
pub(crate) use sending::SendSchedule;

pub(crate) const STREAM_BUFFER_SIZE: usize = 1024 * 1024;

pub(crate) use download::{ReadMode, range_stream};
pub(crate) use upload::{UploadContext, cleanup_stale_spools, spool_bytes, upload};
