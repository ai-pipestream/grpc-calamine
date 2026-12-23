// SPDX-License-Identifier: Apache-2.0

//! `OpenWorkbook`: receive the upload, open the workbook, hand its id over.

use std::sync::Arc;
use std::time::{Duration, Instant};

use calamine::HeaderRow;
use tonic::{Response, Status, Streaming};

use super::{CalamineGrpc, accept_chunk, open_options, store_error_status};
use crate::proto::v1 as pb;
use crate::store::{StoreError, WorkbookStore};

/// A workbook that was opened but whose id no client has been given yet.
/// Dropped, it closes the workbook.
///
/// A parse cannot be interrupted, so when a client cancels or its deadline
/// passes during one, the parse runs to its end and registers a workbook
/// under an id nobody will ever learn. This is what the parse returns, so
/// when no call is left to take it, the workbook goes at once instead of
/// waiting out the idle TTL with its memory and its place in the store.
struct Unclaimed {
    store: Arc<WorkbookStore>,
    /// The answer that gives a client the id, and with it the workbook.
    /// `None` once a client has it. The workbook itself is not held here:
    /// dropping this must not be what frees it.
    answer: Option<pb::OpenWorkbookResponse>,
    parse_time: Duration,
}

impl Unclaimed {
    /// Open `bytes` in `store`. Blocking, as [`WorkbookStore::open`] is.
    fn open(
        store: Arc<WorkbookStore>,
        bytes: Vec<u8>,
        format_hint: pb::WorkbookFormat,
        header_row: Option<HeaderRow>,
    ) -> Result<Self, StoreError> {
        let started = Instant::now();
        let (workbook_id, entry) = store.open(bytes, format_hint, header_row)?;
        Ok(Self {
            store,
            answer: Some(pb::OpenWorkbookResponse {
                workbook_id,
                detected_format: entry.format as i32,
                metadata: Some(entry.metadata.clone()),
            }),
            parse_time: started.elapsed(),
        })
    }

    fn claim(mut self) -> pb::OpenWorkbookResponse {
        self.answer.take().expect("claimed once, by value")
    }
}

impl Drop for Unclaimed {
    fn drop(&mut self) {
        let Some(answer) = &self.answer else {
            return;
        };
        if self.store.close(&answer.workbook_id) {
            eprintln!(
                "grpc-calamine: closed a workbook whose client left while it was being \
                 opened, which took {:?}; {} open, holding {} bytes",
                self.parse_time,
                self.store.len(),
                self.store.held_bytes()
            );
        }
    }
}

impl CalamineGrpc {
    /// The whole of `OpenWorkbook`.
    ///
    /// tonic drops this future when the client cancels and when the client's
    /// own deadline (`grpc-timeout`) passes, so nothing here needs to watch
    /// for either: the upload stops there, and a parse already running
    /// closes what it opened (see [`Unclaimed`]).
    pub(super) async fn receive_and_open(
        &self,
        stream: Streaming<pb::OpenWorkbookRequest>,
    ) -> Result<Response<pb::OpenWorkbookResponse>, Status> {
        // Admitted before a single frame is read, so a refused upload has
        // buffered nothing. The permit moves into the parse below and is
        // released when the workbook is parsed, or when the client leaves.
        let permit = self.admit_upload()?;
        let upload = self.receive_upload(stream);
        let (format_hint, header_row, bytes) = if self.upload_deadline.is_zero() {
            upload.await?
        } else {
            tokio::time::timeout(self.upload_deadline, upload)
                .await
                .map_err(|_| {
                    Status::deadline_exceeded(format!(
                        "the upload did not finish within {:?}; abandoning it so its \
                         upload slot can be reused (GRPC_CALAMINE_UPLOAD_DEADLINE_SECS)",
                        self.upload_deadline
                    ))
                })??
        };

        let store = Arc::clone(&self.store);
        let opened = tokio::task::spawn_blocking(move || {
            // Held until the parse ends even if the client has gone, so
            // abandoned uploads cannot pile up parses past the cap.
            let _permit = permit;
            Unclaimed::open(store, bytes, format_hint, header_row)
        })
        .await
        .map_err(|e| Status::internal(format!("parser task failed: {e}")))?
        .map_err(store_error_status)?;
        // The HTTP/2 layer polls this future before it looks for a cancel, so
        // one that came in during the parse would lose to the finished parse.
        // Giving way lets the connection read it and the layer act on it.
        // Three turns are what that takes when the cancel is still in the
        // socket; the fourth is spare. On an idle worker all four together cost
        // a microsecond.
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        Ok(Response::new(opened.claim()))
    }

    /// Read an upload's options and file bytes, refusing it as soon as it
    /// breaks a rule. Bounded per frame by the stall limit; the caller bounds
    /// it as a whole.
    async fn receive_upload(
        &self,
        mut stream: Streaming<pb::OpenWorkbookRequest>,
    ) -> Result<(pb::WorkbookFormat, Option<HeaderRow>, Vec<u8>), Status> {
        // First frame must carry the options.
        let first = next_frame(&mut stream, self.upload_stall)
            .await?
            .ok_or_else(|| Status::invalid_argument("empty upload: no frames received"))?;
        let Some(pb::open_workbook_request::Payload::Options(options)) = first.payload else {
            return Err(Status::invalid_argument(
                "first upload frame must carry `options`",
            ));
        };
        let (format_hint, header_row) = open_options(&options)?;

        // Remaining frames are file bytes; held in memory only.
        let mut bytes = Vec::new();
        while let Some(frame) = next_frame(&mut stream, self.upload_stall).await? {
            match frame.payload {
                // A frame that carries nothing would let a client keep an
                // upload alive without ever sending the workbook.
                Some(pb::open_workbook_request::Payload::Chunk(chunk)) if chunk.is_empty() => {
                    return Err(Status::invalid_argument(
                        "an upload chunk must carry at least one byte",
                    ));
                }
                Some(pb::open_workbook_request::Payload::Chunk(chunk)) => {
                    accept_chunk(&self.store, self.max_workbook_bytes, &mut bytes, &chunk)?;
                }
                _ => {
                    return Err(Status::invalid_argument(
                        "`options` frame must be the first and only options frame",
                    ));
                }
            }
        }
        if bytes.is_empty() {
            return Err(Status::invalid_argument("upload contained no file bytes"));
        }
        Ok((format_hint, header_row, bytes))
    }

    /// Take an upload slot, or refuse the upload.
    pub(super) fn admit_upload(&self) -> Result<tokio::sync::OwnedSemaphorePermit, Status> {
        Arc::clone(&self.upload_slots)
            .try_acquire_owned()
            .map_err(|_| {
                Status::resource_exhausted(
                    "too many uploads in progress; retry shortly or raise \
                     GRPC_CALAMINE_MAX_CONCURRENT_UPLOADS",
                )
            })
    }
}

/// The next upload frame, or `DEADLINE_EXCEEDED` once the client has sent
/// nothing for `stall`.
pub(super) async fn next_frame<T>(
    stream: &mut Streaming<T>,
    stall: std::time::Duration,
) -> Result<Option<T>, Status> {
    match tokio::time::timeout(stall, stream.message()).await {
        Ok(frame) => frame,
        Err(_) => Err(Status::deadline_exceeded(format!(
            "the client sent nothing for {stall:?} in the middle of an upload; \
             abandoning it so its upload slot can be reused"
        ))),
    }
}

#[cfg(test)]
mod tests;
