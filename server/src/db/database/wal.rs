use super::*;

impl Database {
    // =========================================================================
    // WAL (Write-Ahead Log) Operations - Async
    // =========================================================================

    /// Check if WAL I/O has failed. When true, all writes must be NACKed.
    pub(super) fn is_wal_failed(&self) -> bool {
        self.wal_failed
    }

    /// Mark WAL as failed. Called on first I/O error.
    fn set_wal_failed(&mut self) {
        if !self.wal_failed {
            self.wal_failed = true;
            error!(
                "[STORAGE INTEGRITY] {}: WAL I/O failure detected. All writes will be NACKed until recovery.",
                self.id
            );
        }
    }

    /// Attempt to recover WAL after failure, by flushing the entries that
    /// couldn't be written. They stay buffered until they are on disk, so this
    /// tests the disk with data that has to be written anyway.
    pub(super) async fn try_recover_wal(&mut self) {
        if !self.wal_failed || self.wal_writer.is_none() {
            return;
        }

        match self.flush_wal().await {
            Ok(()) => {
                self.wal_failed = false;
                info!(
                    "[STORAGE INTEGRITY] {}: WAL recovered. Resuming normal write operations.",
                    self.id
                );
            }
            Err(e) => {
                debug!(
                    "[STORAGE INTEGRITY] {}: WAL recovery failed (will retry): {}",
                    self.id, e
                );
            }
        }
    }

    /// Notify the per-core storage worker that a WAL file was rotated and is ready for compaction.
    pub(super) async fn notify_compaction(&self) {
        if let (Some(tx), Some(data_dir), Some(session)) =
            (&self.compaction_tx, &self.data_dir, &self.blob_session)
        {
            // Write .compaction-queue marker for the external compactor binary.
            self.write_compaction_queue_marker().await;

            // Clone the CachedIO via clone_for_reading — shares the Rc-backed byte cache
            // so StorageWorker writes are immediately visible to our reads (write-through).
            let cached_io = match session.io().clone_for_reading().await {
                Ok(io) => io,
                Err(e) => {
                    warn!(
                        "[Persistence] {}: Failed to clone CachedIO for storage worker: {}",
                        self.id, e
                    );
                    return;
                }
            };

            let request = CompactionRequest {
                data_dir: data_dir.clone(),
                database_id: self.id.clone(),
                inbox_sender: self.inbox_sender.clone(),
                cached_io,
                blob_generation: self.blob_generation,
            };
            match tx.try_send(StorageWorkerMessage::Compact(request)) {
                Ok(_) => {
                    info!(
                        "[Persistence] {}: Sent compaction request to storage worker",
                        self.id
                    );
                }
                Err(_) => {
                    warn!(
                        "[Persistence] {}: Compaction channel full, skipping notification",
                        self.id
                    );
                }
            }
        }
    }

    /// Ask the StorageWorker to delete WAL files past the retention period. If its
    /// channel is full, the next load or compaction does it.
    pub(super) fn request_wal_cleanup(&self) {
        if let (Some(tx), Some(data_dir)) = (&self.compaction_tx, &self.data_dir) {
            let _ = tx.try_send(StorageWorkerMessage::CleanUpWal {
                data_dir: data_dir.clone(),
                database_id: self.id.clone(),
            });
        }
    }

    /// Notify the StorageWorker to clean up cached state for this database.
    pub(super) fn notify_storage_worker_shutdown(&self) {
        if let Some(tx) = &self.compaction_tx {
            let _ = tx.try_send(StorageWorkerMessage::Shutdown {
                database_id: self.id.clone(),
            });
        }
    }

    /// Appends an entry to the WAL buffer (in memory, no I/O) and holds it
    /// until compaction puts it in the blob. The line is serialized once, from
    /// borrowed parts, and the same bytes are written and held. Returns false
    /// if serialization failed (caller should NACK).
    fn append_wal<V: serde::Serialize>(
        &mut self,
        op: WalOp,
        path: &str,
        value: Option<&V>,
        targets: &[held_wal::Target],
    ) -> bool {
        if self.wal_writer.is_none() {
            return true; // No WAL writer (ephemeral) - always succeeds
        }
        let line = match held_wal::wal_line(&op, path, value) {
            Ok(line) => line,
            Err(e) => {
                self.set_wal_failed();
                error!(
                    "[STORAGE INTEGRITY] {}: WAL write failed for {:?} {}: {}",
                    self.id, op, path, e
                );
                return false;
            }
        };
        let writer = self.wal_writer.as_mut().expect("checked above");
        let sequence = writer.sequence();
        writer.append_line(&line);
        let bytes = line.len() as u64 + 1;
        self.wal_dirty = true;
        self.wal_pending_entries += 1;
        self.wal_pending_bytes += bytes;
        self.held_wal.push(sequence, targets, &line);
        true
    }

    /// Write a SET operation to the WAL (in-memory buffer only, no I/O).
    /// Returns false if serialization failed (caller should NACK).
    pub(super) fn wal_write_set(&mut self, path: &str, value: &Value) -> bool {
        // Canonicalize SET-to-null as DELETE so the WAL has a single encoding
        // for "this path is gone." Without this, `WalEntry::set(path, Null)`
        // serializes as `{"o":"s","v":null}`; serde then deserializes the null
        // as `Option::None` on read, which the SET arm of the WAL-replay loops
        // silently skipped — so the deletion vanished on restart.
        if value.is_null() {
            return self.wal_write_delete(path);
        }
        let target = held_wal::set_target(path, Some(value));
        self.append_wal(WalOp::Set, path, Some(value), &[target])
    }

    /// Write an UPDATE operation to the WAL (in-memory buffer only, no I/O).
    /// Returns false if serialization failed (caller should NACK).
    pub(super) fn wal_write_update(
        &mut self,
        path: &str,
        updates: &serde_json::Map<String, Value>,
    ) -> bool {
        let targets = held_wal::update_targets(path, updates);
        self.append_wal(WalOp::Update, path, Some(updates), &targets)
    }

    /// Write a DELETE operation to the WAL (in-memory buffer only, no I/O).
    /// Returns false if serialization failed (caller should NACK).
    pub(super) fn wal_write_delete(&mut self, path: &str) -> bool {
        self.append_wal::<Value>(WalOp::Delete, path, None, &[held_wal::delete_target(path)])
    }

    /// Flush the buffered WAL entries to the WAL file (async).
    ///
    /// Whether this also issues an `fdatasync` (durable on the device) or only
    /// writes to the OS page cache is governed by `FSYNC_ON_WAL_FLUSH`. Uses
    /// async I/O to avoid blocking other databases on the core.
    pub(super) async fn sync_wal(&mut self) {
        if !self.wal_dirty {
            return;
        }
        if let Err(e) = self.flush_wal().await {
            self.set_wal_failed();
            error!("[STORAGE INTEGRITY] {}: WAL sync failed: {}", self.id, e);
        }
    }

    async fn flush_wal(&mut self) -> std::io::Result<()> {
        let Some(writer) = self.wal_writer.as_mut() else {
            return Ok(());
        };
        let start = Instant::now();
        let rotated = writer.sync(fsync_on_wal_flush()).await?;
        let duration = start.elapsed();

        self.wal_dirty = false;
        let entries = std::mem::take(&mut self.wal_pending_entries);
        let bytes = std::mem::take(&mut self.wal_pending_bytes);
        debug!(
            "[WAL Sync] {}: flushed {} entries ({} bytes) in {:?}",
            self.id, entries, bytes, duration
        );

        // Record WAL flush stats
        crate::metrics::record_wal_flush(duration, entries, bytes);

        if rotated {
            tracing::debug!("[Persistence] {}: WAL rotated", self.id);
            self.notify_compaction().await;
        }
        Ok(())
    }

    /// Synchronous durability: put the WAL on disk before a write is answered.
    /// If that fails, the write's ACK becomes a NACK.
    ///
    /// The write itself stays. Listeners have been told about it, it is what the
    /// next read returns, and it goes to disk if the WAL recovers, so the NACK
    /// means "not known to be saved". The request ID stays in the deduplication
    /// history for the same reason: sending the write again under that ID must
    /// not apply an increment twice.
    pub(super) async fn sync_before_answer(
        &mut self,
        client_id: &str,
        msg: &ClientMessage,
        response: Option<ServerMessage>,
    ) -> Option<ServerMessage> {
        // After a failure, housekeeping is what tries the disk again.
        if self.wal_dirty && !self.wal_failed {
            self.sync_wal().await;
        }
        if !self.wal_failed || !self.is_stored_write(msg) {
            return response;
        }
        let Some(request_id) = response.as_ref().and_then(|r| r.ack.clone()) else {
            return response;
        };
        self.record_nacked_write(client_id, &request_id);
        Some(ServerMessage::nack(
            &request_id,
            error::UNAVAILABLE,
            "Storage unavailable (write not saved to disk)",
        ))
    }

    /// Whether `msg` is a write that goes to the WAL.
    fn is_stored_write(&self, msg: &ClientMessage) -> bool {
        match msg.op.as_str() {
            op::SET | op::UPDATE | op::REMOVE => {
                !self.is_volatile_path(msg.path.as_deref().unwrap_or("/"))
            }
            op::TRANSACTION => true,
            _ => false,
        }
    }

    /// Total size in the WAL of entries not yet compacted into the blob.
    pub(super) fn held_wal_bytes(&self) -> u64 {
        self.held_wal.bytes()
    }

    /// Write a .compaction-queue marker so lark-compact knows to sync this DB's WAL files.
    /// Called on shutdown to ensure any unrotated WAL data gets synced offsite.
    pub(super) async fn write_compaction_queue_marker(&self) {
        let Some(data_dir) = &self.data_dir else {
            return;
        };
        if let Some(root_dir) = data_dir.parent().and_then(|p| p.parent()) {
            let queue_dir = root_dir.join(".compaction-queue");
            let marker_name = self.id.replace('/', "#");
            let marker_path = queue_dir.join(&marker_name);
            let _ = crate::storage::create_dir_all_async(&queue_dir).await;
            let _ = crate::storage::write_file_async(&marker_path, b"").await;
        }
    }

    /// Close the WAL writer (for clean shutdown).
    pub(super) async fn close_wal(&mut self) {
        if let Some(mut writer) = self.wal_writer.take()
            && let Err(e) = writer.close().await
        {
            warn!("Failed to close WAL: {}", e);
        }
    }
}
