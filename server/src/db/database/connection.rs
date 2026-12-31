use super::*;

impl Database {
    /// Handle JOIN message - acknowledges the join and returns volatile paths.
    pub(super) fn handle_join(
        &self,
        client_id: &str,
        msg: &ClientMessage,
    ) -> Option<ServerMessage> {
        let request_id = msg.request_id.as_deref().unwrap_or("");

        // Get connection ID from client info
        let connection_id = self
            .clients
            .get(client_id)
            .map(|c| c.connection_id.clone())
            .unwrap_or_default();

        Some(ServerMessage::join_ack(
            request_id,
            self.volatile_paths.clone(),
            &connection_id,
        ))
    }

    /// Handle TRANSACTION message - atomic multi-path operations.
    pub(super) async fn handle_transaction(
        &mut self,
        client_id: &str,
        msg: &ClientMessage,
    ) -> Option<ServerMessage> {
        let request_id = msg.request_id.as_deref().unwrap_or("");

        // Check for tainted write (depends on a nacked write) - silently ignore
        if self.is_write_tainted(client_id, &msg.pending_writes) {
            return None; // Silently ignore tainted writes
        }

        // Check for duplicate write (deduplication)
        if self.is_write_processed(client_id, request_id) {
            // Already processed - return ack without doing anything
            if !request_id.is_empty() {
                return Some(ServerMessage::ack(request_id));
            }
            return None;
        }

        // NACK if WAL I/O has failed
        if self.is_wal_failed() {
            self.record_nacked_write(client_id, request_id);
            return Some(ServerMessage::nack(
                request_id,
                error::UNAVAILABLE,
                "Storage unavailable (WAL I/O failure)",
            ));
        }

        let operations = match &msg.operations {
            Some(ops) => ops,
            None => {
                self.record_nacked_write(client_id, request_id);
                return Some(ServerMessage::nack(
                    request_id,
                    error::INVALID_DATA,
                    "missing operations",
                ));
            }
        };

        if operations.is_empty() {
            self.record_nacked_write(client_id, request_id);
            return Some(ServerMessage::nack(
                request_id,
                error::INVALID_DATA,
                "empty transaction",
            ));
        }

        // Cap operations per transaction. Each condition op below promotes a
        // path (blob read + WAL replay) on this database's single inbox, so an
        // oversized transaction would serialize many disk round trips and stall
        // every client on the database. See audit M-2.
        let max_ops = max_transaction_ops();
        if operations.len() > max_ops {
            warn!(
                "NACK {}: transaction has {} ops, exceeds cap {}",
                self.id,
                operations.len(),
                max_ops
            );
            self.record_nacked_write(client_id, request_id);
            return Some(ServerMessage::nack(
                request_id,
                error::PAYLOAD_TOO_LARGE,
                &format!("transaction exceeds {} operations", max_ops),
            ));
        }

        // Reject transactions at the size cap. Deletes still go through
        // handle_remove for recovery. See MAX_DATABASE_SIZE_BYTES.
        if self.is_at_size_cap() {
            self.record_nacked_write(client_id, request_id);
            return Some(ServerMessage::nack(
                request_id,
                error::DATABASE_FULL,
                "database is at its size limit",
            ));
        }

        // Validate every operation's paths AND the keys inside its value before
        // anything else. Both the op path and the object field-names in the value
        // become storage keys, so the same key rules (validate_key: non-empty, no
        // control chars / `$ # [ ] /`, `.` only as a leading char, ≤768 bytes)
        // must hold for all of them. Rejecting up front means malformed keys can't
        // reach the rules evaluator or the WAL/blob writers, and it closes the
        // rules-vs-storage tokenizer divergence (e.g. `users//abc` has an empty
        // segment → rejected here, before the two tokenizers can disagree about
        // where the write lands).
        for op in operations {
            // Every check below goes by this code, so an operation that isn't
            // one of them can't be skipped by one step and applied by another.
            if !matches!(op.op.as_str(), "s" | "u" | "d" | "c") {
                self.record_nacked_write(client_id, request_id);
                return Some(ServerMessage::nack(
                    request_id,
                    error::INVALID_DATA,
                    "unknown transaction operation",
                ));
            }

            let check = || -> Result<(), crate::db::KeyError> {
                crate::db::validate_path(&op.path)?;
                match (op.op.as_str(), &op.value) {
                    // SET: the value's object keys become storage keys.
                    ("s", Some(value)) => validate_value_keys(value)?,
                    // UPDATE: each map key is a relative path appended to op.path
                    // (validate the full landing path), and each update value's
                    // own object keys become storage keys too.
                    ("u", Some(Value::Object(map))) => {
                        for (key, val) in map {
                            let full = format!("{}/{}", op.path.trim_end_matches('/'), key);
                            crate::db::validate_path(&full)?;
                            validate_value_keys(val)?;
                        }
                    }
                    _ => {}
                }
                Ok(())
            };
            if let Err(e) = check() {
                debug!(
                    "NACK {}: invalid path/key in op at {:?}: {}",
                    self.id, op.path, e
                );
                self.record_nacked_write(client_id, request_id);
                return Some(ServerMessage::nack(
                    request_id,
                    error::INVALID_DATA,
                    "invalid path or key",
                ));
            }

            // Reject ops whose landing path + value nesting would exceed the
            // depth cap (same rule the single-op SET/UPDATE handlers enforce).
            let too_deep = match (op.op.as_str(), &op.value) {
                ("s", Some(value)) => {
                    crate::db::path_depth(&op.path) + json_value_depth(value)
                        > crate::db::MAX_PATH_DEPTH
                }
                ("u", Some(Value::Object(map))) => map.iter().any(|(key, val)| {
                    let full = format!("{}/{}", op.path.trim_end_matches('/'), key);
                    crate::db::path_depth(&full) + json_value_depth(val) > crate::db::MAX_PATH_DEPTH
                }),
                _ => false,
            };
            if too_deep {
                return self.nack_too_deep(client_id, request_id);
            }
        }

        // Validate .value/.priority patterns for all set/update operations
        for op in operations {
            match op.op.as_str() {
                "s" => {
                    if let Some(ref value) = op.value
                        && let Err(e) = validate_value_priority(value, &op.path)
                    {
                        return Some(ServerMessage::nack(request_id, error::INVALID_DATA, &e));
                    }
                }
                "u" => {
                    if let Some(Value::Object(map)) = &op.value {
                        for (key, val) in map {
                            let child_path = format!("{}/{}", op.path.trim_end_matches('/'), key);
                            if let Err(e) = validate_value_priority(val, &child_path) {
                                return Some(ServerMessage::nack(
                                    request_id,
                                    error::INVALID_DATA,
                                    &e,
                                ));
                            }
                        }
                    }
                }
                _ => {}
            }
        }

        let written = operations.iter().filter(|op| op.op != "c");
        let written = written.filter_map(|op| Some((op.path.as_str(), op.value.as_ref()?)));
        if let Some(nack) = self
            .load_for_increments(client_id, request_id, written)
            .await
        {
            return Some(nack);
        }

        // Resolve server values and merge the operations, in order, into what
        // they leave together. The rules check that, for every operation.
        let mut writes = WriteSet::default();
        let mut overlap = false;
        let mut resolved = Vec::with_capacity(operations.len());
        for op in operations {
            let mut op = op.clone();
            let result = match (op.op.as_str(), op.value.take()) {
                // A JSON null arrives as no value, and means delete.
                ("s", value) => {
                    let value = value.unwrap_or(Value::Null);
                    process_server_values_after(value, &op.path, &writes, &self.tree).map(|value| {
                        overlap |= writes.set(&op.path, value.clone());
                        Some(value)
                    })
                }
                ("u", Some(Value::Object(map))) => {
                    let mut updates = serde_json::Map::new();
                    let mut failed = None;
                    for (key, value) in map {
                        let path = format!("{}/{}", op.path.trim_end_matches('/'), key);
                        match process_server_values_after(value, &path, &writes, &self.tree) {
                            Ok(value) => {
                                overlap |= writes.set(&path, value.clone());
                                updates.insert(key, value);
                            }
                            Err(e) => {
                                failed = Some(e);
                                break;
                            }
                        }
                    }
                    failed.map_or(Ok(Some(Value::Object(updates))), Err)
                }
                ("d", _) => {
                    overlap |= writes.set(&op.path, Value::Null);
                    Ok(None)
                }
                (_, value) => Ok(value),
            };
            match result {
                Ok(value) => op.value = value,
                Err(e) => {
                    return Some(ServerMessage::nack(request_id, error::INVALID_DATA, &e));
                }
            }
            resolved.push(op);
        }

        // Operations that overlap are applied merged. Otherwise a value that a
        // later operation replaces, and that no rule has checked, would be
        // logged and sent to subscribers on the way. The merged values have
        // integer-keyed objects for arrays; ArcValue gives them the shape a read
        // returns.
        if overlap {
            resolved = writes
                .merged()
                .into_iter()
                .map(|(path, value)| TransactionOp {
                    op: if value.is_null() { "d" } else { "s" }.to_string(),
                    path,
                    value: (!value.is_null())
                        .then(|| ArcValue::from_value(value.clone()).to_value()),
                    hash: None,
                })
                .collect();
        }
        let new_data = NewData::from_writes(writes);

        // Check permissions for all write operations
        for op in operations {
            if op.op == "c" {
                continue; // Conditions don't need write permission
            }

            if !self
                .can_write(client_id, &op.path, Some(new_data.clone()))
                .await
            {
                let auth_summary = self.get_auth_summary(client_id);
                debug!(
                    "NACK {}: TRANSACTION permission denied at {} for client {} | auth: {}",
                    self.id, op.path, client_id, auth_summary
                );
                self.metrics.record_permission_denial();
                self.record_nacked_write(client_id, request_id);
                return Some(ServerMessage::nack(
                    request_id,
                    error::PERMISSION_DENIED,
                    "write permission denied",
                ));
            }
        }

        // Validate all conditions. Repeated conditions on a path are checked
        // against what the first ones found: loading, copying and hashing a large
        // value once per operation could hold up the database.
        //
        // A condition's answer says whether a guess at the stored value is
        // right, so it is a read of its path: it takes the same permission and
        // the same size limit as one, both checked before anything is loaded.
        #[derive(Default)]
        struct Known<'a> {
            /// The stored value, once a condition with that value has held.
            value: Option<&'a Value>,
            /// The stored value's hash, once a condition has asked for it.
            hash: Option<String>,
        }
        let mut known_paths: HashMap<&str, Known> = HashMap::new();
        for op in operations {
            if op.op == "c" {
                if !known_paths.contains_key(op.path.as_str()) {
                    if !self.can_read(client_id, &op.path, None).await {
                        debug!(
                            "NACK {}: TRANSACTION condition needs read permission at {} for client {} | auth: {}",
                            self.id,
                            op.path,
                            client_id,
                            self.get_auth_summary(client_id)
                        );
                        self.metrics.record_permission_denial();
                        self.record_nacked_write(client_id, request_id);
                        return Some(ServerMessage::nack(
                            request_id,
                            error::PERMISSION_DENIED,
                            "read permission denied for condition",
                        ));
                    }

                    let is_loaded = self.tree.read().unwrap().node_is_loaded(&op.path)
                        && !self.has_sentinel_at_or_below(&op.path);
                    if !is_loaded
                        && let Some(nack) = self
                            .nack_oversized_read(client_id, request_id, &op.path)
                            .await
                    {
                        self.record_nacked_write(client_id, request_id);
                        return Some(nack);
                    }

                    // Promote from blob if needed for accurate condition check.
                    // Use deep promotion so container values are fully loaded —
                    // shallow promotion leaves Sentinel children which would
                    // serialize to null and break value/hash comparisons.
                    if let Err(e) = self.promote_path_deep(&op.path).await {
                        warn!(
                            "NACK TRANSACTION: promotion failed for condition at {}: {}",
                            op.path, e
                        );
                        return Some(ServerMessage::nack(
                            request_id,
                            error::UNAVAILABLE,
                            &format!("Failed to load data for condition check: {}", e),
                        ));
                    }
                }

                let stored = || {
                    let path = Path::parse(&op.path);
                    let tree = self.tree.read().unwrap();
                    tree.get(&path).map_or(Value::Null, |n| n.to_value())
                };
                let known = known_paths.entry(op.path.as_str()).or_default();
                // No value and no hash means the path must be empty.
                let (holds, message) = match (&op.value, &op.hash) {
                    (None, Some(hash)) => {
                        let stored_hash = known.hash.get_or_insert_with(|| match known.value {
                            Some(value) => compute_value_hash(value),
                            None => compute_value_hash(&stored()),
                        });
                        (stored_hash == hash, "hash mismatch")
                    }
                    (expected, _) => {
                        let message = match expected {
                            Some(_) => "condition not met",
                            None => "expected null but path exists",
                        };
                        let expected = expected.as_ref().unwrap_or(&Value::Null);
                        let holds = match known.value {
                            Some(value) => value == expected,
                            None => stored() == *expected,
                        };
                        known.value = Some(expected);
                        (holds, message)
                    }
                };
                if !holds {
                    return Some(ServerMessage::nack(
                        request_id,
                        error::CONDITION_FAILED,
                        message,
                    ));
                }
            }
        }

        // Collect changes for subscriber notifications
        #[allow(clippy::type_complexity)] // (path, key, value, fields) change tuples
        let mut changes: Vec<(
            String,
            String,
            Option<Value>,
            Option<serde_json::Map<String, Value>>,
        )> = Vec::new();

        // Charge the whole transaction's bytes against the write-rate limiter
        // before applying any op, so a reject leaves the tree untouched.
        if let Some(nack) = self.check_write_rate(msg.payload_size, client_id, request_id) {
            return Some(nack);
        }

        // Apply all operations
        // Note: We need to collect WAL entries separately because we can't hold the tree lock while writing to WAL.
        // Each arm acquires/releases the tree lock as needed so we can call &mut self
        // helpers (remove_sentinel_paths_below, track_sentinels_after_write) between writes.
        let mut wal_entries: Vec<(String, String, Option<Value>)> = Vec::new();
        let blob_backed = self.is_blob_backed();
        for op in resolved {
            let path = Path::parse(&op.path);
            match op.op.as_str() {
                "s" => {
                    let processed = op.value.unwrap_or(Value::Null);
                    // For blob-backed DBs, use set_lazy so intermediate nodes
                    // are Sentinels (not empty Objects). Empty Object intermediates
                    // would lie about being "fully loaded" and cause subsequent
                    // reads to short-circuit promotion, returning partial data.
                    let changed = if blob_backed {
                        self.remove_sentinel_paths_below(&op.path);
                        let changed = self
                            .tree
                            .write()
                            .unwrap()
                            .set_lazy(&path, processed.clone());
                        self.track_sentinels_after_write(&op.path);
                        changed
                    } else {
                        self.tree.write().unwrap().set(&path, processed.clone())
                    };
                    wal_entries.push((op.path.clone(), "set".to_string(), Some(processed.clone())));
                    if self.needs_broadcast(&op.path, changed, false) {
                        changes.push((op.path.clone(), "set".to_string(), Some(processed), None));
                    }
                }
                "u" => {
                    if let Some(Value::Object(processed_map)) = op.value {
                        // For blob-backed DBs, use update_lazy so the merge writes
                        // through Sentinel intermediates instead of clobbering them
                        // into Objects. Subsequent reads will promote on demand.
                        let unchanged = if blob_backed {
                            let unchanged = self
                                .tree
                                .write()
                                .unwrap()
                                .update_lazy(&path, &processed_map);
                            // Track Sentinels created by each leaf write — track_sentinels_after_write
                            // walks ancestors of its argument, so passing each leaf path catches
                            // the update-path itself (which became a Sentinel container).
                            let base = op.path.trim_end_matches('/');
                            for key in processed_map.keys() {
                                let leaf_path = format!("{}/{}", base, key);
                                self.track_sentinels_after_write(&leaf_path);
                            }
                            unchanged
                        } else {
                            self.tree.write().unwrap().update(&path, &processed_map)
                        };
                        wal_entries.push((
                            op.path.clone(),
                            "update".to_string(),
                            Some(Value::Object(processed_map.clone())),
                        ));
                        if let Some(changed) =
                            self.changed_updates(&op.path, processed_map, unchanged, false)
                        {
                            changes.push((
                                op.path.clone(),
                                "update".to_string(),
                                None,
                                Some(changed),
                            ));
                        }
                    }
                }
                "d" => {
                    let changed = !self.tree.read().unwrap().holds(&path, None);
                    self.tree.write().unwrap().remove(&path);
                    // Clear sentinel tracking at and below the deleted path —
                    // those nodes are gone (matches handle_remove).
                    self.remove_sentinel_paths_below(&op.path);
                    wal_entries.push((op.path.clone(), "remove".to_string(), None));
                    if self.needs_broadcast(&op.path, changed, false) {
                        changes.push((op.path.clone(), "remove".to_string(), None, None));
                    }
                }
                "c" => {
                    // Condition - already checked above
                }
                _ => {}
            }
        }

        // Write to WAL (tree lock is released now) - async to avoid blocking
        for (path, op_type, value) in wal_entries {
            match op_type.as_str() {
                "set" => {
                    if let Some(v) = value {
                        self.wal_write_set(&path, &v);
                    }
                }
                "update" => {
                    if let Some(Value::Object(map)) = value {
                        self.wal_write_update(&path, &map);
                    }
                }
                "remove" => {
                    self.wal_write_delete(&path);
                }
                _ => {}
            }
        }

        // Notify subscribers of changes
        for (path, mutation_type, new_value, updates) in changes {
            self.broadcast_mutation(
                &path,
                &mutation_type,
                new_value,
                updates,
                false,
                Some(client_id),
            )
            .await;
        }

        // Record for deduplication
        self.record_processed_write(client_id, request_id);

        // Record transaction metrics
        self.metrics.record_transaction();

        Some(ServerMessage::ack(request_id))
    }

    // =========================================================================
    // Client Management
    // =========================================================================

    pub(super) fn add_client_internal(
        &mut self,
        client_id: &str,
        auth: Option<AuthInfo>,
        connection_id: &str,
        conn: Arc<dyn ConnectionSender>,
    ) {
        debug!("Client {} joined database {}", client_id, self.id);
        let rules_auth = auth.as_ref().map(Self::convert_auth_to_rules);
        self.clients.insert(
            client_id.to_string(),
            ClientInfo {
                id: client_id.to_string(),
                auth,
                rules_auth,
                connection_id: connection_id.to_string(),
                auth_complete: false,
                conn,
            },
        );

        // Update CCU metric
        self.metrics.increment_ccu();
    }

    pub(super) async fn handle_disconnect(&mut self, client_id: &str) {
        debug!(
            "Client {} disconnected from database {}",
            client_id, self.id
        );

        // Run the client's onDisconnect writes. The client stays in
        // `self.clients` until they are done, because the rules need its auth.
        if let Some(actions) = self.on_disconnect.remove(client_id) {
            let total = actions.len();
            let mut skipped = 0;
            let mut first_skipped = None;
            for mut action in actions {
                // Data, rules and auth may all have changed since the write was
                // registered. One that can't be made now doesn't stop the rest.
                match self
                    .prepare_on_disconnect_write(
                        client_id,
                        &action.path,
                        &action.action,
                        action.value.take(),
                    )
                    .await
                {
                    Ok(value) => action.value = value,
                    Err(refusal) => {
                        skipped += 1;
                        first_skipped
                            .get_or_insert_with(|| format!("{}: {}", action.path, refusal));
                        continue;
                    }
                }

                let path = Path::parse(&action.path);
                match action.action.as_str() {
                    "set" | "s" => {
                        if let Some(value) = action.value {
                            if self.is_volatile_path(&action.path) {
                                self.view_manager.clear_volatile_for_path(&action.path);
                            }
                            self.remove_sentinel_paths_below(&action.path);
                            let changed = if self.is_blob_backed() {
                                let changed =
                                    self.tree.write().unwrap().set_lazy(&path, value.clone());
                                self.track_sentinels_after_write(&action.path);
                                changed
                            } else {
                                self.tree.write().unwrap().set(&path, value.clone())
                            };
                            self.wal_write_set(&action.path, &value);
                            if self.needs_broadcast(&action.path, changed, false) {
                                self.broadcast_mutation(
                                    &action.path,
                                    "set",
                                    Some(value),
                                    None,
                                    false,
                                    None,
                                )
                                .await;
                            }
                        }
                    }
                    "update" | "u" => {
                        if let Some(Value::Object(updates)) = action.value {
                            if self.is_volatile_path(&action.path) {
                                self.view_manager.clear_volatile_for_path(&action.path);
                            }
                            // For blob-backed DBs, use update_lazy so the merge writes
                            // through Sentinel intermediates instead of creating empty
                            // Objects that would lie about being fully loaded.
                            let unchanged = if self.is_blob_backed() {
                                let unchanged =
                                    self.tree.write().unwrap().update_lazy(&path, &updates);
                                let base = action.path.trim_end_matches('/');
                                for key in updates.keys() {
                                    let leaf_path = format!("{}/{}", base, key);
                                    self.track_sentinels_after_write(&leaf_path);
                                }
                                unchanged
                            } else {
                                self.tree.write().unwrap().update(&path, &updates)
                            };
                            self.wal_write_update(&action.path, &updates);
                            if let Some(changed) =
                                self.changed_updates(&action.path, updates, unchanged, false)
                            {
                                self.broadcast_mutation(
                                    &action.path,
                                    "update",
                                    None,
                                    Some(changed),
                                    false,
                                    None,
                                )
                                .await;
                            }
                        }
                    }
                    "remove" | "d" => {
                        // Clear from volatile batch first to prevent stale data
                        // from being flushed after the removal event
                        if self.is_volatile_path(&action.path) {
                            self.view_manager.clear_volatile_for_path(&action.path);
                        }
                        let changed = !self.tree.read().unwrap().holds(&path, None);
                        self.tree.write().unwrap().remove(&path);
                        self.remove_sentinel_paths_below(&action.path);
                        self.wal_write_delete(&action.path);
                        if self.needs_broadcast(&action.path, changed, false) {
                            self.broadcast_mutation(
                                &action.path,
                                "remove",
                                None,
                                None,
                                false,
                                None,
                            )
                            .await;
                        }
                    }
                    _ => {}
                }
            }
            if let Some(first) = first_skipped {
                warn!(
                    "{}: skipped {} of {} onDisconnect writes for client {} (first: {})",
                    self.id, skipped, total, client_id, first
                );
            }
        }

        // Remove all subscriptions for this client
        self.view_manager.unsubscribe_all(client_id);

        // Note: We intentionally keep the processed_writes entry for the
        // connection_id. A client that reconnects keeps its connection_id, and
        // we need this history to recognize the writes it retries.
        // Memory is bounded by MAX_WRITES_PER_CONNECTION per connection.
        self.nacked_writes.remove(client_id);

        // Remove client
        self.clients.remove(client_id);

        // Update CCU metric
        self.metrics.decrement_ccu();
    }

    pub(super) async fn handle_auth_update(&mut self, client_id: &str, auth: Option<AuthInfo>) {
        match self.clients.get_mut(client_id) {
            Some(client) => {
                client.rules_auth = auth.as_ref().map(Self::convert_auth_to_rules);
                client.auth = auth;
                client.auth_complete = true;
            }
            None => return,
        }

        // The client's auth just changed. Any subscription that was authorized
        // under the previous auth must be re-checked: a sign-out, or a token
        // refresh to a different uid, can make a once-allowed read now fail.
        self.revoke_unauthorized_subscriptions(client_id).await;
    }

    /// Re-evaluate one client's active subscriptions against the current rules
    /// and auth, silently unsubscribing any that no longer pass `can_read`.
    ///
    /// The server-side unsubscribe is the security control; we don't send a
    /// client-facing cancel (cooperative SDKs already tear down their listeners
    /// on auth change, and a malicious client would ignore a notification). Each
    /// revocation is logged for observability.
    async fn revoke_unauthorized_subscriptions(&mut self, client_id: &str) {
        // No ruleset means `can_read` always allows — nothing can be revoked, so
        // skip the work (and the allocation) entirely.
        if self.evaluator.is_none() {
            return;
        }

        let subs = self.view_manager.list_client_subscriptions(client_id);
        let mut revoked = 0usize;
        for (path, query_id, rules_query) in subs {
            if !self.can_read(client_id, &path, rules_query).await {
                debug!(
                    "{}: revoking subscription {} (query {}) for client {} — no longer authorized",
                    self.id, path, query_id, client_id
                );
                self.view_manager
                    .unsubscribe_with_query(client_id, &path, &query_id);
                self.metrics.record_permission_denial();
                revoked += 1;
            }
        }

        if revoked > 0 {
            self.metrics
                .set_subscriptions(self.view_manager.subscription_count() as u32);
        }
    }

    /// Re-evaluate ALL active subscriptions against the current rules, revoking
    /// any that no longer pass `can_read`. Called after a CONFIG_PUSH rules
    /// change so a tightened ruleset stops streaming to now-unauthorized
    /// listeners. O(active subscriptions) rule evaluations — acceptable because
    /// a rules change is a rare admin operation, not a per-write hot path.
    pub(super) async fn revoke_all_unauthorized_subscriptions(&mut self) {
        if self.evaluator.is_none() {
            return;
        }

        let subs = self.view_manager.list_all_subscriptions();
        let mut revoked = 0usize;
        for (client_id, path, query_id, rules_query) in subs {
            if !self.can_read(&client_id, &path, rules_query).await {
                debug!(
                    "{}: revoking subscription {} (query {}) for client {} — denied by new rules",
                    self.id, path, query_id, client_id
                );
                self.view_manager
                    .unsubscribe_with_query(&client_id, &path, &query_id);
                self.metrics.record_permission_denial();
                revoked += 1;
            }
        }

        if revoked > 0 {
            self.metrics
                .set_subscriptions(self.view_manager.subscription_count() as u32);
        }
    }

    pub fn client_count(&self) -> usize {
        self.clients.len()
    }

    // =========================================================================
    // Write Operations
    // =========================================================================

    /// Record and build the NACK for a write whose path or value keys are
    /// invalid (empty/oversized segment, control char, `$ # [ ] /`,
    /// dot-in-middle, or a literal-slash object key). Shared by every single-op
    /// write handler so the same key invariant is enforced on each entry point,
    /// not just inside `handle_transaction`.
    pub(super) fn nack_invalid_key(
        &mut self,
        client_id: &str,
        request_id: &str,
    ) -> Option<ServerMessage> {
        self.record_nacked_write(client_id, request_id);
        Some(ServerMessage::nack(
            request_id,
            error::INVALID_DATA,
            "invalid path or key",
        ))
    }

    /// Record and build the NACK for a write whose landing path plus value
    /// nesting would exceed [`crate::db::MAX_PATH_DEPTH`]. Without this, a deeply
    /// nested value at a shallow path could create tree nodes whose own path
    /// exceeds the depth cap — writable but never readable back by path.
    pub(super) fn nack_too_deep(
        &mut self,
        client_id: &str,
        request_id: &str,
    ) -> Option<ServerMessage> {
        self.record_nacked_write(client_id, request_id);
        Some(ServerMessage::nack(
            request_id,
            error::INVALID_DATA,
            "write exceeds maximum path depth",
        ))
    }
}
