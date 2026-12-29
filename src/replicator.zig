const std = @import("std");
const Io = std.Io;
const Connection = @import("connection.zig").Connection;
const protocol = @import("protocol.zig");
const Lsn = @import("lsn.zig").Lsn;
const types = @import("types.zig");
const Transport = @import("transport.zig").Transport;

/// Microseconds between Unix epoch (1970-01-01) and PG epoch (2000-01-01).
const PG_EPOCH_OFFSET_US: i64 = 946_684_800 * 1_000_000;

pub const Replicator = struct {
    conn: Connection,
    config: types.ReplicatorConfig,
    allocator: std.mem.Allocator,
    io: Io,

    last_server_lsn: Lsn = Lsn.zero,
    last_received_lsn: Lsn = Lsn.zero,
    last_processed_lsn: Lsn = Lsn.zero,

    /// Timestamp (ms) of last status update sent.
    last_status_time_ms: i64 = 0,

    /// Incremented after each successful reconnect. The server resends
    /// everything after the last acknowledged LSN on a new connection, so
    /// consumers holding partially received transactions must discard them
    /// when this changes.
    connection_epoch: u64 = 0,

    /// Atomic flag for cross-thread stop requests.
    stop_flag: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),

    system_id: ?[]const u8 = null,
    timeline: ?[]const u8 = null,
    xlogpos: ?[]const u8 = null,
    db_name: ?[]const u8 = null,

    pub const InitError = Connection.ConnectError || Connection.QueryError || error{
        DatabaseMismatch,
        TimelineMismatch,
        SystemIdMismatch,
    };

    pub fn init(allocator: std.mem.Allocator, io: Io, config: types.ReplicatorConfig) InitError!Replicator {
        var repl = Replicator{
            .conn = try Connection.connect(allocator, io, config.conn),
            .config = config,
            .allocator = allocator,
            .io = io,
        };
        // Close repl.conn, not a stale local copy: identifySystem and
        // startReplication grow buffers inside repl.conn, which a copy made
        // before those calls would not see (leaking them on error).
        errdefer repl.conn.close();
        errdefer repl.freeIdentity();

        try repl.identifySystem();
        try repl.startReplication();

        std.log.info("Replicator connected: slot={s} start_lsn={f}", .{
            config.slot_name,
            config.start_position orelse Lsn.zero,
        });

        return repl;
    }

    fn identifySystem(self: *Replicator) InitError!void {
        const result = try self.conn.simpleQuery("IDENTIFY_SYSTEM");
        if (result.column_count < 3) return error.ProtocolError;

        // Copy identity fields into owned memory: the query result borrows
        // the connection's receive buffer, which the next protocol read
        // overwrites.
        try self.setIdentityField(&self.system_id, result.columns[0].data);
        try self.setIdentityField(&self.timeline, result.columns[1].data);
        try self.setIdentityField(&self.xlogpos, result.columns[2].data);
        if (result.column_count > 3 and !result.columns[3].is_null) {
            try self.setIdentityField(&self.db_name, result.columns[3].data);
        }

        // Verify database name matches if server reported one
        if (self.db_name) |server_db| {
            if (!std.mem.eql(u8, server_db, self.config.conn.database)) {
                std.log.err("Database mismatch: expected '{s}', server reports '{s}'", .{
                    self.config.conn.database,
                    server_db,
                });
                return error.DatabaseMismatch;
            }
        }

        // Verify timeline if caller specified an expected value
        if (self.config.expected_timeline) |expected| {
            if (self.timeline) |server_timeline| {
                const server_val = std.fmt.parseUnsigned(u32, server_timeline, 10) catch 0;
                if (server_val != expected) {
                    return error.TimelineMismatch;
                }
            }
        }

        // Verify system identifier if caller specified an expected value
        if (self.config.expected_systemid) |expected| {
            if (self.system_id) |server_id| {
                if (!std.mem.eql(u8, server_id, expected)) {
                    return error.SystemIdMismatch;
                }
            }
        }
    }

    fn startReplication(self: *Replicator) InitError!void {
        const start_lsn = self.config.start_position orelse Lsn.zero;

        var query: std.ArrayListUnmanaged(u8) = .empty;
        defer query.deinit(self.allocator);

        var lsn_buf: [20]u8 = undefined;
        const lsn_text = std.fmt.bufPrint(&lsn_buf, "{f}", .{start_lsn}) catch unreachable;

        try query.appendSlice(self.allocator, "START_REPLICATION SLOT ");
        try query.appendSlice(self.allocator, self.config.slot_name);
        try query.appendSlice(self.allocator, " LOGICAL ");
        try query.appendSlice(self.allocator, lsn_text);

        if (self.config.options.len > 0) {
            try query.appendSlice(self.allocator, " (");
            for (self.config.options, 0..) |opt, i| {
                if (i > 0) try query.appendSlice(self.allocator, ", ");
                // Option name as a quoted identifier, value as a string
                // literal; double embedded quotes in each.
                try query.append(self.allocator, '"');
                for (opt[0]) |ch| {
                    if (ch == '"') try query.append(self.allocator, '"');
                    try query.append(self.allocator, ch);
                }
                try query.appendSlice(self.allocator, "\" '");
                for (opt[1]) |ch| {
                    if (ch == '\'') try query.append(self.allocator, '\'');
                    try query.append(self.allocator, ch);
                }
                try query.append(self.allocator, '\'');
            }
            try query.append(self.allocator, ')');
        }

        const result = try self.conn.simpleQuery(query.items);
        if (!result.in_copy_mode) return error.ProtocolError;
    }

    fn setIdentityField(self: *Replicator, field: *?[]const u8, value: []const u8) !void {
        if (field.*) |old| self.allocator.free(old);
        field.* = try self.allocator.dupe(u8, value);
    }

    fn freeIdentity(self: *Replicator) void {
        if (self.system_id) |v| self.allocator.free(v);
        if (self.timeline) |v| self.allocator.free(v);
        if (self.xlogpos) |v| self.allocator.free(v);
        if (self.db_name) |v| self.allocator.free(v);
        self.system_id = null;
        self.timeline = null;
        self.xlogpos = null;
        self.db_name = null;
    }

    pub const NextError = protocol.ReadError || protocol.ReadBodyError || Transport.WriteError || error{
        OutOfMemory,
        ServerError,
        ReconnectFailed,
    };

    /// Get the next WAL message. Returns null when end_position is reached
    /// or the server sends CopyDone.
    ///
    /// When `auto_reconnect` is enabled, connection errors trigger automatic
    /// reconnection with exponential backoff. Replication resumes from the
    /// last acknowledged LSN.
    pub fn next(self: *Replicator) NextError!?types.WalMessage {
        if (!self.config.auto_reconnect) {
            return self.nextInner();
        }

        while (true) {
            if (self.nextInner()) |result| {
                return result;
            } else |err| {
                if (isConnectionError(err)) {
                    self.reconnect() catch {
                        if (self.stop_flag.load(.acquire)) return null;
                        return error.ReconnectFailed;
                    };
                    // Stopped while reconnecting.
                    if (self.conn.closed) return null;
                    continue;
                }
                return err;
            }
        }
    }

    fn nextInner(self: *Replicator) NextError!?types.WalMessage {
        while (true) {
            if (self.stop_flag.load(.acquire)) return null;
            if (self.endPositionReached()) return null;
            // A failed reconnect leaves no socket to poll.
            if (self.conn.closed) return error.ConnectionClosed;

            try self.maybeSendStatus();

            // Poll with timeout so we can periodically send status updates
            // and check the stop flag even when no WAL data arrives.
            // Skip poll if the transport (TLS) has buffered data ready to read.
            const has_pending = self.conn.transport.hasPending();
            if (!has_pending) {
                const now_ms = Io.Clock.awake.now(self.io).toMilliseconds();
                const interval: i64 = @intCast(self.config.status_interval_ms);
                const elapsed = now_ms - self.last_status_time_ms;
                const remaining = @max(100, interval - elapsed);
                const timeout: i32 = @intCast(@min(remaining, std.math.maxInt(i32)));

                std.log.debug("poll: waiting timeout={d}ms elapsed={d}ms", .{ timeout, elapsed });

                var fds = [_]std.posix.pollfd{.{
                    .fd = self.conn.getStreamHandle(),
                    .events = std.posix.POLL.IN,
                    .revents = 0,
                }};

                const ready = std.posix.poll(&fds, timeout) catch 0;
                if (ready == 0) {
                    std.log.debug("poll timeout, sending status", .{});
                    continue;
                }
                std.log.debug("poll: ready revents=0x{x}", .{fds[0].revents});
            } else {
                std.log.debug("skipping poll: transport has pending data", .{});
            }

            std.log.debug("reading header...", .{});
            const header = try protocol.readHeader(self.conn.transport);
            std.log.debug("header: type='{c}' len={d}", .{ header.msg_type, header.length });

            switch (header.msg_type) {
                protocol.MSG_COPY_DATA => {
                    const body = try self.readCopyBody(header);
                    if (body.len == 0) return error.ProtocolError;

                    switch (body[0]) {
                        protocol.XLOG_DATA => {
                            const wal = self.handleXLogData(body);
                            if (wal) |w| {
                                std.log.debug("xlog: wal_start={f} wal_end={f} data_len={d} msg_type='{c}'", .{
                                    w.wal_start,
                                    w.wal_end,
                                    w.data.len,
                                    if (w.data.len > 0) w.data[0] else @as(u8, '?'),
                                });
                            }
                            return wal;
                        },
                        protocol.KEEPALIVE => {
                            try self.handleKeepalive(body);
                            continue;
                        },
                        else => return error.ProtocolError,
                    }
                },
                protocol.MSG_COPY_DONE => {
                    _ = try protocol.readBody(self.conn.transport, header, self.conn.recv_buf);
                    return null;
                },
                protocol.MSG_ERROR => {
                    const body = try protocol.readBody(self.conn.transport, header, self.conn.recv_buf);
                    const err = protocol.parseError(body);
                    std.log.err("Replication error: {s}: {s}", .{ err.code, err.message });
                    return error.ServerError;
                },
                protocol.MSG_NOTICE => {
                    _ = try protocol.readBody(self.conn.transport, header, self.conn.recv_buf);
                    continue;
                },
                else => {
                    _ = try protocol.readBody(self.conn.transport, header, self.conn.recv_buf);
                    continue;
                },
            }
        }
    }

    fn isConnectionError(err: NextError) bool {
        return switch (err) {
            error.ConnectionClosed,
            error.ReadFailed,
            error.WriteFailed,
            => true,
            else => false,
        };
    }

    fn reconnect(self: *Replicator) InitError!void {
        // Close the old connection (ignore errors)
        self.conn.close();

        var delay_ms: u64 = 100;
        var attempts: u32 = 0;

        while (true) {
            if (self.stop_flag.load(.acquire)) return;
            attempts += 1;

            if (self.config.max_reconnect_attempts > 0 and
                attempts > self.config.max_reconnect_attempts)
            {
                std.log.err("Reconnection failed after {d} attempts", .{attempts - 1});
                return error.ServerError;
            }

            std.log.info("Reconnecting (attempt {d})...", .{attempts});
            // Sleep in slices so stop() is honoured during long backoffs.
            var slept: u64 = 0;
            while (slept < delay_ms and !self.stop_flag.load(.acquire)) : (slept += 100) {
                self.io.sleep(.fromMilliseconds(@intCast(@min(100, delay_ms - slept))), .awake) catch {};
            }
            if (self.stop_flag.load(.acquire)) return;

            // Try to establish a new connection
            self.conn = Connection.connect(self.allocator, self.io, self.config.conn) catch {
                delay_ms = @min(delay_ms * 2, self.config.max_reconnect_delay_ms);
                continue;
            };

            // Re-identify and start replication from last processed LSN
            self.identifySystem() catch {
                self.conn.close();
                delay_ms = @min(delay_ms * 2, self.config.max_reconnect_delay_ms);
                continue;
            };

            // Override start_position with last_processed_lsn for resume
            const saved_start = self.config.start_position;
            if (self.last_processed_lsn.value != 0) {
                self.config.start_position = self.last_processed_lsn;
            }
            self.startReplication() catch {
                self.config.start_position = saved_start;
                self.conn.close();
                delay_ms = @min(delay_ms * 2, self.config.max_reconnect_delay_ms);
                continue;
            };
            self.config.start_position = saved_start;

            // Reset status timer so we send a fresh status soon
            self.last_status_time_ms = 0;
            self.connection_epoch += 1;

            std.log.info("Reconnected successfully", .{});
            return;
        }
    }

    fn readCopyBody(self: *Replicator, header: protocol.MessageHeader) NextError![]u8 {
        // Errors pass through unchanged: a drop mid-body must still look like
        // a connection error so auto_reconnect can act on it.
        return self.conn.readBodyGrowing(header);
    }

    fn handleXLogData(self: *Replicator, body: []const u8) ?types.WalMessage {
        if (body.len < 25) return null;

        const wal_start = Lsn.readBig(body[1..9]);
        const wal_end = Lsn.readBig(body[9..17]);
        const send_time: i64 = @bitCast(std.mem.readInt(u64, body[17..25], .big));
        const data = body[25..];

        if (wal_end.value != 0) self.last_server_lsn = wal_end;
        if (wal_start.value != 0) self.last_received_lsn = wal_start;

        // Check end_position
        if (self.config.end_position) |end_pos| {
            if (wal_start.value > end_pos.value) return null;
        }

        return types.WalMessage{
            .wal_start = wal_start,
            .wal_end = wal_end,
            .send_time = send_time,
            .data = data,
        };
    }

    fn handleKeepalive(self: *Replicator, body: []const u8) NextError!void {
        if (body.len < 18) return;

        const server_lsn = Lsn.readBig(body[1..9]);
        // body[9..17] = send_time (skip)
        const reply_requested = body[17];

        if (server_lsn.value != 0) self.last_server_lsn = server_lsn;

        if (reply_requested == 1) {
            std.log.debug("keepalive reply_requested=1, sending status", .{});
            try self.sendStatus();
        }
    }

    /// Check if the end_position has been reached based on received LSN.
    fn endPositionReached(self: *Replicator) bool {
        if (self.config.end_position) |end_pos| {
            if (self.last_received_lsn.value != 0 and self.last_received_lsn.value >= end_pos.value) {
                return true;
            }
            if (self.last_server_lsn.value != 0 and self.last_server_lsn.value >= end_pos.value) {
                return true;
            }
        }
        return false;
    }

    /// Advance the processed LSN. Call this after successfully handling a message.
    pub fn ack(self: *Replicator, lsn: Lsn) void {
        self.last_processed_lsn = lsn;
    }

    /// Request the replicator to stop. Safe to call from another thread.
    /// The next call to `next()` will return `null`.
    pub fn stop(self: *Replicator) void {
        self.stop_flag.store(true, .release);
    }

    /// Check whether a stop has been requested. Safe to call from any thread.
    pub fn isStopRequested(self: *Replicator) bool {
        return self.stop_flag.load(.acquire);
    }

    fn maybeSendStatus(self: *Replicator) NextError!void {
        const now_ms = Io.Clock.awake.now(self.io).toMilliseconds();
        const interval: i64 = @intCast(self.config.status_interval_ms);
        if (now_ms - self.last_status_time_ms >= interval) {
            try self.sendStatus();
        }
    }

    /// Send a standby status update to the server.
    pub fn sendStatus(self: *Replicator) NextError!void {
        if (self.conn.closed) return error.ConnectionClosed;
        std.log.debug("sending status: processed_lsn={f} server_lsn={f}", .{
            self.last_processed_lsn,
            self.last_server_lsn,
        });
        self.last_status_time_ms = Io.Clock.awake.now(self.io).toMilliseconds();

        const lsn_location = if (self.last_processed_lsn.value == 0)
            Lsn.zero
        else
            self.last_processed_lsn.inc();

        // Convert current time to PG epoch (microseconds since 2000-01-01)
        const now_us = Io.Clock.real.now(self.io).toMicroseconds();
        const pg_timestamp = now_us - PG_EPOCH_OFFSET_US;

        var buf: [128]u8 = undefined;
        const msg = protocol.encodeStandbyStatus(
            &buf,
            lsn_location,
            lsn_location,
            lsn_location,
            pg_timestamp,
            false,
        );
        try self.conn.transport.writeAll(msg);
    }

    pub fn deinit(self: *Replicator) void {
        self.freeIdentity();
        self.conn.close();
    }
};

test "a connection dropped mid-body is reported as a connection error" {
    var source = @import("testing_fake.zig").Fake{ .server = false };
    defer source.deinit();
    try source.in.appendSlice(std.testing.allocator, "d\x00\x00\x00\x40w"); // truncated
    var replicator: Replicator = .{
        .conn = try source.conn(),
        .allocator = std.testing.allocator,
        .io = std.testing.io,
        .config = .{ .conn = .{ .user = "u", .database = "d" }, .slot_name = "s" },
    };
    defer replicator.deinit();
    try std.testing.expectError(error.ConnectionClosed, replicator.next());
}

test "deinit after the connection was already closed" {
    var source = @import("testing_fake.zig").Fake{ .server = false };
    defer source.deinit();
    var replicator: Replicator = .{
        .conn = try source.conn(),
        .allocator = std.testing.allocator,
        .io = std.testing.io,
        .config = .{ .conn = .{ .user = "u", .database = "d" }, .slot_name = "s" },
    };
    replicator.conn.close(); // what a failed reconnect leaves behind
    replicator.deinit();
}
