//! Test-only: an in-memory scripted peer standing in for a Postgres server,
//! so ingest/processor/replication logic can be tested without one.
const std = @import("std");
const Transport = @import("transport.zig").Transport;
const Connection = @import("connection.zig").Connection;
const A = std.testing.allocator;

pub const Fake = struct {
    in: std.ArrayListUnmanaged(u8) = .empty,
    pos: usize = 0,
    /// Everything the client wrote.
    out: std.ArrayListUnmanaged(u8) = .empty,
    /// Client bytes not yet forming a whole message.
    pending: std.ArrayListUnmanaged(u8) = .empty,
    execs: usize = 0,
    /// Answer queries. False for a replication source.
    server: bool = true,
    /// Return no row from executed statements.
    no_rows: bool = false,
    /// Set once the client has read all scripted input.
    stop_when_drained: ?*std.atomic.Value(bool) = null,

    pub fn conn(self: *Fake) !Connection {
        return .{
            .transport = .{
                .context = self,
                .read_fn = read,
                .write_fn = write,
                .close_fn = close,
                .has_pending_fn = hasPending,
            },
            .allocator = A,
            .io = std.testing.io,
            .recv_buf = try A.alloc(u8, 1 << 20),
        };
    }

    pub fn deinit(self: *Fake) void {
        self.in.deinit(A);
        self.out.deinit(A);
        self.pending.deinit(A);
    }

    pub fn wrote(self: *const Fake, needle: []const u8) bool {
        return std.mem.indexOf(u8, self.out.items, needle) != null;
    }

    fn read(ctx: *anyopaque, buf: []u8) Transport.ReadError!usize {
        const self: *Fake = @ptrCast(@alignCast(ctx));
        const n = @min(buf.len, self.in.items.len - self.pos);
        @memcpy(buf[0..n], self.in.items[self.pos..][0..n]);
        self.pos += n;
        if (self.pos == self.in.items.len) {
            if (self.stop_when_drained) |flag| flag.store(true, .release);
        }
        return n;
    }

    fn close(_: *anyopaque) void {}

    fn hasPending(_: *anyopaque) bool {
        return true;
    }

    /// Queue one backend message.
    pub fn msg(self: *Fake, msg_type: u8, body: []const u8) void {
        self.in.append(A, msg_type) catch unreachable;
        appendInt(u32, &self.in, @intCast(body.len + 4));
        self.in.appendSlice(A, body) catch unreachable;
    }

    /// Queue XLogData wrapped in CopyData.
    pub fn xlog(self: *Fake, lsn: u64, payload: []const u8) void {
        var body: std.ArrayListUnmanaged(u8) = .empty;
        defer body.deinit(A);
        body.append(A, 'w') catch unreachable;
        appendInt(u64, &body, lsn);
        appendInt(u64, &body, lsn);
        appendInt(u64, &body, 0);
        body.appendSlice(A, payload) catch unreachable;
        self.msg('d', body.items);
    }

    fn write(ctx: *anyopaque, data: []const u8) Transport.WriteError!void {
        const self: *Fake = @ptrCast(@alignCast(ctx));
        self.out.appendSlice(A, data) catch return error.WriteFailed;
        if (!self.server) return;
        self.pending.appendSlice(A, data) catch return error.WriteFailed;
        while (self.pending.items.len >= 5) {
            const len = std.mem.readInt(u32, self.pending.items[1..5], .big);
            if (self.pending.items.len < 1 + len) break;
            const body = self.pending.items[5 .. 1 + len];
            switch (self.pending.items[0]) {
                'Q' => if (std.mem.startsWith(u8, body, "COPY")) {
                    self.msg('G', "");
                } else {
                    self.msg('C', "OK\x00");
                    self.msg('Z', "I");
                },
                'E' => self.execs += 1,
                'S' => {
                    while (self.execs > 0) : (self.execs -= 1) {
                        if (!self.no_rows) self.msg('D', "\x00\x01\x00\x00\x00\x011");
                        self.msg('C', "OK\x00");
                    }
                    self.msg('Z', "I");
                },
                'c' => self.msg('Z', "I"),
                else => {},
            }
            self.pending.replaceRange(A, 0, 1 + len, &.{}) catch unreachable;
        }
    }
};

fn appendInt(comptime T: type, list: *std.ArrayListUnmanaged(u8), v: T) void {
    list.appendSlice(A, &std.mem.toBytes(std.mem.nativeToBig(T, v))) catch unreachable;
}

// pgoutput messages with zeroed fields.
fn zeros(comptime n: usize) [n]u8 {
    return @splat(0);
}
pub const begin = "B" ++ zeros(6) ++ "\x03\xe8" ++ zeros(8) ++ "\x00\x00\x00\x07";
pub const commit = "C" ++ zeros(25);
pub const begin_prepare = "b" ++ zeros(24) ++ "\x00\x00\x00\x07g\x00";
pub fn insert(comptime oid: u8) []const u8 {
    return "I\x00\x00\x00" ++ [_]u8{oid} ++ "N\x00\x01t\x00\x00\x00\x02{}";
}

/// Pack messages the way the Ingestor stores them in wal_batches.data.
pub fn batch(messages: []const []const u8) ![]u8 {
    var list: std.ArrayListUnmanaged(u8) = .empty;
    errdefer list.deinit(A);
    for (messages) |m| {
        appendInt(u32, &list, @intCast(m.len));
        try list.appendSlice(A, m);
    }
    return list.toOwnedSlice(A);
}
