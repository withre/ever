//! Wire protocol for Ever inter-process communication.
//!
//! Binary frame format:
//! ┌───────────┬──────────┬──────────┬──────────────────┐
//! │ version   │ msg_type │ body_len │ body             │
//! │ u8        │ u8       │ u32 LE   │ [body_len]u8     │
//! └───────────┴──────────┴──────────┴──────────────────┘
//!
//! Bodies are JSON-encoded.

const std = @import("std");
const Allocator = std.mem.Allocator;

pub const PROTOCOL_VERSION: u8 = 1;
pub const HEADER_SIZE: usize = 6; // version(1) + msg_type(1) + body_len(4)
pub const MAX_MESSAGE_SIZE: u32 = 16 * 1024 * 1024; // 16MB

pub const MessageType = enum(u8) {
    // Requests
    publish = 0x01,
    fetch = 0x02,
    create_topic = 0x03,
    delete_topic = 0x04,
    list_topics = 0x05,
    // 0x06 is retired. It was `ack` -- a consumer-group offset commit that
    // replied ack_ok and stored nothing, so every client that committed a
    // cursor through it was told it worked. Do not reuse the byte: an old
    // client's ack must keep getting 400 rather than being silently
    // reinterpreted as a later opcode. See air/v0.1/ack-opcode-removal.org.
    register_hook = 0x07,
    unregister_hook = 0x08,
    list_hooks = 0x09,
    add_timer = 0x0A,
    remove_timer = 0x0B,
    list_timers = 0x0C,
    timer_info = 0x0D,
    hook_ps = 0x0E,
    hook_logs = 0x0F,
    status = 0x10,

    // Responses
    publish_ok = 0x81,
    fetch_ok = 0x82,
    create_topic_ok = 0x83,
    delete_topic_ok = 0x84,
    list_topics_ok = 0x85,
    // 0x86 is retired with its request; see 0x06 above.
    register_hook_ok = 0x87,
    unregister_hook_ok = 0x88,
    list_hooks_ok = 0x89,
    add_timer_ok = 0x8A,
    remove_timer_ok = 0x8B,
    list_timers_ok = 0x8C,
    timer_info_ok = 0x8D,
    hook_ps_ok = 0x8E,
    hook_logs_ok = 0x8F,
    status_ok = 0x90,

    // Error
    error_response = 0xFF,

    /// Non-exhaustive on purpose: `msg_type` arrives as an untrusted byte and
    /// `readFrame` converts it with `@enumFromInt`, which on an exhaustive
    /// enum is illegal behaviour for every unassigned value — a panic on the
    /// connection thread, which ends the whole store process. With `_` the
    /// conversion is total, and an unassigned byte falls through to the
    /// server's `else` arm, which answers 400 "unknown request type" and
    /// keeps the connection. Do not remove this while `readFrame` decodes
    /// straight from the wire. See air/v0.1/protocol-unknown-opcode.org.
    _,
};

// --- Bytes reserved for embedders ---
//
// A server built on this module may define requests of its own, and
// `Client.request` sends them. These are the bytes Ever promises never to
// assign, so that an embedder's opcode cannot later become one of Ever's:
// requests 0x40-0x7F, and replies 0xC0-0xFE, the requests' mirror. A stock
// server answers a reserved byte 400 "unknown request type" and keeps the
// connection, as it answers any byte it does not serve.
//
// 0xFF stays `error_response` for everyone. A server answering an embedder's
// request with an error should send it, so a stock client maps the error as
// it maps Ever's own. (air/v0.1/client-raw-request.org)
pub const embedder_request_first: u8 = 0x40;
pub const embedder_request_last: u8 = 0x7F;
pub const embedder_response_first: u8 = 0xC0;
pub const embedder_response_last: u8 = 0xFE;

pub const Frame = struct {
    version: u8,
    msg_type: MessageType,
    body: []const u8,
};

// --- Request/Response types ---

pub const PublishRequest = struct {
    topic: []const u8,
    key: ?[]const u8 = null,
    value: []const u8,
};

pub const PublishResponse = struct {
    offset: u64,
};

pub const FetchRequest = struct {
    topic: ?[]const u8 = null,
    pattern: ?[]const u8 = null,
    /// Topic-local skip count: skip the first `offset` non-marker events
    /// (NOT a global log offset). Rejected on pattern requests unless zero:
    /// applied per matching topic it is a number no client can compute a
    /// next value for — resume a pattern with `after_offset`.
    /// (air/v0.1/pattern-fetch-rejects-offset.org)
    offset: u64 = 0,
    /// Global-offset cursor: resume strictly after this global log offset —
    /// the value printed as `[topic:offset]` and carried in event bodies.
    /// When set, the server ignores `offset` (clients enforce exclusivity;
    /// this rule keeps the protocol total).
    after_offset: ?u64 = null,
    max_count: u32 = 100,
    block_ms: u32 = 0,
};

pub const EventData = struct {
    offset: u64,
    timestamp: i64,
    key: ?[]const u8 = null,
    value: []const u8,
    topic: ?[]const u8 = null,
};

pub const FetchResponse = struct {
    events: []const EventData,
    /// Total non-marker events in the requested topic. Populated for
    /// exact-topic requests only (`null` for pattern requests, which
    /// aggregate several topics). Powers the client-side "start beyond
    /// end of topic" warning.
    topic_events: ?u64 = null,
    /// Global log offset the server scanned up to, exclusive: every offset
    /// below this has been tested against the request and either delivered
    /// or ruled out. A client may resume from here without re-testing.
    /// Null when the request did not scan (exact-topic reads walk an index).
    scan_watermark: ?u64 = null,
};

pub const TopicRequest = struct {
    topic: []const u8,
};

pub const TopicInfoItem = struct {
    name: []const u8,
    deleted: bool = false,
};

pub const ListTopicsResponse = struct {
    topics: []const TopicInfoItem,
};

pub const ErrorResponse = struct {
    code: u16,
    message: []const u8,
};

// --- Hook request/response types ---

pub const RegisterHookRequest = struct {
    pattern: []const u8,
    command: []const u8,
    cwd: []const u8,
    once: bool = false,
    env: ?[]const []const u8 = null,
    name: ?[]const u8 = null,
    /// Starting cursor for the new hook (topic-local skip count).
    /// `null` — the default — means "current tip", resolved atomically by
    /// the server against the TopicManager's publish lock so no event can
    /// slip between tip-read and hook insertion. Pass `0` for a full
    /// historical replay, or an explicit value for partial replay.
    start_cursor: ?u64 = null,
    /// When true, `pattern` must be an exact topic name; the server creates
    /// the topic AND registers the hook in one critical section under the
    /// TopicManager's publish lock, so no event can precede the hook. Fails
    /// (registering nothing) if the topic already exists. Defaulted so old
    /// clients are unaffected. Mutually exclusive with `start_cursor`.
    create_topic: bool = false,
};

pub const RegisterHookResponse = struct {
    id: u64,
};

pub const UnregisterHookRequest = struct {
    id: u64,
};

pub const HookInfo = struct {
    id: u64,
    name: ?[]const u8 = null,
    pattern: []const u8,
    command: []const u8,
    cwd: []const u8,
    cursor: u64,
    once: bool = false,
    env: ?[]const []const u8 = null,
    // Execution counters (hook-failure-visibility). Defaulted so a new CLI
    // against an old store (and vice versa) degrades gracefully.
    fired_count: u64 = 0,
    failure_count: u64 = 0,
    last_exit_status: ?u8 = null,
    last_failed_offset: ?u64 = null,
    // Derived listing fields (hook-list-legibility). `pending` is the number
    // of matching events not yet processed (capped server-side; see
    // `net.hook_pending_cap`), `cursor_kind` tags the polymorphic `cursor`
    // ("topic_local" for exact topics, "global" for prefix/wildcard) so the
    // raw value is self-describing. Defaulted for old-store compatibility.
    pending: u64 = 0,
    cursor_kind: []const u8 = "topic_local",
};

pub const ListHooksResponse = struct {
    hooks: []const HookInfo,
};

// --- Timer request/response types ---

pub const AddTimerRequest = struct {
    name: []const u8,
    schedule_type: []const u8, // "interval" or "cron"
    schedule_value: []const u8, // e.g. "5m" or "0 3 * * *"
    topic: []const u8,
    payload: []const u8 = "{}",
    persistent: bool = true,
};

pub const RemoveTimerRequest = struct {
    name: []const u8,
};

pub const TimerInfoRequest = struct {
    name: []const u8,
};

pub const TimerInfoData = struct {
    name: []const u8,
    schedule: []const u8,
    topic: []const u8,
    payload: []const u8,
    last_fired_at: i64,
    fire_count: u64,
    persistent: bool,
    created_at: i64,
};

pub const ListTimersResponse = struct {
    timers: []const TimerInfoData,
};

pub const TimerInfoResponse = struct {
    timer: TimerInfoData,
};

// --- Hook process/log request/response types ---

pub const HookPsRequest = struct {
    _unused: u8 = 0,
};

pub const HookProcessInfo = struct {
    hook_id: u64,
    pid: i32,
    pattern: []const u8,
    command: []const u8,
    start_time: i64,
    log_path: []const u8,
};

pub const HookPsResponse = struct {
    processes: []const HookProcessInfo,
};

pub const HookLogsRequest = struct {
    hook_id: u64,
    max_bytes: u32 = 65536,
};

pub const HookLogsResponse = struct {
    hook_id: u64,
    log_path: []const u8,
    content: []const u8,
};

// --- Status request/response types ---

pub const StatusRequest = struct {
    _unused: u8 = 0, // no parameters; mirrors HookPsRequest
};

pub const StatusTopicInfo = struct {
    name: []const u8,
    events: u64,
    deleted: bool = false,
};

pub const StatusHookInfo = struct {
    id: u64,
    pattern: []const u8,
    command: []const u8,
    cursor: u64,
};

pub const StatusResponse = struct {
    data_dir: []const u8,
    segments: u64,
    total_bytes: u64,
    total_events: u64,
    topics: []const StatusTopicInfo,
    hooks: []const StatusHookInfo,
    timer_count: u64,
    uptime_ms: u64,
};

// --- Encoding/Decoding ---

/// Encode a frame header and body to a buffer. Returns the encoded slice.
pub fn encodeFrame(buf: []u8, msg_type: MessageType, body: []const u8) error{BufferTooSmall}![]u8 {
    const total = HEADER_SIZE + body.len;
    if (buf.len < total) return error.BufferTooSmall;

    buf[0] = PROTOCOL_VERSION;
    buf[1] = @intFromEnum(msg_type);
    std.mem.writeInt(u32, buf[2..6], @intCast(body.len), .little);
    @memcpy(buf[HEADER_SIZE .. HEADER_SIZE + body.len], body);

    return buf[0..total];
}

/// Encode a frame and write it to a posix fd.
/// The header and body go out in ONE syscall, and that is load-bearing.
///
/// Written as two `write` calls, the header goes immediately and the body is
/// held by Nagle -- there is unacknowledged data on the connection and the
/// body is a small partial segment -- until the peer's delayed ACK fires, at
/// 40ms on Linux. That was ~41ms on every response Ever sent after the first
/// on a connection, measured as header in 0.32ms and body 40.76ms later.
/// See air/v0.1/protocol-frame-single-write.org.
///
/// Success means the frame's last byte is in the socket's send buffer; an
/// error means it is not, so the peer has not received a complete frame.
/// `error.WouldBlock` is `EAGAIN`: on a blocking socket, the `SO_SNDTIMEO`
/// the caller set expired with nothing more written.
pub fn writeFrame(fd: std.posix.fd_t, msg_type: MessageType, body: []const u8) !void {
    var header: [HEADER_SIZE]u8 = undefined;
    header[0] = PROTOCOL_VERSION;
    header[1] = @intFromEnum(msg_type);
    std.mem.writeInt(u32, header[2..6], @intCast(body.len), .little);

    try writevAll(fd, &header, body);
}

/// Write `header` followed by `body` as a single `writev`, resuming across
/// the boundary on a short write.
///
/// Resumption is the whole difficulty: `writev` may return having written
/// fewer bytes than asked, and the remainder can begin part-way through the
/// header, exactly at the boundary, or part-way through the body. Restarting
/// either buffer instead of advancing past `written` would put duplicate
/// bytes on the wire and desynchronise the peer's framing for the life of
/// the connection -- a corrupted stream rather than a slow one.
fn writevAll(fd: std.posix.fd_t, header: []const u8, body: []const u8) !void {
    const total = header.len + body.len;
    var written: usize = 0;
    while (written < total) {
        // Slice both buffers by how far we have already got. Whichever is
        // fully sent contributes a zero-length iovec, which is legal.
        const h_done = @min(written, header.len);
        const b_done = written - h_done;
        const h_rest = header[h_done..];
        const b_rest = body[b_done..];
        var iov = [2]std.posix.iovec_const{
            .{ .base = h_rest.ptr, .len = h_rest.len },
            .{ .base = b_rest.ptr, .len = b_rest.len },
        };

        const rc = std.os.linux.writev(fd, &iov, iov.len);
        const signed: isize = @bitCast(rc);
        if (signed < 0) {
            const errno: u16 = @truncate(@as(usize, @bitCast(-signed)));
            switch (errno) {
                32 => return error.BrokenPipe, // EPIPE
                104 => return error.ConnectionResetByPeer, // ECONNRESET
                // EAGAIN. On a blocking socket this is `SO_SNDTIMEO`
                // expiring with nothing written; retrying it waited the
                // whole timeout again, for ever, so a peer that stopped
                // reading held the writer past every deadline the caller
                // set. Report it, as a read's timeout already reports.
                // (air/v0.1/client-request-not-sent.org)
                11 => return error.WouldBlock,
                4 => continue, // EINTR: interrupted before writing anything
                else => return error.Unexpected,
            }
        }
        if (rc == 0) return error.BrokenPipe;
        written += rc;
    }
}

/// Byte-for-byte the resumption arithmetic `writevAll` uses, exposed so a
/// test can drive short writes deliberately instead of hoping a socket
/// produces one. Returns the two remaining slices after `written` bytes.
pub fn frameRemainder(header: []const u8, body: []const u8, written: usize) struct { []const u8, []const u8 } {
    const h_done = @min(written, header.len);
    const b_done = written - h_done;
    return .{ header[h_done..], body[b_done..] };
}

/// Read a frame from a posix fd. Returns null on clean EOF.
/// Caller owns the returned body slice. A stream that ends inside a frame is
/// `error.IncompleteHeader` or `error.IncompleteBody`, and an error return
/// leaves nothing allocated.
///
/// Every byte of the header is attacker-controlled. `version` and `body_len`
/// are range-checked here; `msg_type` is made total by `MessageType` being
/// non-exhaustive, so an unrecognised opcode is a value this function returns
/// rather than a panic it takes the process down with. Deciding what to do
/// with an unrecognised opcode belongs to the caller's dispatch.
pub fn readFrame(allocator: Allocator, fd: std.posix.fd_t) !?Frame {
    var header: [HEADER_SIZE]u8 = undefined;
    const header_read = readAll(fd, &header) catch return null;
    if (header_read == 0) return null; // Clean EOF
    if (header_read < HEADER_SIZE) return error.IncompleteHeader;

    const version = header[0];
    if (version != PROTOCOL_VERSION) return error.UnsupportedVersion;

    const msg_type: MessageType = @enumFromInt(header[1]);
    const body_len = std.mem.readInt(u32, header[2..6], .little);
    if (body_len > MAX_MESSAGE_SIZE) return error.MessageTooLarge;

    const body = try allocator.alloc(u8, body_len);
    errdefer allocator.free(body);

    const body_read = readAll(fd, body) catch {
        allocator.free(body);
        return null;
    };
    // The stream ended mid-body. The `errdefer` above frees `body` on this
    // error return, and must be its only free. The arm above frees by hand
    // because `return null` is not an error return, so no `errdefer` runs
    // there; the two arms differ on purpose.
    if (body_read < body_len) return error.IncompleteBody;

    return .{
        .version = version,
        .msg_type = msg_type,
        .body = body,
    };
}

/// Encode a typed message to JSON bytes.
pub fn encodeBody(allocator: Allocator, value: anytype) ![]u8 {
    return std.json.Stringify.valueAlloc(allocator, value, .{});
}

/// Decode JSON bytes to a typed message.
pub fn decodeBody(comptime T: type, allocator: Allocator, body: []const u8) !std.json.Parsed(T) {
    return std.json.parseFromSlice(T, allocator, body, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
    });
}

// --- Error code helpers ---

pub const ErrorCode = struct {
    pub const bad_request: u16 = 400;
    pub const not_found: u16 = 404;
    pub const conflict: u16 = 409;
    pub const too_large: u16 = 413;
    pub const internal: u16 = 500;
};

// --- Low-level posix I/O helpers ---

fn writeAll(fd: std.posix.fd_t, data: []const u8) !void {
    var written: usize = 0;
    while (written < data.len) {
        const remaining = data[written..];
        const rc = std.os.linux.write(fd, remaining.ptr, remaining.len);
        if (@as(isize, @bitCast(rc)) < 0) {
            const errno: u16 = @truncate(@as(usize, @bitCast(-@as(isize, @bitCast(rc)))));
            return switch (errno) {
                32 => error.BrokenPipe, // EPIPE
                104 => error.ConnectionResetByPeer, // ECONNRESET
                11 => continue, // EAGAIN
                else => error.Unexpected,
            };
        }
        if (rc == 0) return error.BrokenPipe;
        written += rc;
    }
}

fn readAll(fd: std.posix.fd_t, buf: []u8) !usize {
    var total: usize = 0;
    while (total < buf.len) {
        const n = std.posix.read(fd, buf[total..]) catch |err| return err;
        if (n == 0) return total; // EOF
        total += n;
    }
    return total;
}

// --- Tests ---

test "frame encode and decode round-trip" {
    var buf: [1024]u8 = undefined;
    const body = "hello world";
    const encoded = try encodeFrame(&buf, .publish, body);

    // Parse header
    try std.testing.expectEqual(PROTOCOL_VERSION, encoded[0]);
    try std.testing.expectEqual(MessageType.publish, @as(MessageType, @enumFromInt(encoded[1])));
    const body_len = std.mem.readInt(u32, encoded[2..6], .little);
    try std.testing.expectEqual(@as(u32, 11), body_len);
    try std.testing.expectEqualStrings("hello world", encoded[6..]);
}

test "body encode and decode PublishRequest" {
    const req = PublishRequest{
        .topic = "test-topic",
        .key = "my-key",
        .value = "{\"data\":1}",
    };

    const body = try encodeBody(std.testing.allocator, req);
    defer std.testing.allocator.free(body);

    const parsed = try decodeBody(PublishRequest, std.testing.allocator, body);
    defer parsed.deinit();

    try std.testing.expectEqualStrings("test-topic", parsed.value.topic);
    try std.testing.expectEqualStrings("my-key", parsed.value.key.?);
    try std.testing.expectEqualStrings("{\"data\":1}", parsed.value.value);
}

test "body encode and decode FetchResponse" {
    const events = [_]EventData{
        .{ .offset = 0, .timestamp = 1000, .key = null, .value = "v0" },
        .{ .offset = 1, .timestamp = 1001, .key = "k1", .value = "v1" },
    };

    const resp = FetchResponse{ .events = &events, .scan_watermark = 42 };

    const body = try encodeBody(std.testing.allocator, resp);
    defer std.testing.allocator.free(body);

    const parsed = try decodeBody(FetchResponse, std.testing.allocator, body);
    defer parsed.deinit();

    try std.testing.expectEqual(@as(usize, 2), parsed.value.events.len);
    try std.testing.expectEqualStrings("v0", parsed.value.events[0].value);
    try std.testing.expectEqualStrings("k1", parsed.value.events[1].key.?);
    try std.testing.expectEqual(@as(?u64, 42), parsed.value.scan_watermark);
}

test "scan_watermark is additive: old client, new server and the reverse" {
    // New server → old client: a response carrying the field decodes in a
    // client that does not know it. The stand-in for the shipped client is
    // FetchResponse as it was before the field existed, run through the same
    // decode path (`ignore_unknown_fields` is what makes this hold).
    const OldFetchResponse = struct {
        events: []const EventData,
        topic_events: ?u64 = null,
    };
    const new_body = try encodeBody(std.testing.allocator, FetchResponse{
        .events = &.{},
        .scan_watermark = 7,
    });
    defer std.testing.allocator.free(new_body);
    const old_view = try decodeBody(OldFetchResponse, std.testing.allocator, new_body);
    defer old_view.deinit();
    try std.testing.expectEqual(@as(usize, 0), old_view.value.events.len);

    // Old server → new client: a response without the field decodes with
    // `null`, which is exactly "behave as today".
    const old_body = try encodeBody(std.testing.allocator, OldFetchResponse{ .events = &.{} });
    defer std.testing.allocator.free(old_body);
    const new_view = try decodeBody(FetchResponse, std.testing.allocator, old_body);
    defer new_view.deinit();
    try std.testing.expectEqual(@as(?u64, null), new_view.value.scan_watermark);
}

test "body encode and decode StatusResponse round-trip" {
    const topics = [_]StatusTopicInfo{
        .{ .name = "agent.tasks", .events = 42 },
        .{ .name = "agent.old", .events = 3, .deleted = true },
    };
    const hooks = [_]StatusHookInfo{
        .{ .id = 7, .pattern = "agent.", .command = "./notify.sh", .cursor = 12 },
    };
    const resp = StatusResponse{
        .data_dir = "/var/lib/ever",
        .segments = 2,
        .total_bytes = 4096,
        .total_events = 45,
        .topics = &topics,
        .hooks = &hooks,
        .timer_count = 3,
        .uptime_ms = 123456,
    };

    const body = try encodeBody(std.testing.allocator, resp);
    defer std.testing.allocator.free(body);

    const parsed = try decodeBody(StatusResponse, std.testing.allocator, body);
    defer parsed.deinit();

    try std.testing.expectEqualStrings("/var/lib/ever", parsed.value.data_dir);
    try std.testing.expectEqual(@as(u64, 2), parsed.value.segments);
    try std.testing.expectEqual(@as(u64, 4096), parsed.value.total_bytes);
    try std.testing.expectEqual(@as(u64, 45), parsed.value.total_events);
    try std.testing.expectEqual(@as(usize, 2), parsed.value.topics.len);
    try std.testing.expectEqualStrings("agent.tasks", parsed.value.topics[0].name);
    try std.testing.expectEqual(@as(u64, 42), parsed.value.topics[0].events);
    try std.testing.expectEqual(false, parsed.value.topics[0].deleted);
    try std.testing.expectEqual(true, parsed.value.topics[1].deleted);
    try std.testing.expectEqual(@as(usize, 1), parsed.value.hooks.len);
    try std.testing.expectEqualStrings("agent.", parsed.value.hooks[0].pattern);
    try std.testing.expectEqualStrings("./notify.sh", parsed.value.hooks[0].command);
    try std.testing.expectEqual(@as(u64, 12), parsed.value.hooks[0].cursor);
    try std.testing.expectEqual(@as(u64, 3), parsed.value.timer_count);
    try std.testing.expectEqual(@as(u64, 123456), parsed.value.uptime_ms);
}

test "no opcode Ever assigns falls in a range reserved for embedders" {
    // The reservation is a promise to every embedder that took a byte from
    // it; this is what keeps the promise when the next opcode is added.
    // By name, through std.meta: `@typeInfo`'s enum layout differs between
    // the pinned Zig and the 0.18-dev Reverie builds this file with.
    inline for (comptime std.meta.fieldNames(MessageType)) |name| {
        const byte: u8 = @intFromEnum(@field(MessageType, name));
        try std.testing.expect(byte < embedder_request_first or byte > embedder_request_last);
        try std.testing.expect(byte < embedder_response_first or byte > embedder_response_last);
    }
}

test "status message type codepoints" {
    try std.testing.expectEqual(@as(u8, 0x10), @intFromEnum(MessageType.status));
    try std.testing.expectEqual(@as(u8, 0x90), @intFromEnum(MessageType.status_ok));
}

test "frame encode buffer too small" {
    var buf: [4]u8 = undefined;
    const result = encodeFrame(&buf, .publish, "hello");
    try std.testing.expectError(error.BufferTooSmall, result);
}

// --- A peer that stops mid-frame ---
//
// `readFrame` allocates a body before it reads it, so a stream that ends
// inside the body must leave the caller an error and the allocator nothing.
// `std.testing.allocator` ends the test binary on a double free and fails the
// test on a leak, so in the tests below the expected error is the assertion
// and the allocator checks the rest.

/// A connected pair of stream sockets: bytes written to one end are read
/// from the other, and closing one end is end-of-stream at the other.
fn testSocketPair() ![2]std.os.linux.fd_t {
    var fds: [2]std.os.linux.fd_t = undefined;
    const rc = std.os.linux.socketpair(std.os.linux.AF.UNIX, std.os.linux.SOCK.STREAM | std.os.linux.SOCK.CLOEXEC, 0, &fds);
    if (std.os.linux.errno(rc) != .SUCCESS) return error.SocketPairFailed;
    return fds;
}

/// Write a frame header naming `body_len` bytes of body, and no body.
fn writeTestHeader(fd: std.posix.fd_t, body_len: u32) !void {
    var header: [HEADER_SIZE]u8 = undefined;
    header[0] = PROTOCOL_VERSION;
    header[1] = @intFromEnum(MessageType.publish);
    std.mem.writeInt(u32, header[2..6], body_len, .little);
    try writeAll(fd, &header);
}

test "readFrame: a body cut short is IncompleteBody, freed once" {
    const whole_body: [100]u8 = @splat('w');
    const fds = try testSocketPair();
    defer _ = std.os.linux.close(fds[0]);
    {
        defer _ = std.os.linux.close(fds[1]);
        // Control: a whole frame first, so the error below is the cut's and
        // not the harness's.
        try writeFrame(fds[1], .publish, &whole_body);
        // A header naming 100 bytes, 10 of them, and the writer gone.
        try writeTestHeader(fds[1], 100);
        try writeAll(fds[1], "0123456789");
    }

    const whole = (try readFrame(std.testing.allocator, fds[0])) orelse return error.TestUnexpectedResult;
    defer std.testing.allocator.free(whole.body);
    try std.testing.expectEqualStrings(&whole_body, whole.body);

    try std.testing.expectError(error.IncompleteBody, readFrame(std.testing.allocator, fds[0]));
}

test "writeFrame: a send timeout is WouldBlock, not retried for ever" {
    const fds = try testSocketPair();
    defer _ = std.os.linux.close(fds[0]);
    defer _ = std.os.linux.close(fds[1]);

    // Nobody reads fds[0], and the frame is larger than both buffers, so the
    // write blocks; the timeout set on the writer's socket must end it.
    // (air/v0.1/client-request-not-sent.org)
    const timeout: std.posix.timeval = .{ .sec = 0, .usec = 200_000 };
    try std.posix.setsockopt(fds[1], std.posix.SOL.SOCKET, std.posix.SO.SNDTIMEO, std.mem.asBytes(&timeout));
    const body = try std.testing.allocator.alloc(u8, 4 * 1024 * 1024);
    defer std.testing.allocator.free(body);
    @memset(body, 'b');

    try std.testing.expectError(error.WouldBlock, writeFrame(fds[1], .publish, body));
}

test "readFrame: a header alone naming the largest body is IncompleteBody, freed once" {
    const fds = try testSocketPair();
    defer _ = std.os.linux.close(fds[0]);
    {
        defer _ = std.os.linux.close(fds[1]);
        // The cheapest cut: six bytes naming the largest body the bound
        // allows (16 MiB), none of it sent. The body is allocated before the
        // read finds the stream gone.
        try writeTestHeader(fds[1], MAX_MESSAGE_SIZE);
    }

    try std.testing.expectError(error.IncompleteBody, readFrame(std.testing.allocator, fds[0]));
}
