//! Client library for connecting to the Ever store.
//!
//! Provides Publisher and Subscriber functionality through a unified Client.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const net = Io.net;
const protocol = @import("../protocol/message.zig");
const store = @import("../store/store.zig");
const status_mod = @import("../store/status.zig");

pub const FetchResult = struct {
    events: []Event,
    /// Total non-marker events in the topic — present for exact-topic
    /// fetches, `null` for pattern fetches. See `FetchResponse.topic_events`.
    topic_events: ?u64 = null,
    /// Global log offset the server scanned up to, exclusive — present for
    /// pattern-after-offset fetches, `null` when the request did not scan
    /// (and from an older server, which is exactly "behave as today").
    /// Resume strictly after `max(last delivered offset, scan_watermark - 1)`
    /// so a quiet pattern advances past examined ranges without deliveries.
    /// See `FetchResponse.scan_watermark`.
    scan_watermark: ?u64 = null,
    allocator: Allocator,

    pub fn deinit(self: *FetchResult) void {
        for (self.events) |evt| {
            if (evt.key) |k| self.allocator.free(k);
            if (evt.topic) |t| self.allocator.free(t);
            self.allocator.free(evt.value);
        }
        self.allocator.free(self.events);
    }
};

pub const Event = struct {
    offset: u64,
    timestamp: i64,
    key: ?[]const u8,
    value: []const u8,
    topic: ?[]const u8 = null,
};

pub const HookInfoOwned = struct {
    id: u64,
    name: ?[]const u8 = null,
    pattern: []const u8,
    command: []const u8,
    cwd: []const u8,
    cursor: u64,
    once: bool = false,
    env: ?[]const []const u8 = null,
    // Execution counters (hook-failure-visibility). Defaulted — an old store
    // that omits them yields zeros/nulls.
    fired_count: u64 = 0,
    failure_count: u64 = 0,
    last_exit_status: ?u8 = null,
    last_failed_offset: ?u64 = null,
    // Derived listing fields (hook-list-legibility). `pending` is capped
    // server-side (renders "1000+" at the cap); `cursor_kind` tags the
    // polymorphic `cursor` ("topic_local" | "global"). Always heap-duped by
    // `listHooks`; an old store that omits them yields 0 / "topic_local".
    pending: u64 = 0,
    cursor_kind: []const u8,

    pub fn deinit(self: HookInfoOwned, allocator: Allocator) void {
        if (self.name) |n| allocator.free(n);
        allocator.free(self.pattern);
        allocator.free(self.command);
        allocator.free(self.cwd);
        allocator.free(self.cursor_kind);
        if (self.env) |env| {
            for (env) |e| allocator.free(e);
            allocator.free(env);
        }
    }
};

pub const ListHooksResult = struct {
    hooks: []HookInfoOwned,
    allocator: Allocator,

    pub fn deinit(self: *ListHooksResult) void {
        for (self.hooks) |h| h.deinit(self.allocator);
        self.allocator.free(self.hooks);
    }
};

pub const HookProcessInfoOwned = struct {
    hook_id: u64,
    pid: i32,
    pattern: []const u8,
    command: []const u8,
    start_time: i64,
    log_path: []const u8,

    pub fn deinit(self: HookProcessInfoOwned, allocator: Allocator) void {
        allocator.free(self.pattern);
        allocator.free(self.command);
        allocator.free(self.log_path);
    }
};

pub const HookPsResult = struct {
    processes: []HookProcessInfoOwned,
    allocator: Allocator,

    pub fn deinit(self: *HookPsResult) void {
        for (self.processes) |p| p.deinit(self.allocator);
        self.allocator.free(self.processes);
    }
};

pub const HookLogsResult = struct {
    hook_id: u64,
    log_path: []const u8,
    content: []const u8,
    allocator: Allocator,

    pub fn deinit(self: *HookLogsResult) void {
        self.allocator.free(self.log_path);
        self.allocator.free(self.content);
    }
};

/// Owned result of a server status query. Wraps a `StoreStatus` whose
/// fields (including `data_dir`) are deep-copied from the wire response.
pub const StatusResult = struct {
    status: status_mod.StoreStatus,
    allocator: Allocator,

    pub fn deinit(self: *StatusResult) void {
        self.allocator.free(self.status.data_dir);
        self.status.deinit(self.allocator);
    }
};

pub const TimerInfo = struct {
    name: []const u8,
    schedule: []const u8,
    topic: []const u8,
    payload: []const u8,
    last_fired_at: i64,
    fire_count: u64,
    persistent: bool,
    created_at: i64,
};

pub const ListTimersResult = struct {
    timers: []TimerInfo,
    allocator: Allocator,

    pub fn deinit(self: *ListTimersResult) void {
        for (self.timers) |t| {
            self.allocator.free(t.name);
            self.allocator.free(t.schedule);
            self.allocator.free(t.topic);
            self.allocator.free(t.payload);
        }
        self.allocator.free(self.timers);
    }
};

/// The frame that answers `Client.request`: its type as the server sent it,
/// and its body, which the caller owns.
pub const Reply = struct {
    msg_type: protocol.MessageType,
    body: []const u8,
    allocator: Allocator,

    pub fn deinit(self: Reply) void {
        self.allocator.free(self.body);
    }
};

/// Both fields of a server `error_response`, retained on the `Client` for
/// the caller who wants the text beside the tag. `message` is owned by the
/// client's allocator and lives until the next request (or `deinit`).
pub const ServerErrorInfo = struct { code: u16, message: []const u8 };

/// A server `error_response`, mapped tag-by-tag from the protocol's codes
/// (400, 404, 409, 413, 500) so a caller's `switch` reads like the protocol.
/// `error.ServerError` is the fallback: a code this client predates, or a
/// body that did not parse (`lastError().?.code == 0` in that case).
pub const ServerError = error{ BadRequest, NotFound, Conflict, TooLarge, Internal, ServerError };

/// Unified client for publishing and subscribing to the Ever store.
///
/// Library contract: no method writes to stdout or stderr. A server
/// `error_response` surfaces as a `ServerError` tag with both wire fields
/// recoverable via `lastError()`. A request that fails on the wire says
/// which phase it failed in, because that decides whether the server may
/// have acted on it:
/// - `error.RequestTooLarge`: the body exceeds the protocol's frame bound.
///   Nothing was written; the connection is still usable.
/// - `error.RequestNotSent`: writing the request failed. The server never
///   received the whole frame and cannot have acted on it.
/// - `error.ConnectionClosed`: the request was written and the reply was
///   lost — end of stream, a reset or a receive timeout. The server may
///   have acted on it.
/// After either of the last two the connection is gone; `deinit` it.
/// (air/v0.1/client-request-not-sent.org)
pub const Client = struct {
    allocator: Allocator,
    io: Io,
    stream: net.Stream,
    /// Set when a request returns a `ServerError` tag; cleared (and freed)
    /// at the start of the next request and in `deinit`. `code == 0` with a
    /// fixed message when the error_response body did not parse.
    last_error: ?ServerErrorInfo = null,
    /// Set by `setRequestMembers`; freed by `clearRequestMembers` and
    /// `deinit`.
    request_members: ?RequestMembers = null,

    /// Members every request this client encodes carries beside its own.
    const RequestMembers = struct {
        /// The members as std.json writes their struct, `{"cred":"…"}`.
        json: []u8,
        /// Their names, for the conflict check. Static: a struct's fields.
        names: []const []const u8,
    };

    /// The retained `{code, message}` of the server error the most recent
    /// request ended in, or null if it did not end in one.
    pub fn lastError(self: *const Client) ?ServerErrorInfo {
        return self.last_error;
    }

    /// Members added to the body of every request this client encodes,
    /// beside the request's own, until replaced or cleared. For what belongs
    /// to the connection rather than to one request — a credential a server
    /// built on `ever.protocol` reads from every request, say.
    ///
    /// `members` is a struct whose fields are the members, each encoded as
    /// std.json encodes it; it is copied, so its values need not outlive the
    /// call. A stock server ignores members it does not model. A member that
    /// names one of a request's own fields makes that request fail with
    /// `error.MemberConflict` before anything is written, so a member can
    /// never stand in for a `topic`, `key` or `value`. Bodies given to
    /// `request` are not touched: the caller writes those, member and all.
    /// (air/v0.1/client-request-members.org)
    pub fn setRequestMembers(self: *Client, members: anytype) !void {
        const json = try protocol.encodeBody(self.allocator, members);
        self.clearRequestMembers();
        self.request_members = .{ .json = json, .names = memberNames(@TypeOf(members)) };
    }

    /// Drop the members `setRequestMembers` set. Requests go back to
    /// carrying their own members alone.
    pub fn clearRequestMembers(self: *Client) void {
        if (self.request_members) |m| self.allocator.free(m.json);
        self.request_members = null;
    }

    /// Encode a stock request: its own members, then `call_members` (a
    /// `publishWith`'s), then the client's. A name given twice is refused
    /// here — at compile time where both sides are types, before anything
    /// is written where one side is the client's members — because a server
    /// whose decoder keeps the last of two duplicates would let a member
    /// stand in for one of the request's fields.
    fn encodeRequest(self: *Client, req: anytype, call_members: anytype) ![]u8 {
        const own = comptime memberNames(@TypeOf(req));
        const call = comptime memberNames(@TypeOf(call_members));
        comptime for (call) |name| for (own) |field| {
            if (std.mem.eql(u8, name, field))
                @compileError("member '" ++ name ++ "' is one of the request's own fields");
        };
        if (self.request_members) |m| for (m.names) |name| {
            for (own) |field| if (std.mem.eql(u8, name, field)) return error.MemberConflict;
            for (call) |field| if (std.mem.eql(u8, name, field)) return error.MemberConflict;
        };

        const body = try protocol.encodeBody(self.allocator, req);
        if (call.len == 0 and self.request_members == null) return body;
        defer self.allocator.free(body);

        const call_json = try protocol.encodeBody(self.allocator, call_members);
        defer self.allocator.free(call_json);
        const client_json: []const u8 = if (self.request_members) |m| m.json else "{}";
        return appendMembers(self.allocator, body, &.{ call_json, client_json });
    }

    /// Start a stock request: encode it with its members and write it.
    fn sendRequest(self: *Client, msg_type: protocol.MessageType, req: anytype, call_members: anytype) !void {
        // Before encoding, so a request refused there leaves no stale error.
        self.clearLastError();
        const body = try self.encodeRequest(req, call_members);
        defer self.allocator.free(body);
        try self.send(msg_type, body);
    }

    fn clearLastError(self: *Client) void {
        if (self.last_error) |e| {
            self.allocator.free(e.message);
            self.last_error = null;
        }
    }

    /// Write a request frame. Doubles as the start of a request: clears the
    /// previously retained server error.
    ///
    /// Every failure of the write is `error.RequestNotSent`, whatever the
    /// errno — EPIPE, ECONNRESET, a send timeout's EAGAIN or anything else.
    /// The guarantee does not depend on the cause: `writev` either accepts
    /// bytes or fails having accepted none, and `writeFrame` succeeds only
    /// once the frame's last byte is accepted, so a failed write is a frame
    /// the server never received whole, and a server acts on nothing less.
    /// This is not the read side's `ConnectionClosed`, which follows a write
    /// that succeeded, and so a request that may have been processed.
    fn send(self: *Client, msg_type: protocol.MessageType, body: []const u8) !void {
        self.clearLastError();
        // The server refuses a frame over the bound by ending the
        // connection, unanswered: refusing it here keeps the connection and
        // says what happened instead of racing a reset.
        if (body.len > protocol.MAX_MESSAGE_SIZE) return error.RequestTooLarge;
        protocol.writeFrame(self.fd(), msg_type, body) catch return error.RequestNotSent;
    }

    /// Parse an error_response frame body, retain `{code, message}` for
    /// `lastError`, and map the code onto `ServerError`. Prints nothing:
    /// the library's whole report is the error value and `lastError()`.
    /// (On out-of-memory the retained message is empty, never absent.)
    fn handleErrorResponse(self: *Client, body: []const u8) ServerError {
        const parsed = protocol.decodeBody(protocol.ErrorResponse, self.allocator, body) catch {
            self.last_error = .{ .code = 0, .message = self.allocator.dupe(u8, "server returned an error (could not parse details)") catch "" };
            return error.ServerError;
        };
        defer parsed.deinit();
        self.last_error = .{ .code = parsed.value.code, .message = self.allocator.dupe(u8, parsed.value.message) catch "" };
        return switch (parsed.value.code) {
            protocol.ErrorCode.bad_request => error.BadRequest,
            protocol.ErrorCode.not_found => error.NotFound,
            protocol.ErrorCode.conflict => error.Conflict,
            protocol.ErrorCode.too_large => error.TooLarge,
            protocol.ErrorCode.internal => error.Internal,
            else => error.ServerError,
        };
    }

    /// Connect to the Ever store at the given address and port.
    pub fn connect(allocator: Allocator, io: Io, address: []const u8, port: u16) !Client {
        const ip4 = try net.Ip4Address.parse(address, port);
        const ip_address: net.IpAddress = .{ .ip4 = ip4 };
        const stream = try ip_address.connect(io, .{ .mode = .stream });

        return .{
            .allocator = allocator,
            .io = io,
            .stream = stream,
        };
    }

    /// Close the connection to the store and free the retained error and
    /// the request members, if any.
    pub fn deinit(self: *Client) void {
        self.clearLastError();
        self.clearRequestMembers();
        self.stream.close(self.io);
    }

    /// Get the underlying fd for protocol operations.
    fn fd(self: *Client) std.posix.fd_t {
        return self.stream.socket.handle;
    }

    /// Send one request whose opcode and body the caller gives, and return
    /// the frame that answers it.
    ///
    /// For a server built on `ever.protocol` that defines requests of its
    /// own — whose bytes it takes from `protocol.embedder_request_first` ..
    /// `embedder_request_last`, which Ever never assigns — or for one of
    /// Ever's own opcodes with a body the caller encoded. The body is
    /// written byte for byte.
    ///
    /// Errors as every other method's: an `error_response` is a
    /// `ServerError` tag with its code and message in `lastError()` (a code
    /// Ever does not send is `error.ServerError`, its code retained), and a
    /// failed write, a lost reply and a body over the frame bound are
    /// `RequestNotSent`, `ConnectionClosed` and `RequestTooLarge`. Any other
    /// reply comes back as it came, whatever its type: the caller knows what
    /// its request expects, and the client does not.
    /// (air/v0.1/client-raw-request.org)
    pub fn request(self: *Client, msg_type: protocol.MessageType, body: []const u8) !Reply {
        try self.send(msg_type, body);
        const frame = (try protocol.readFrame(self.allocator, self.fd())) orelse
            return error.ConnectionClosed;
        if (frame.msg_type == .error_response) {
            defer self.allocator.free(frame.body);
            return self.handleErrorResponse(frame.body);
        }
        return .{ .msg_type = frame.msg_type, .body = frame.body, .allocator = self.allocator };
    }

    /// Publish an event to a topic. Returns the assigned offset.
    pub fn publish(self: *Client, topic_name: []const u8, key: ?[]const u8, value: []const u8) !u64 {
        return self.publishWith(topic_name, key, value, NoMembers{});
    }

    /// `publish`, with members of its own beside topic, key and value — for
    /// what belongs to one message, as a hint a server built on
    /// `ever.protocol` reads from it. `members` is a struct, as for
    /// `setRequestMembers`; a field named `topic`, `key` or `value` is a
    /// compile error, and one the client's members also name is
    /// `error.MemberConflict` before anything is written. A stock server
    /// ignores them: the event appended is the topic, key and value alone.
    /// (air/v0.1/client-request-members.org)
    pub fn publishWith(self: *Client, topic_name: []const u8, key: ?[]const u8, value: []const u8, members: anytype) !u64 {
        const req = protocol.PublishRequest{
            .topic = topic_name,
            .key = key,
            .value = value,
        };
        try self.sendRequest(.publish, req, members);

        const frame = (try protocol.readFrame(self.allocator, self.fd())) orelse
            return error.ConnectionClosed;
        defer self.allocator.free(frame.body);

        if (frame.msg_type == .error_response) return self.handleErrorResponse(frame.body);
        if (frame.msg_type != .publish_ok) return error.UnexpectedResponse;

        const parsed = try protocol.decodeBody(protocol.PublishResponse, self.allocator, frame.body);
        defer parsed.deinit();

        return parsed.value.offset;
    }

    /// Fetch a batch of events from a single topic.
    pub fn fetch(self: *Client, topic_name: []const u8, offset: u64, max_count: u32) !FetchResult {
        return self.doFetch(.{ .topic = topic_name, .offset = offset, .max_count = max_count });
    }

    /// Fetch events from all topics matching a pattern (trailing dot, *, or .).
    pub fn fetchPattern(self: *Client, pattern: []const u8, offset: u64, max_count: u32) !FetchResult {
        return self.doFetch(.{ .pattern = pattern, .offset = offset, .max_count = max_count });
    }

    /// Fetch with blocking — server holds until events arrive or timeout.
    pub fn fetchBlocking(self: *Client, topic_name: ?[]const u8, pattern: ?[]const u8, offset: u64, max_count: u32, block_ms: u32) !FetchResult {
        return self.doFetch(.{
            .topic = topic_name,
            .pattern = pattern,
            .offset = offset,
            .max_count = max_count,
            .block_ms = block_ms,
        });
    }

    /// Fetch events strictly *after* a global log offset — the resume
    /// cursor for "continue after what I just saw". Works for exact topics
    /// and patterns. `block_ms == 0` returns immediately; otherwise the
    /// server holds until events arrive or the timeout elapses.
    pub fn fetchAfter(self: *Client, topic_name: ?[]const u8, pattern: ?[]const u8, after_offset: u64, max_count: u32, block_ms: u32) !FetchResult {
        return self.doFetch(.{
            .topic = topic_name,
            .pattern = pattern,
            .after_offset = after_offset,
            .max_count = max_count,
            .block_ms = block_ms,
        });
    }

    fn doFetch(self: *Client, req: protocol.FetchRequest) !FetchResult {
        try self.sendRequest(.fetch, req, NoMembers{});

        const frame = (try protocol.readFrame(self.allocator, self.fd())) orelse
            return error.ConnectionClosed;
        defer self.allocator.free(frame.body);

        if (frame.msg_type == .error_response) return self.handleErrorResponse(frame.body);
        if (frame.msg_type != .fetch_ok) return error.UnexpectedResponse;

        const parsed = try protocol.decodeBody(protocol.FetchResponse, self.allocator, frame.body);
        defer parsed.deinit();

        var events = try self.allocator.alloc(Event, parsed.value.events.len);
        errdefer self.allocator.free(events);

        var initialized: usize = 0;
        errdefer {
            for (events[0..initialized]) |evt| {
                if (evt.key) |k| self.allocator.free(k);
                if (evt.topic) |t| self.allocator.free(t);
                self.allocator.free(evt.value);
            }
        }

        for (parsed.value.events, 0..) |evt, i| {
            const key_copy: ?[]const u8 = if (evt.key) |k| blk: {
                break :blk try self.allocator.dupe(u8, k);
            } else null;
            errdefer if (key_copy) |k| self.allocator.free(k);

            const topic_copy: ?[]const u8 = if (evt.topic) |t| blk: {
                break :blk try self.allocator.dupe(u8, t);
            } else null;
            errdefer if (topic_copy) |t| self.allocator.free(t);

            const val_copy = try self.allocator.dupe(u8, evt.value);

            events[i] = .{
                .offset = evt.offset,
                .timestamp = evt.timestamp,
                .key = key_copy,
                .value = val_copy,
                .topic = topic_copy,
            };
            initialized = i + 1;
        }

        return .{
            .events = events,
            .topic_events = parsed.value.topic_events,
            .scan_watermark = parsed.value.scan_watermark,
            .allocator = self.allocator,
        };
    }

    /// Create a topic on the server.
    pub fn createTopic(self: *Client, name: []const u8) !void {
        const req = protocol.TopicRequest{ .topic = name };
        try self.sendRequest(.create_topic, req, NoMembers{});

        const frame = (try protocol.readFrame(self.allocator, self.fd())) orelse
            return error.ConnectionClosed;
        defer self.allocator.free(frame.body);

        if (frame.msg_type == .error_response) return self.handleErrorResponse(frame.body);
        if (frame.msg_type != .create_topic_ok) return error.UnexpectedResponse;
    }

    /// Delete a topic on the server.
    pub fn deleteTopic(self: *Client, name: []const u8) !void {
        const req = protocol.TopicRequest{ .topic = name };
        try self.sendRequest(.delete_topic, req, NoMembers{});

        const frame = (try protocol.readFrame(self.allocator, self.fd())) orelse
            return error.ConnectionClosed;
        defer self.allocator.free(frame.body);

        if (frame.msg_type == .error_response) return self.handleErrorResponse(frame.body);
        if (frame.msg_type != .delete_topic_ok) return error.UnexpectedResponse;
    }

    /// Register a hook on the server.
    pub fn registerHook(self: *Client, pattern: []const u8, command: []const u8, cwd: []const u8) !u64 {
        return self.registerHookFull(pattern, command, cwd, false, null);
    }

    /// Register a hook with full options (once, env, name).
    pub fn registerHookFull(self: *Client, pattern: []const u8, command: []const u8, cwd: []const u8, once: bool, env: ?[]const []const u8) !u64 {
        return self.registerHookFullNamed(pattern, command, cwd, once, env, null);
    }

    /// Register a hook with full options including optional name.
    /// Uses server-default start cursor (= current tip).
    pub fn registerHookFullNamed(self: *Client, pattern: []const u8, command: []const u8, cwd: []const u8, once: bool, env: ?[]const []const u8, name: ?[]const u8) !u64 {
        return self.registerHookFullNamedCursor(pattern, command, cwd, once, env, name, null);
    }

    /// Register a hook with an explicit start cursor. `start_cursor == null`
    /// asks the server to resolve "current tip" atomically; `0` replays all
    /// history; any other value starts at that topic-local offset.
    pub fn registerHookFullNamedCursor(self: *Client, pattern: []const u8, command: []const u8, cwd: []const u8, once: bool, env: ?[]const []const u8, name: ?[]const u8, start_cursor: ?u64) !u64 {
        return self.sendRegisterHook(.{
            .pattern = pattern,
            .command = command,
            .cwd = cwd,
            .once = once,
            .env = env,
            .name = name,
            .start_cursor = start_cursor,
        });
    }

    /// Atomically create the exact topic `topic` AND register a hook on it
    /// in one server-side critical section — no event can be published to
    /// the topic before the hook is armed. Fails (registering nothing) if
    /// the topic already exists, including tombstoned names.
    pub fn registerHookCreateTopic(self: *Client, topic: []const u8, command: []const u8, cwd: []const u8, once: bool, env: ?[]const []const u8, name: ?[]const u8) !u64 {
        return self.sendRegisterHook(.{
            .pattern = topic,
            .command = command,
            .cwd = cwd,
            .once = once,
            .env = env,
            .name = name,
            .create_topic = true,
        });
    }

    fn sendRegisterHook(self: *Client, req: protocol.RegisterHookRequest) !u64 {
        try self.sendRequest(.register_hook, req, NoMembers{});

        const frame = (try protocol.readFrame(self.allocator, self.fd())) orelse
            return error.ConnectionClosed;
        defer self.allocator.free(frame.body);

        if (frame.msg_type == .error_response) return self.handleErrorResponse(frame.body);
        if (frame.msg_type != .register_hook_ok) return error.UnexpectedResponse;

        const parsed = try protocol.decodeBody(protocol.RegisterHookResponse, self.allocator, frame.body);
        defer parsed.deinit();
        return parsed.value.id;
    }

    /// Unregister a hook by ID on the server.
    pub fn removeHook(self: *Client, id: u64) !void {
        const req = protocol.UnregisterHookRequest{ .id = id };
        try self.sendRequest(.unregister_hook, req, NoMembers{});

        const frame = (try protocol.readFrame(self.allocator, self.fd())) orelse
            return error.ConnectionClosed;
        defer self.allocator.free(frame.body);

        if (frame.msg_type == .error_response) return self.handleErrorResponse(frame.body);
        if (frame.msg_type != .unregister_hook_ok) return error.UnexpectedResponse;
    }

    /// List all hooks on the server.
    pub fn listHooks(self: *Client) !ListHooksResult {
        try self.sendRequest(.list_hooks, NoMembers{}, NoMembers{});

        const frame = (try protocol.readFrame(self.allocator, self.fd())) orelse
            return error.ConnectionClosed;
        defer self.allocator.free(frame.body);

        if (frame.msg_type == .error_response) return self.handleErrorResponse(frame.body);
        if (frame.msg_type != .list_hooks_ok) return error.UnexpectedResponse;

        const parsed = try protocol.decodeBody(protocol.ListHooksResponse, self.allocator, frame.body);
        defer parsed.deinit();

        // Deep copy the hooks
        const hooks = try self.allocator.alloc(HookInfoOwned, parsed.value.hooks.len);
        errdefer self.allocator.free(hooks);

        var initialized: usize = 0;
        errdefer {
            for (hooks[0..initialized]) |h| h.deinit(self.allocator);
        }

        for (parsed.value.hooks, 0..) |h, i| {
            // Deep copy env if present
            const env_copy: ?[]const []const u8 = if (h.env) |env| blk: {
                const ec = try self.allocator.alloc([]const u8, env.len);
                var env_copied: usize = 0;
                errdefer {
                    for (ec[0..env_copied]) |e| self.allocator.free(e);
                    self.allocator.free(ec);
                }
                for (env, 0..) |item, j| {
                    ec[j] = try self.allocator.dupe(u8, item);
                    env_copied = j + 1;
                }
                break :blk ec;
            } else null;

            hooks[i] = .{
                .id = h.id,
                .name = if (h.name) |n| try self.allocator.dupe(u8, n) else null,
                .pattern = try self.allocator.dupe(u8, h.pattern),
                .command = try self.allocator.dupe(u8, h.command),
                .cwd = try self.allocator.dupe(u8, h.cwd),
                .cursor = h.cursor,
                .once = h.once,
                .env = env_copy,
                .fired_count = h.fired_count,
                .failure_count = h.failure_count,
                .last_exit_status = h.last_exit_status,
                .last_failed_offset = h.last_failed_offset,
                .pending = h.pending,
                .cursor_kind = try self.allocator.dupe(u8, h.cursor_kind),
            };
            initialized = i + 1;
        }

        return .{ .hooks = hooks, .allocator = self.allocator };
    }

    /// List all topics on the server.
    pub fn listTopics(self: *Client) ![][]const u8 {
        try self.sendRequest(.list_topics, NoMembers{}, NoMembers{});

        const frame = (try protocol.readFrame(self.allocator, self.fd())) orelse
            return error.ConnectionClosed;
        defer self.allocator.free(frame.body);

        if (frame.msg_type == .error_response) return self.handleErrorResponse(frame.body);
        if (frame.msg_type != .list_topics_ok) return error.UnexpectedResponse;

        const parsed = try protocol.decodeBody(protocol.ListTopicsResponse, self.allocator, frame.body);
        defer parsed.deinit();

        var result = try self.allocator.alloc([]const u8, parsed.value.topics.len);
        errdefer self.allocator.free(result);

        var initialized: usize = 0;
        errdefer {
            for (result[0..initialized]) |t| self.allocator.free(t);
        }

        for (parsed.value.topics, 0..) |t, i| {
            if (t.deleted) {
                // Append " (deleted)" marker to the name for display
                const name_len = t.name.len;
                const suffix = " (deleted)";
                const buf = try self.allocator.alloc(u8, name_len + suffix.len);
                @memcpy(buf[0..name_len], t.name);
                @memcpy(buf[name_len..], suffix);
                result[i] = buf;
            } else {
                result[i] = try self.allocator.dupe(u8, t.name);
            }
            initialized = i + 1;
        }

        return result;
    }

    /// Add a timer to the server.
    pub fn addTimer(self: *Client, name: []const u8, schedule_type: []const u8, schedule_value: []const u8, topic: []const u8, payload: []const u8, persistent: bool) !void {
        const req = protocol.AddTimerRequest{
            .name = name,
            .schedule_type = schedule_type,
            .schedule_value = schedule_value,
            .topic = topic,
            .payload = payload,
            .persistent = persistent,
        };
        try self.sendRequest(.add_timer, req, NoMembers{});

        const frame = (try protocol.readFrame(self.allocator, self.fd())) orelse
            return error.ConnectionClosed;
        defer self.allocator.free(frame.body);

        if (frame.msg_type == .error_response) return self.handleErrorResponse(frame.body);
        if (frame.msg_type != .add_timer_ok) return error.UnexpectedResponse;
    }

    /// Remove a timer from the server.
    pub fn removeTimer(self: *Client, name: []const u8) !void {
        const req = protocol.RemoveTimerRequest{ .name = name };
        try self.sendRequest(.remove_timer, req, NoMembers{});

        const frame = (try protocol.readFrame(self.allocator, self.fd())) orelse
            return error.ConnectionClosed;
        defer self.allocator.free(frame.body);

        if (frame.msg_type == .error_response) return self.handleErrorResponse(frame.body);
        if (frame.msg_type != .remove_timer_ok) return error.UnexpectedResponse;
    }

    /// List all timers on the server.
    pub fn listTimers(self: *Client) !ListTimersResult {
        try self.sendRequest(.list_timers, NoMembers{}, NoMembers{});

        const frame = (try protocol.readFrame(self.allocator, self.fd())) orelse
            return error.ConnectionClosed;
        defer self.allocator.free(frame.body);

        if (frame.msg_type == .error_response) return self.handleErrorResponse(frame.body);
        if (frame.msg_type != .list_timers_ok) return error.UnexpectedResponse;

        const parsed = try protocol.decodeBody(protocol.ListTimersResponse, self.allocator, frame.body);
        defer parsed.deinit();

        // Deep copy the timers
        const timers = try self.allocator.alloc(TimerInfo, parsed.value.timers.len);
        errdefer self.allocator.free(timers);

        var initialized: usize = 0;
        errdefer {
            for (timers[0..initialized]) |t| {
                self.allocator.free(t.name);
                self.allocator.free(t.schedule);
                self.allocator.free(t.topic);
                self.allocator.free(t.payload);
            }
        }

        for (parsed.value.timers, 0..) |t, i| {
            timers[i] = .{
                .name = try self.allocator.dupe(u8, t.name),
                .schedule = try self.allocator.dupe(u8, t.schedule),
                .topic = try self.allocator.dupe(u8, t.topic),
                .payload = try self.allocator.dupe(u8, t.payload),
                .last_fired_at = t.last_fired_at,
                .fire_count = t.fire_count,
                .persistent = t.persistent,
                .created_at = t.created_at,
            };
            initialized = i + 1;
        }

        return .{ .timers = timers, .allocator = self.allocator };
    }

    /// List running hook processes.
    pub fn hookPs(self: *Client) !HookPsResult {
        try self.sendRequest(.hook_ps, NoMembers{}, NoMembers{});

        const frame = (try protocol.readFrame(self.allocator, self.fd())) orelse
            return error.ConnectionClosed;
        defer self.allocator.free(frame.body);

        if (frame.msg_type == .error_response) return self.handleErrorResponse(frame.body);
        if (frame.msg_type != .hook_ps_ok) return error.UnexpectedResponse;

        const parsed = try protocol.decodeBody(protocol.HookPsResponse, self.allocator, frame.body);
        defer parsed.deinit();

        const procs = try self.allocator.alloc(HookProcessInfoOwned, parsed.value.processes.len);
        errdefer self.allocator.free(procs);

        var initialized: usize = 0;
        errdefer for (procs[0..initialized]) |p| p.deinit(self.allocator);

        for (parsed.value.processes, 0..) |p, i| {
            procs[i] = .{
                .hook_id = p.hook_id,
                .pid = p.pid,
                .pattern = try self.allocator.dupe(u8, p.pattern),
                .command = try self.allocator.dupe(u8, p.command),
                .start_time = p.start_time,
                .log_path = try self.allocator.dupe(u8, p.log_path),
            };
            initialized = i + 1;
        }

        return .{ .processes = procs, .allocator = self.allocator };
    }

    /// Get log output for a hook by ID (most recent execution).
    pub fn hookLogs(self: *Client, hook_id: u64) !HookLogsResult {
        const req = protocol.HookLogsRequest{ .hook_id = hook_id };
        try self.sendRequest(.hook_logs, req, NoMembers{});

        const frame = (try protocol.readFrame(self.allocator, self.fd())) orelse
            return error.ConnectionClosed;
        defer self.allocator.free(frame.body);

        if (frame.msg_type == .error_response) return self.handleErrorResponse(frame.body);
        if (frame.msg_type != .hook_logs_ok) return error.UnexpectedResponse;

        const parsed = try protocol.decodeBody(protocol.HookLogsResponse, self.allocator, frame.body);
        defer parsed.deinit();

        return .{
            .hook_id = parsed.value.hook_id,
            .log_path = try self.allocator.dupe(u8, parsed.value.log_path),
            .content = try self.allocator.dupe(u8, parsed.value.content),
            .allocator = self.allocator,
        };
    }

    /// Query live store statistics from the server. The returned status has
    /// `source = .server` and `lock_held = true` (true by construction: a
    /// server answered over the wire). Caller owns the result — call `deinit`.
    pub fn status(self: *Client) !StatusResult {
        try self.sendRequest(.status, NoMembers{}, NoMembers{});

        const frame = (try protocol.readFrame(self.allocator, self.fd())) orelse
            return error.ConnectionClosed;
        defer self.allocator.free(frame.body);

        if (frame.msg_type == .error_response) return self.handleErrorResponse(frame.body);
        if (frame.msg_type != .status_ok) return error.UnexpectedResponse;

        const parsed = try protocol.decodeBody(protocol.StatusResponse, self.allocator, frame.body);
        defer parsed.deinit();

        const data_dir = try self.allocator.dupe(u8, parsed.value.data_dir);
        errdefer self.allocator.free(data_dir);

        const topics = try self.allocator.alloc(status_mod.TopicInfo, parsed.value.topics.len);
        var topics_initialized: usize = 0;
        errdefer {
            for (topics[0..topics_initialized]) |t| self.allocator.free(t.name);
            self.allocator.free(topics);
        }
        for (parsed.value.topics) |t| {
            topics[topics_initialized] = .{
                .name = try self.allocator.dupe(u8, t.name),
                .events = t.events,
                .deleted = t.deleted,
            };
            topics_initialized += 1;
        }

        const hooks = try self.allocator.alloc(status_mod.HookInfo, parsed.value.hooks.len);
        var hooks_initialized: usize = 0;
        errdefer {
            for (hooks[0..hooks_initialized]) |h| {
                self.allocator.free(h.pattern);
                self.allocator.free(h.command);
            }
            self.allocator.free(hooks);
        }
        for (parsed.value.hooks) |h| {
            const pattern = try self.allocator.dupe(u8, h.pattern);
            errdefer self.allocator.free(pattern);
            const command = try self.allocator.dupe(u8, h.command);
            hooks[hooks_initialized] = .{
                .id = h.id,
                .pattern = pattern,
                .command = command,
                .cursor = h.cursor,
            };
            hooks_initialized += 1;
        }

        return .{
            .status = .{
                .data_dir = data_dir,
                .segments = parsed.value.segments,
                .total_bytes = parsed.value.total_bytes,
                .total_events = parsed.value.total_events,
                .topics = topics,
                .hooks = hooks,
                .lock_held = true,
                .source = .server,
                .uptime_ms = parsed.value.uptime_ms,
                .timer_count = parsed.value.timer_count,
            },
            .allocator = self.allocator,
        };
    }

    /// Get info about a specific timer.
    pub fn timerInfo(self: *Client, name: []const u8) !TimerInfo {
        const req = protocol.TimerInfoRequest{ .name = name };
        try self.sendRequest(.timer_info, req, NoMembers{});

        const frame = (try protocol.readFrame(self.allocator, self.fd())) orelse
            return error.ConnectionClosed;
        defer self.allocator.free(frame.body);

        if (frame.msg_type == .error_response) return self.handleErrorResponse(frame.body);
        if (frame.msg_type != .timer_info_ok) return error.UnexpectedResponse;

        const parsed = try protocol.decodeBody(protocol.TimerInfoResponse, self.allocator, frame.body);
        defer parsed.deinit();

        const t = parsed.value.timer;
        return .{
            .name = try self.allocator.dupe(u8, t.name),
            .schedule = try self.allocator.dupe(u8, t.schedule),
            .topic = try self.allocator.dupe(u8, t.topic),
            .payload = try self.allocator.dupe(u8, t.payload),
            .last_fired_at = t.last_fired_at,
            .fire_count = t.fire_count,
            .persistent = t.persistent,
            .created_at = t.created_at,
        };
    }
};

/// No members: the body of a request that has none (std.json writes `{}`
/// for it, where the literal `.{}` is a tuple and would be written `[]`), and
/// the members of a call that adds none.
const NoMembers = struct {};

/// The field names of a members (or request) struct, as a static slice.
///
/// Through `std.meta.fieldNames` rather than `@typeInfo(T).@"struct".fields`:
/// the type-info layout differs between Zig snapshots (0.18-dev has
/// `field_names` where the pinned one has `fields`), and Reverie builds this
/// file at 0.18-dev. `is_tuple` is the same in both.
fn memberNames(comptime T: type) []const []const u8 {
    return comptime blk: {
        switch (@typeInfo(T)) {
            .@"struct" => |info| if (info.is_tuple)
                @compileError("request members are a struct with named fields, not a tuple"),
            else => @compileError("request members are a struct, not " ++ @typeName(T)),
        }
        const fields = std.meta.fieldNames(T);
        var names: [fields.len][]const u8 = undefined;
        for (fields, 0..) |name, i| names[i] = name;
        const final = names;
        break :blk &final;
    };
}

/// `object` and each of `extras` are JSON objects as std.json writes a
/// struct — `{`, members, `}`, minified, so `{}` when empty. Returns
/// `object` with each extra's members appended before its closing brace.
fn appendMembers(allocator: Allocator, object: []const u8, extras: []const []const u8) ![]u8 {
    std.debug.assert(object.len >= 2 and object[0] == '{' and object[object.len - 1] == '}');
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    try out.appendSlice(allocator, object[0 .. object.len - 1]);
    var empty = object.len == 2;
    for (extras) |extra| {
        std.debug.assert(extra.len >= 2 and extra[0] == '{' and extra[extra.len - 1] == '}');
        const inner = extra[1 .. extra.len - 1];
        if (inner.len == 0) continue;
        if (!empty) try out.append(allocator, ',');
        try out.appendSlice(allocator, inner);
        empty = false;
    }
    try out.append(allocator, '}');
    return out.toOwnedSlice(allocator);
}

test "Client struct compiles" {
    _ = Client;
    _ = FetchResult;
    _ = Event;
}

// ── A scripted server ──────────────────────────────────────────────────────────
//
// A `Client` over one end of a unix `socketpair`, the test holding the other
// end. The client's reads find whatever the test queued on the peer before
// the request, so an exchange is scripted on one thread: queue the reply,
// make the call, then read the request the client wrote.

const testing = std.testing;

const TestPeer = struct {
    client: Client,
    fd: std.posix.fd_t,

    fn open() !TestPeer {
        var fds: [2]std.os.linux.fd_t = undefined;
        const rc = std.os.linux.socketpair(std.os.linux.AF.UNIX, std.os.linux.SOCK.STREAM | std.os.linux.SOCK.CLOEXEC, 0, &fds);
        if (std.os.linux.errno(rc) != .SUCCESS) return error.SocketPairFailed;
        // A client that waits for a reply the script never queued — a
        // regression that writes what it should have refused — fails with
        // ConnectionClosed in seconds instead of hanging the suite.
        const bound: std.posix.timeval = .{ .sec = 5, .usec = 0 };
        try std.posix.setsockopt(fds[0], std.posix.SOL.SOCKET, std.posix.SO.RCVTIMEO, std.mem.asBytes(&bound));
        return .{
            // A struct literal over a stream the caller connected, as an
            // embedder builds one over a unix socket. The address is never
            // read: a Client uses only the handle.
            .client = .{
                .allocator = testing.allocator,
                .io = testing.io,
                .stream = .{ .socket = .{ .handle = fds[0], .address = undefined } },
            },
            .fd = fds[1],
        };
    }

    /// Close the peer's end, if the test has not already.
    fn close(self: *TestPeer) void {
        if (self.fd >= 0) _ = std.os.linux.close(self.fd);
        self.fd = -1;
    }

    /// Queue a reply for the client's next read.
    fn queue(self: *TestPeer, msg_type: protocol.MessageType, body: []const u8) !void {
        try protocol.writeFrame(self.fd, msg_type, body);
    }

    /// Read the next request the client wrote. Caller frees `body`.
    fn received(self: *TestPeer) !protocol.Frame {
        return (try protocol.readFrame(testing.allocator, self.fd)) orelse error.TestUnexpectedResult;
    }

    /// True when nothing the client wrote is waiting to be read.
    fn nothingReceived(self: *TestPeer) bool {
        var byte: [1]u8 = undefined;
        const rc = std.os.linux.recvfrom(self.fd, &byte, 1, std.os.linux.MSG.DONTWAIT, null, null);
        return std.os.linux.errno(rc) == .AGAIN;
    }
};

/// A write to a closed peer raises SIGPIPE, which would end the test binary
/// instead of returning the error under test.
fn ignoreSigpipe() void {
    const ign = std.os.linux.Sigaction{
        .handler = .{ .handler = std.os.linux.SIG.IGN },
        .mask = std.os.linux.sigemptyset(),
        .flags = 0,
    };
    _ = std.os.linux.sigaction(.PIPE, &ign, null);
}

// ── Which phase a request failed in (air/v0.1/client-request-not-sent.org) ──

test "Client: a write to a gone peer is RequestNotSent" {
    ignoreSigpipe();
    var p = try TestPeer.open();
    defer p.client.deinit();
    p.close();

    try testing.expectError(error.RequestNotSent, p.client.publish("t", null, "x"));
    try testing.expect(p.client.lastError() == null);
}

test "Client: a reply lost after a whole write is ConnectionClosed" {
    var p = try TestPeer.open();
    defer p.client.deinit();
    defer p.close();

    // The peer stops talking but keeps reading: the request goes out whole,
    // and the reply is end of stream.
    if (std.os.linux.errno(std.os.linux.shutdown(p.fd, std.os.linux.SHUT.WR)) != .SUCCESS) return error.ShutdownFailed;
    try testing.expectError(error.ConnectionClosed, p.client.publish("t", null, "x"));

    // Which is why this tag cannot promise "not sent": the request arrived.
    const req = try p.received();
    defer testing.allocator.free(req.body);
    try testing.expectEqual(protocol.MessageType.publish, req.msg_type);
}

test "Client: a request over the frame bound is refused unwritten, and the connection kept" {
    var p = try TestPeer.open();
    defer p.client.deinit();
    defer p.close();

    // A value the bound admits, in a body the bound does not: the JSON around
    // it takes the body over.
    const value = try testing.allocator.alloc(u8, protocol.MAX_MESSAGE_SIZE);
    defer testing.allocator.free(value);
    @memset(value, 'v');
    try testing.expectError(error.RequestTooLarge, p.client.publish("t", null, value));
    try testing.expect(p.nothingReceived());

    // Nothing was written, so the connection still frames correctly.
    try p.queue(.publish_ok, "{\"offset\":7}");
    try testing.expectEqual(@as(u64, 7), try p.client.publish("t", null, "small"));
    const req = try p.received();
    defer testing.allocator.free(req.body);
    try testing.expectEqualStrings("{\"topic\":\"t\",\"key\":null,\"value\":\"small\"}", req.body);
}

test "Client: a send timeout ends the write as RequestNotSent" {
    var p = try TestPeer.open();
    defer p.client.deinit();
    defer p.close();

    // The peer never reads. The request is larger than both socket buffers,
    // so the write blocks; the timeout the caller set must end it.
    const timeout: std.posix.timeval = .{ .sec = 0, .usec = 200_000 };
    try std.posix.setsockopt(p.client.stream.socket.handle, std.posix.SOL.SOCKET, std.posix.SO.SNDTIMEO, std.mem.asBytes(&timeout));
    const value = try testing.allocator.alloc(u8, 4 * 1024 * 1024);
    defer testing.allocator.free(value);
    @memset(value, 'v');

    try testing.expectError(error.RequestNotSent, p.client.publish("t", null, value));
}

// ── A request whose opcode the server defines (air/v0.1/client-raw-request.org)

test "Client.request: a server-defined request's reply comes back as it came" {
    var p = try TestPeer.open();
    defer p.client.deinit();
    defer p.close();

    const grant: protocol.MessageType = @enumFromInt(protocol.embedder_request_first + 1);
    const granted: protocol.MessageType = @enumFromInt(protocol.embedder_response_first + 1);

    try p.queue(granted, "{\"token\":\"t-1\"}");
    const reply = try p.client.request(grant, "{\"cred\":\"c-0\"}");
    defer reply.deinit();
    try testing.expectEqual(granted, reply.msg_type);
    try testing.expectEqualStrings("{\"token\":\"t-1\"}", reply.body);

    // The opcode and the body went out exactly as given.
    const req = try p.received();
    defer testing.allocator.free(req.body);
    try testing.expectEqual(grant, req.msg_type);
    try testing.expectEqualStrings("{\"cred\":\"c-0\"}", req.body);

    // And the stream still frames: the same client asks again.
    try p.queue(granted, "{\"token\":\"t-2\"}");
    const again = try p.client.request(grant, "{}");
    defer again.deinit();
    try testing.expectEqualStrings("{\"token\":\"t-2\"}", again.body);
    const req2 = try p.received();
    testing.allocator.free(req2.body);
}

test "Client.request: an error_response is mapped as every method maps it" {
    var p = try TestPeer.open();
    defer p.client.deinit();
    defer p.close();

    const op: protocol.MessageType = @enumFromInt(protocol.embedder_request_first);

    // A code Ever never sends: the fallback tag, the code kept.
    try p.queue(.error_response, "{\"code\":429,\"message\":\"slow down\"}");
    try testing.expectError(error.ServerError, p.client.request(op, "{}"));
    try testing.expectEqual(@as(u16, 429), p.client.lastError().?.code);
    try testing.expectEqualStrings("slow down", p.client.lastError().?.message);

    // A code Ever does send: its own tag.
    try p.queue(.error_response, "{\"code\":409,\"message\":\"taken\"}");
    try testing.expectError(error.Conflict, p.client.request(op, "{}"));
    try testing.expectEqual(@as(u16, 409), p.client.lastError().?.code);

    // An answer that is not an error clears the retained one.
    try p.queue(@enumFromInt(protocol.embedder_response_first), "{}");
    const reply = try p.client.request(op, "{}");
    reply.deinit();
    try testing.expect(p.client.lastError() == null);

    for (0..3) |_| {
        const req = try p.received();
        testing.allocator.free(req.body);
    }
}

test "Client.request: a failed write and a lost reply wear the same tags as publish's" {
    ignoreSigpipe();
    const op: protocol.MessageType = @enumFromInt(protocol.embedder_request_first);
    {
        var p = try TestPeer.open();
        defer p.client.deinit();
        defer p.close();
        if (std.os.linux.errno(std.os.linux.shutdown(p.fd, std.os.linux.SHUT.WR)) != .SUCCESS) return error.ShutdownFailed;
        try testing.expectError(error.ConnectionClosed, p.client.request(op, "{}"));
    }
    {
        var p = try TestPeer.open();
        defer p.client.deinit();
        p.close();
        try testing.expectError(error.RequestNotSent, p.client.request(op, "{}"));
    }
}

// ── Members a caller adds (air/v0.1/client-request-members.org) ────────────

test "Client: request members ride every request the client encodes, until cleared" {
    var p = try TestPeer.open();
    defer p.client.deinit();
    defer p.close();

    try p.client.setRequestMembers(.{ .cred = @as([]const u8, "c-1") });

    try p.queue(.publish_ok, "{\"offset\":1}");
    _ = try p.client.publish("t", null, "v");
    try p.queue(.fetch_ok, "{\"events\":[]}");
    var fetched = try p.client.fetch("t", 0, 10);
    fetched.deinit();
    try p.queue(.create_topic_ok, "{}");
    try p.client.createTopic("t2");
    try p.queue(.list_topics_ok, "{\"topics\":[]}");
    const topics = try p.client.listTopics();
    testing.allocator.free(topics);

    // Beside each request's own members, in std.json's order, then the
    // client's: the bodies are exact, so nothing else moved.
    const expected = [_][]const u8{
        "{\"topic\":\"t\",\"key\":null,\"value\":\"v\",\"cred\":\"c-1\"}",
        "{\"topic\":\"t\",\"pattern\":null,\"offset\":0,\"after_offset\":null,\"max_count\":10,\"block_ms\":0,\"cred\":\"c-1\"}",
        "{\"topic\":\"t2\",\"cred\":\"c-1\"}",
        "{\"cred\":\"c-1\"}",
    };
    for (expected) |body| {
        const req = try p.received();
        defer testing.allocator.free(req.body);
        try testing.expectEqualStrings(body, req.body);
    }

    // Cleared, a request is byte for byte what it was before any were set.
    p.client.clearRequestMembers();
    try p.queue(.publish_ok, "{\"offset\":2}");
    _ = try p.client.publish("t", null, "v");
    try p.queue(.list_topics_ok, "{\"topics\":[]}");
    testing.allocator.free(try p.client.listTopics());
    const plain = try p.received();
    defer testing.allocator.free(plain.body);
    try testing.expectEqualStrings("{\"topic\":\"t\",\"key\":null,\"value\":\"v\"}", plain.body);
    const plain_list = try p.received();
    defer testing.allocator.free(plain_list.body);
    try testing.expectEqualStrings("{}", plain_list.body);
}

test "Client: setRequestMembers copies, and replaces what it set before" {
    var p = try TestPeer.open();
    defer p.client.deinit();
    defer p.close();

    // The caller's buffer is gone by the time the request is encoded.
    const token = try testing.allocator.dupe(u8, "c-old");
    try p.client.setRequestMembers(.{ .cred = token });
    testing.allocator.free(token);
    try p.client.setRequestMembers(.{ .cred = @as([]const u8, "c-new") });

    try p.queue(.list_topics_ok, "{\"topics\":[]}");
    testing.allocator.free(try p.client.listTopics());
    const req = try p.received();
    defer testing.allocator.free(req.body);
    try testing.expectEqualStrings("{\"cred\":\"c-new\"}", req.body);
}

test "Client.publishWith: its members and the client's ride one publish, and only that one" {
    var p = try TestPeer.open();
    defer p.client.deinit();
    defer p.close();

    try p.client.setRequestMembers(.{ .cred = @as([]const u8, "c") });
    try p.queue(.publish_ok, "{\"offset\":5}");
    try testing.expectEqual(@as(u64, 5), try p.client.publishWith("t", "k", "v", .{
        .ext_enqueue = true,
        .hints = .{ .after = @as(u32, 3) },
    }));
    try p.queue(.publish_ok, "{\"offset\":6}");
    _ = try p.client.publish("t", "k", "v");

    const with = try p.received();
    defer testing.allocator.free(with.body);
    try testing.expectEqualStrings("{\"topic\":\"t\",\"key\":\"k\",\"value\":\"v\",\"ext_enqueue\":true,\"hints\":{\"after\":3},\"cred\":\"c\"}", with.body);
    const without = try p.received();
    defer testing.allocator.free(without.body);
    try testing.expectEqualStrings("{\"topic\":\"t\",\"key\":\"k\",\"value\":\"v\",\"cred\":\"c\"}", without.body);
}

test "Client: a member that names a request's own field is refused unwritten" {
    var p = try TestPeer.open();
    defer p.client.deinit();
    defer p.close();

    // A client member named like a field of publish and of fetch: neither
    // is written, so neither can be redirected by it.
    try p.client.setRequestMembers(.{ .topic = @as([]const u8, "elsewhere") });
    try testing.expectError(error.MemberConflict, p.client.publish("t", null, "v"));
    try testing.expectError(error.MemberConflict, p.client.fetch("t", 0, 1));
    try testing.expect(p.nothingReceived());
    try testing.expect(p.client.lastError() == null);

    // A request without that field carries it: the conflict is per request.
    try p.queue(.list_topics_ok, "{\"topics\":[]}");
    testing.allocator.free(try p.client.listTopics());
    const listed = try p.received();
    defer testing.allocator.free(listed.body);
    try testing.expectEqualStrings("{\"topic\":\"elsewhere\"}", listed.body);

    // A publishWith member the client's members also name.
    try p.client.setRequestMembers(.{ .cred = @as([]const u8, "c") });
    try testing.expectError(error.MemberConflict, p.client.publishWith("t", null, "v", .{ .cred = @as([]const u8, "other") }));
    try testing.expect(p.nothingReceived());
}

test "Client: request members are not added to a body given to request" {
    var p = try TestPeer.open();
    defer p.client.deinit();
    defer p.close();

    try p.client.setRequestMembers(.{ .cred = @as([]const u8, "c") });
    try p.queue(@enumFromInt(protocol.embedder_response_first), "{}");
    const reply = try p.client.request(@enumFromInt(protocol.embedder_request_first), "{\"x\":1}");
    reply.deinit();
    const req = try p.received();
    defer testing.allocator.free(req.body);
    try testing.expectEqualStrings("{\"x\":1}", req.body);
}
