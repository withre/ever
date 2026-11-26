//! Hook table — persistent storage for server-side hooks.
//!
//! Hooks are stored in hooks.json in the data directory.
//! Each hook has a pattern, command, cwd, and cursor tracking
//! the last processed offset.

const std = @import("std");
const Allocator = std.mem.Allocator;
const topic_mod = @import("topic.zig");
const TopicManager = topic_mod.TopicManager;
const store = @import("store.zig");

pub const Hook = struct {
    id: u64,
    name: ?[]const u8 = null,
    pattern: []const u8,
    command: []const u8,
    cwd: []const u8,
    /// Position from which the hook daemon will deliver the next event.
    /// The interpretation is **polymorphic in the pattern shape** and is
    /// stable for the life of the hook (pattern is immutable):
    ///
    /// - *Exact topic* (no `*`, no trailing `.`): topic-local skip count
    ///   passed to `TopicManager.fetch` as `start`. The daemon advances it
    ///   by `+1` per delivered event.
    /// - *Prefix or wildcard*: global log offset passed to
    ///   `TopicManager.fetchPatternByOffset` as `start_offset`. The daemon
    ///   advances it to `event.offset + 1` per delivered event.
    ///
    /// See `HookDaemon.processHook` for the dispatch and
    /// `air/v0.1/hook-registration-cursor.org` for the rationale (B1 fix,
    /// round 2).
    cursor: u64,
    created_at: i64,
    once: bool = false,
    env: ?[]const []const u8 = null,
    /// Delivery attempts that consumed an event (cursor advanced).
    /// Incremented at spawn time — on spawn success *and* spawn failure —
    /// matching the cursor-advance semantics.
    fired_count: u64 = 0,
    /// Subset of `fired_count` that failed: spawn failure, nonzero exit,
    /// or death by signal.
    failure_count: u64 = 0,
    /// Status of the most recently reaped child: exit code if it exited
    /// (0 = success), `128 + signum` (shell convention) if signal-killed.
    /// Null until the first child is reaped; unchanged by spawn failures
    /// (which produce no child).
    last_exit_status: ?u8 = null,
    /// Global log offset of the event whose delivery most recently failed
    /// (any failure class). Null if no failure yet.
    last_failed_offset: ?u64 = null,
};

/// JSON-serializable hook for persistence.
const HookJson = struct {
    id: u64,
    name: ?[]const u8 = null,
    pattern: []const u8,
    command: []const u8,
    cwd: []const u8,
    cursor: u64,
    created_at: i64,
    once: bool = false,
    env: ?[]const []const u8 = null,
    // Execution counters (hook-failure-visibility). Defaults keep old-format
    // hooks.json files loading cleanly.
    fired_count: u64 = 0,
    failure_count: u64 = 0,
    last_exit_status: ?u8 = null,
    last_failed_offset: ?u64 = null,
};

const HookFileJson = struct {
    hooks: []const HookJson,
    next_id: u64,
};

/// Legacy format where command was stored as an array of words.
const HookJsonLegacy = struct {
    id: u64,
    name: ?[]const u8 = null,
    pattern: []const u8,
    command: []const []const u8,
    cwd: []const u8,
    cursor: u64,
    created_at: i64,
    once: bool = false,
    env: ?[]const []const u8 = null,
};

const HookFileLegacy = struct {
    hooks: []const HookJsonLegacy,
    next_id: u64,
};

/// Thread-safe registry of hooks. Persists to hooks.json in the data directory.
pub const HookTable = struct {
    allocator: Allocator,
    hooks: std.ArrayList(Hook),
    next_id: u64,
    data_dir: []const u8,
    mutex: std.atomic.Mutex,
    /// Set by `updateCursor`, cleared by `flushCursors`. Batches a tick's
    /// cursor advances into one hooks.json write instead of one per hook.
    cursors_dirty: bool = false,
    /// Test-only: hooks.json writes performed. The acceptance criterion for
    /// `air/v0.1/hook-scan-cursor-and-lag.org` P3 is a write *count*, and
    /// mtime cannot express it — two writes in one millisecond are
    /// indistinguishable.
    test_save_count: if (@import("builtin").is_test) u64 else void =
        if (@import("builtin").is_test) 0 else {},

    pub fn init(allocator: Allocator, data_dir: []const u8) !HookTable {
        var table = HookTable{
            .allocator = allocator,
            .hooks = .empty,
            .next_id = 1,
            .data_dir = try allocator.dupe(u8, data_dir),
            .mutex = .unlocked,
        };
        try table.load();
        return table;
    }

    pub fn deinit(self: *HookTable) void {
        for (self.hooks.items) |hook| {
            self.freeHook(hook);
        }
        self.hooks.deinit(self.allocator);
        self.allocator.free(self.data_dir);
    }

    fn lock(self: *HookTable) void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
    }

    fn freeHook(self: *HookTable, hook: Hook) void {
        freeHookCopy(self.allocator, hook);
    }

    /// Add a hook. Returns the assigned ID. Initial cursor is 0 (replay history).
    /// Prefer `addFull` or `addWithCursor` in production code.
    pub fn add(self: *HookTable, pattern: []const u8, command: []const u8, cwd: []const u8) !u64 {
        return self.addWithCursor(pattern, command, cwd, false, null, null, 0);
    }

    /// Add a hook with full options. Initial cursor is 0 (replay all history).
    /// This preserves the legacy signature; new call-sites should use
    /// `addWithCursor` and pass an explicit starting cursor (e.g. the current
    /// tip from `TopicManager.tipForPatternLocked`).
    pub fn addFull(self: *HookTable, pattern: []const u8, command: []const u8, cwd: []const u8, once: bool, env: ?[]const []const u8, name: ?[]const u8) !u64 {
        return self.addWithCursor(pattern, command, cwd, once, env, name, 0);
    }

    /// Add a hook with an explicit starting cursor. The cursor is a topic-local
    /// skip count (same semantics as `TopicManager.fetch(... start = cursor)`).
    /// Pass `0` to replay all history; pass the result of
    /// `TopicManager.tipForPatternLocked` to observe only future events.
    pub fn addWithCursor(self: *HookTable, pattern: []const u8, command: []const u8, cwd: []const u8, once: bool, env: ?[]const []const u8, name: ?[]const u8, initial_cursor: u64) !u64 {
        self.lock();
        defer self.mutex.unlock();

        const id = self.next_id;
        self.next_id += 1;

        // Deep copy all fields
        const pattern_copy = try self.allocator.dupe(u8, pattern);
        errdefer self.allocator.free(pattern_copy);

        const cmd_copy = try self.allocator.dupe(u8, command);
        errdefer self.allocator.free(cmd_copy);

        const cwd_copy = try self.allocator.dupe(u8, cwd);
        errdefer self.allocator.free(cwd_copy);

        // Deep copy or auto-generate name
        const name_copy: ?[]const u8 = if (name) |n|
            try self.allocator.dupe(u8, n)
        else
            try std.fmt.allocPrint(self.allocator, "{s}-{d}", .{ pattern, id });
        errdefer if (name_copy) |nc| self.allocator.free(nc);

        // Deep copy env if present
        const env_copy: ?[]const []const u8 = if (env) |e| blk: {
            const ec = try self.allocator.alloc([]const u8, e.len);
            var env_copied: usize = 0;
            errdefer {
                for (ec[0..env_copied]) |ev| self.allocator.free(ev);
                self.allocator.free(ec);
            }
            for (e, 0..) |item, j| {
                ec[j] = try self.allocator.dupe(u8, item);
                env_copied = j + 1;
            }
            break :blk ec;
        } else null;

        try self.hooks.append(self.allocator, .{
            .id = id,
            .name = name_copy,
            .pattern = pattern_copy,
            .command = cmd_copy,
            .cwd = cwd_copy,
            .cursor = initial_cursor,
            .created_at = getMilliTimestamp(),
            .once = once,
            .env = env_copy,
        });

        try self.saveLocked();
        return id;
    }

    /// Remove a hook by ID.
    pub fn remove(self: *HookTable, id: u64) !void {
        self.lock();
        defer self.mutex.unlock();

        for (self.hooks.items, 0..) |hook, i| {
            if (hook.id == id) {
                self.freeHook(hook);
                _ = self.hooks.swapRemove(i);
                try self.saveLocked();
                return;
            }
        }
        return error.NotFound;
    }

    /// Remove a hook by name. Scans all hooks for a matching name.
    pub fn removeByName(self: *HookTable, name: []const u8) !void {
        self.lock();
        defer self.mutex.unlock();

        for (self.hooks.items, 0..) |hook, i| {
            if (hook.name) |hook_name| {
                if (std.mem.eql(u8, hook_name, name)) {
                    self.freeHook(hook);
                    _ = self.hooks.swapRemove(i);
                    try self.saveLocked();
                    return;
                }
            }
        }
        return error.NotFound;
    }

    /// Find hook ID by name. Returns null if not found.
    pub fn findIdByName(self: *HookTable, name: []const u8) ?u64 {
        self.lock();
        defer self.mutex.unlock();

        for (self.hooks.items) |hook| {
            if (hook.name) |hook_name| {
                if (std.mem.eql(u8, hook_name, name)) return hook.id;
            }
        }
        return null;
    }

    /// True when a hook with this ID is currently registered.
    /// Safe for cross-thread use.
    pub fn contains(self: *HookTable, id: u64) bool {
        self.lock();
        defer self.mutex.unlock();
        for (self.hooks.items) |hook| {
            if (hook.id == id) return true;
        }
        return false;
    }

    /// Return the number of registered hooks. Safe for cross-thread display.
    pub fn count(self: *HookTable) usize {
        self.lock();
        defer self.mutex.unlock();
        return self.hooks.items.len;
    }

    /// Update a hook's cursor. Called by the daemon after processing events.
    ///
    /// **Does not save.** A scan watermark advances a pattern hook's cursor on
    /// *every* tick, matched or not, so saving here would rewrite the whole
    /// table once per hook per tick — 78 hooks at 2 Hz is 156 full-table
    /// rewrites a second on an idle store, which trades a CPU bug for an I/O
    /// one (`air/v0.1/hook-scan-cursor-and-lag.org` P3). The caller sets
    /// `cursors_dirty` and flushes once per tick via `flushCursors`.
    ///
    /// A non-advancing update is dropped entirely: it is both a wasted write
    /// and a monotonicity guard, since a cursor must never move backwards.
    pub fn updateCursor(self: *HookTable, id: u64, new_cursor: u64) void {
        self.lock();
        defer self.mutex.unlock();
        for (self.hooks.items) |*hook| {
            if (hook.id == id) {
                if (new_cursor <= hook.cursor) return;
                hook.cursor = new_cursor;
                self.cursors_dirty = true;
                return;
            }
        }
    }

    /// Persist cursors if any advanced since the last flush. One write per
    /// tick regardless of how many hooks moved; a no-op when none did, which
    /// is what keeps an idle store's hooks.json untouched.
    pub fn flushCursors(self: *HookTable) void {
        self.lock();
        defer self.mutex.unlock();
        if (!self.cursors_dirty) return;
        self.cursors_dirty = false;
        self.saveLocked() catch {};
    }

    /// Advance a hook's cursor and record the delivery attempt in one
    /// persisted write. `spawn_failed` marks a spawn-time failure (fork/pipe/
    /// log-file setup) — the event is still consumed, but it counts as a
    /// failure attributed to `event_offset` (global log offset).
    /// Folds counter updates into the existing per-delivery save so the hot
    /// path gains no extra hooks.json write.
    pub fn recordDelivery(self: *HookTable, id: u64, new_cursor: u64, spawn_failed: bool, event_offset: u64) void {
        self.lock();
        defer self.mutex.unlock();
        for (self.hooks.items) |*hook| {
            if (hook.id == id) {
                hook.cursor = new_cursor;
                hook.fired_count += 1;
                if (spawn_failed) {
                    hook.failure_count += 1;
                    hook.last_failed_offset = event_offset;
                }
                self.saveLocked() catch {};
                return;
            }
        }
    }

    /// Record a reaped child's exit for a hook. `exit_status` is the decoded
    /// status: exit code if the child exited, `128 + signum` if signal-killed.
    /// `offset` is the global log offset of the triggering event. Nonzero
    /// status counts as a failure and always saves; a clean exit only saves
    /// when `last_exit_status` actually changes (persist-on-change).
    pub fn recordExit(self: *HookTable, id: u64, exit_status: u8, offset: u64) void {
        self.lock();
        defer self.mutex.unlock();
        for (self.hooks.items) |*hook| {
            if (hook.id == id) {
                if (exit_status != 0) {
                    hook.last_exit_status = exit_status;
                    hook.failure_count += 1;
                    hook.last_failed_offset = offset;
                    self.saveLocked() catch {};
                } else if (hook.last_exit_status == null or hook.last_exit_status.? != 0) {
                    hook.last_exit_status = 0;
                    self.saveLocked() catch {};
                }
                return;
            }
        }
    }

    /// Get a deep-copied snapshot of hooks for the daemon.
    /// Caller owns the returned slice and all string data within it.
    /// Free with `freeHookSnapshot`.
    pub fn snapshot(self: *HookTable, allocator: Allocator) ![]Hook {
        self.lock();
        defer self.mutex.unlock();
        const result = try allocator.alloc(Hook, self.hooks.items.len);
        var initialized: usize = 0;
        errdefer {
            for (result[0..initialized]) |h| freeHookCopy(allocator, h);
            allocator.free(result);
        }
        for (self.hooks.items, 0..) |hook, i| {
            result[i] = try deepCopyHook(allocator, hook);
            initialized = i + 1;
        }
        return result;
    }

    // ── Persistence ─────────────────────────────────────────────────────

    fn hooksFilePath(self: *HookTable) ![]u8 {
        return std.fmt.allocPrint(self.allocator, "{s}/hooks.json", .{self.data_dir});
    }

    fn hooksTmpPath(self: *HookTable) ![]u8 {
        return std.fmt.allocPrint(self.allocator, "{s}/hooks.json.tmp", .{self.data_dir});
    }

    fn load(self: *HookTable) !void {
        const path = try self.hooksFilePath();
        defer self.allocator.free(path);

        const path_z = try self.allocator.allocSentinel(u8, path.len, 0);
        defer self.allocator.free(path_z);
        @memcpy(path_z[0..path.len], path);

        // Try to read the file
        const fd_rc = std.os.linux.open(path_z.ptr, .{ .ACCMODE = .RDONLY }, 0);
        const fd_i: isize = @bitCast(fd_rc);
        if (fd_i < 0) return; // File doesn't exist, start fresh

        const fd: std.posix.fd_t = @intCast(fd_rc);
        defer _ = std.os.linux.close(fd);

        // Read up to 1MB
        const buf = try self.allocator.alloc(u8, 1024 * 1024);
        defer self.allocator.free(buf);

        var total: usize = 0;
        while (total < buf.len) {
            const rc = std.os.linux.read(fd, buf[total..].ptr, buf[total..].len);
            const n: isize = @bitCast(rc);
            if (n <= 0) break;
            total += @intCast(n);
        }

        if (total == 0) return;

        // Try new format first (command as string)
        if (std.json.parseFromSlice(HookFileJson, self.allocator, buf[0..total], .{
            .allocate = .alloc_always,
            .ignore_unknown_fields = true,
        })) |parsed| {
            defer parsed.deinit();
            self.next_id = parsed.value.next_id;
            for (parsed.value.hooks) |h| {
                try self.loadHook(h.id, h.pattern, h.command, h.cwd, h.cursor, h.created_at, h.once, h.env, h.name, .{
                    .fired_count = h.fired_count,
                    .failure_count = h.failure_count,
                    .last_exit_status = h.last_exit_status,
                    .last_failed_offset = h.last_failed_offset,
                });
            }
            return;
        } else |_| {}

        // Fall back to legacy format (command as array of words) — join with spaces
        const legacy = std.json.parseFromSlice(HookFileLegacy, self.allocator, buf[0..total], .{
            .allocate = .alloc_always,
            .ignore_unknown_fields = true,
        }) catch return;
        defer legacy.deinit();

        self.next_id = legacy.value.next_id;
        for (legacy.value.hooks) |h| {
            // Join command array into single string
            var cmd_str: std.ArrayList(u8) = .empty;
            defer cmd_str.deinit(self.allocator);
            for (h.command, 0..) |arg, j| {
                if (j > 0) try cmd_str.append(self.allocator, ' ');
                try cmd_str.appendSlice(self.allocator, arg);
            }
            try self.loadHook(h.id, h.pattern, cmd_str.items, h.cwd, h.cursor, h.created_at, h.once, h.env, h.name, .{});
        }
    }

    /// Execution counters restored from persistence (hook-failure-visibility).
    const LoadedCounters = struct {
        fired_count: u64 = 0,
        failure_count: u64 = 0,
        last_exit_status: ?u8 = null,
        last_failed_offset: ?u64 = null,
    };

    fn loadHook(self: *HookTable, id: u64, pattern: []const u8, command: []const u8, cwd: []const u8, cursor: u64, created_at: i64, once: bool, env: ?[]const []const u8, name: ?[]const u8, counters: LoadedCounters) !void {
        const name_copy: ?[]const u8 = if (name) |n| try self.allocator.dupe(u8, n) else null;
        errdefer if (name_copy) |nc| self.allocator.free(nc);

        const pattern_copy = try self.allocator.dupe(u8, pattern);
        errdefer self.allocator.free(pattern_copy);

        const cmd_copy = try self.allocator.dupe(u8, command);
        errdefer self.allocator.free(cmd_copy);

        const cwd_copy = try self.allocator.dupe(u8, cwd);
        errdefer self.allocator.free(cwd_copy);

        // Deep copy env if present
        const env_copy: ?[]const []const u8 = if (env) |e| blk: {
            const ec = try self.allocator.alloc([]const u8, e.len);
            var env_copied: usize = 0;
            errdefer {
                for (ec[0..env_copied]) |ev| self.allocator.free(ev);
                self.allocator.free(ec);
            }
            for (e, 0..) |item, j| {
                ec[j] = try self.allocator.dupe(u8, item);
                env_copied = j + 1;
            }
            break :blk ec;
        } else null;

        try self.hooks.append(self.allocator, .{
            .id = id,
            .name = name_copy,
            .pattern = pattern_copy,
            .command = cmd_copy,
            .cwd = cwd_copy,
            .cursor = cursor,
            .created_at = created_at,
            .once = once,
            .env = env_copy,
            .fired_count = counters.fired_count,
            .failure_count = counters.failure_count,
            .last_exit_status = counters.last_exit_status,
            .last_failed_offset = counters.last_failed_offset,
        });
    }

    /// Save hooks to disk atomically. Must be called with lock held.
    fn saveLocked(self: *HookTable) !void {
        if (@import("builtin").is_test) self.test_save_count += 1;
        // Build JSON data
        const hook_jsons = try self.allocator.alloc(HookJson, self.hooks.items.len);
        defer self.allocator.free(hook_jsons);

        for (self.hooks.items, 0..) |hook, i| {
            hook_jsons[i] = .{
                .id = hook.id,
                .name = hook.name,
                .pattern = hook.pattern,
                .command = hook.command,
                .cwd = hook.cwd,
                .cursor = hook.cursor,
                .created_at = hook.created_at,
                .once = hook.once,
                .env = hook.env,
                .fired_count = hook.fired_count,
                .failure_count = hook.failure_count,
                .last_exit_status = hook.last_exit_status,
                .last_failed_offset = hook.last_failed_offset,
            };
        }

        const file_json = HookFileJson{
            .hooks = hook_jsons,
            .next_id = self.next_id,
        };

        const json_bytes = try std.json.Stringify.valueAlloc(self.allocator, file_json, .{});
        defer self.allocator.free(json_bytes);

        // Write to temp file, then rename
        const tmp_path = try self.hooksTmpPath();
        defer self.allocator.free(tmp_path);
        const final_path = try self.hooksFilePath();
        defer self.allocator.free(final_path);

        const tmp_z = try self.allocator.allocSentinel(u8, tmp_path.len, 0);
        defer self.allocator.free(tmp_z);
        @memcpy(tmp_z[0..tmp_path.len], tmp_path);

        const final_z = try self.allocator.allocSentinel(u8, final_path.len, 0);
        defer self.allocator.free(final_z);
        @memcpy(final_z[0..final_path.len], final_path);

        // Write temp file
        const fd_rc = std.os.linux.open(tmp_z.ptr, .{ .ACCMODE = .WRONLY, .CREAT = true, .TRUNC = true }, 0o644);
        const fd_i: isize = @bitCast(fd_rc);
        if (fd_i < 0) return error.Unexpected;
        const fd: std.posix.fd_t = @intCast(fd_rc);

        var written: usize = 0;
        while (written < json_bytes.len) {
            const rc = std.os.linux.write(fd, json_bytes[written..].ptr, json_bytes[written..].len);
            const n: isize = @bitCast(rc);
            if (n <= 0) {
                _ = std.os.linux.close(fd);
                return error.Unexpected;
            }
            written += @intCast(n);
        }
        _ = std.os.linux.close(fd);

        // Atomic rename
        const rc = std.os.linux.rename(tmp_z.ptr, final_z.ptr);
        const rc_i: isize = @bitCast(rc);
        if (rc_i < 0) return error.Unexpected;
    }
};

/// Free a snapshot returned by `HookTable.snapshot`. Frees all deep-copied
/// string data and the slice itself.
pub fn freeHookSnapshot(allocator: Allocator, hooks: []Hook) void {
    for (hooks) |hook| freeHookCopy(allocator, hook);
    allocator.free(hooks);
}

fn deepCopyHook(allocator: Allocator, hook: Hook) !Hook {
    const name_copy: ?[]const u8 = if (hook.name) |n| try allocator.dupe(u8, n) else null;
    errdefer if (name_copy) |n| allocator.free(n);

    const pattern = try allocator.dupe(u8, hook.pattern);
    errdefer allocator.free(pattern);

    const cmd = try allocator.dupe(u8, hook.command);
    errdefer allocator.free(cmd);

    const cwd = try allocator.dupe(u8, hook.cwd);
    errdefer allocator.free(cwd);

    const env_copy: ?[]const []const u8 = if (hook.env) |e| blk: {
        const ec = try allocator.alloc([]const u8, e.len);
        var env_copied: usize = 0;
        errdefer {
            for (ec[0..env_copied]) |ev| allocator.free(ev);
            allocator.free(ec);
        }
        for (e, 0..) |item, j| {
            ec[j] = try allocator.dupe(u8, item);
            env_copied = j + 1;
        }
        break :blk ec;
    } else null;

    return .{
        .id = hook.id,
        .name = name_copy,
        .pattern = pattern,
        .command = cmd,
        .cwd = cwd,
        .cursor = hook.cursor,
        .created_at = hook.created_at,
        .once = hook.once,
        .env = env_copy,
        .fired_count = hook.fired_count,
        .failure_count = hook.failure_count,
        .last_exit_status = hook.last_exit_status,
        .last_failed_offset = hook.last_failed_offset,
    };
}

fn freeHookCopy(allocator: Allocator, hook: Hook) void {
    if (hook.name) |n| allocator.free(n);
    allocator.free(hook.pattern);
    allocator.free(hook.command);
    allocator.free(hook.cwd);
    if (hook.env) |env| {
        for (env) |e| allocator.free(e);
        allocator.free(env);
    }
}

// ── Hook Daemon ─────────────────────────────────────────────────────────────

/// Maximum number of concurrently running hook processes.
pub const MAX_CONCURRENT_HOOKS: usize = 16;
/// Default per-hook timeout in seconds. Processes running longer are killed.
const DEFAULT_HOOK_TIMEOUT_SECS: i64 = 300; // 5 minutes
/// Seconds to wait after SIGTERM before sending SIGKILL on shutdown.
const SHUTDOWN_GRACE_SECS: i64 = 5;

/// Tracks a running child process spawned by the hook daemon.
pub const ProcessEntry = struct {
    hook_id: u64,
    pid: i32,
    pgid: i32,
    /// Global log offset of the triggering event, so the reaper can
    /// attribute the child's exit to an event.
    offset: u64,
    start_time: i64,
    log_path: [256]u8,
    log_path_len: u8,
    pattern: [128]u8,
    pattern_len: u8,
    command_display: [128]u8,
    command_display_len: u8,
};

/// Thread-safe table of running hook processes.
/// The daemon owns this; server reads it via snapshot for `hook ps`.
pub const ProcessTable = struct {
    entries: [MAX_CONCURRENT_HOOKS]?ProcessEntry,
    count: usize,
    mutex: std.atomic.Mutex,

    pub fn init() ProcessTable {
        var table: ProcessTable = .{
            .entries = undefined,
            .count = 0,
            .mutex = .unlocked,
        };
        for (&table.entries) |*slot| slot.* = null;
        return table;
    }

    fn lock(self: *ProcessTable) void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
    }

    /// Register a running child. Returns false if table is full.
    pub fn add(self: *ProcessTable, entry: ProcessEntry) bool {
        self.lock();
        defer self.mutex.unlock();
        for (&self.entries) |*slot| {
            if (slot.* == null) {
                slot.* = entry;
                self.count += 1;
                return true;
            }
        }
        return false;
    }

    /// Remove the entry for a given PID. Returns the removed entry or null.
    pub fn removeByPid(self: *ProcessTable, pid: i32) ?ProcessEntry {
        self.lock();
        defer self.mutex.unlock();
        for (&self.entries) |*slot| {
            if (slot.*) |e| {
                if (e.pid == pid) {
                    const result = e;
                    slot.* = null;
                    self.count -= 1;
                    return result;
                }
            }
        }
        return null;
    }

    /// Return the number of active processes (lock-free snapshot for limit check).
    pub fn activeCount(self: *ProcessTable) usize {
        self.lock();
        defer self.mutex.unlock();
        return self.count;
    }

    /// Copy all active entries into caller-provided buffer.
    /// Returns the number copied.
    pub fn snapshot(self: *ProcessTable, out: []ProcessEntry) usize {
        self.lock();
        defer self.mutex.unlock();
        var n: usize = 0;
        for (self.entries) |slot| {
            if (slot) |e| {
                if (n >= out.len) break;
                out[n] = e;
                n += 1;
            }
        }
        return n;
    }

    /// Kill all tracked process groups with the given signal.
    fn killAll(self: *ProcessTable, sig: std.os.linux.SIG) void {
        self.lock();
        defer self.mutex.unlock();
        for (self.entries) |slot| {
            if (slot) |e| {
                // Kill entire process group
                _ = std.os.linux.kill(-e.pgid, sig);
            }
        }
    }

    /// Kill all tracked process groups belonging to a specific hook.
    fn killByHookId(self: *ProcessTable, hook_id: u64, sig: std.os.linux.SIG) void {
        self.lock();
        defer self.mutex.unlock();
        for (self.entries) |slot| {
            if (slot) |e| {
                if (e.hook_id == hook_id) {
                    _ = std.os.linux.kill(-e.pgid, sig);
                }
            }
        }
    }

    /// Check whether any tracked process belongs to a specific hook.
    fn hasHookId(self: *ProcessTable, hook_id: u64) bool {
        self.lock();
        defer self.mutex.unlock();
        for (self.entries) |slot| {
            if (slot) |e| {
                if (e.hook_id == hook_id) return true;
            }
        }
        return false;
    }
};

/// The hook daemon runs as a thread alongside the store. It polls the
/// TopicManager for new events matching registered hooks and executes
/// their commands via fork/exec in the background (non-blocking).
///
/// Child processes run in their own process groups so the daemon can
/// signal an entire tree. stdout/stderr are redirected to log files
/// under `<data-dir>/hooks/`.
pub const HookDaemon = struct {
    allocator: Allocator,
    hook_table: *HookTable,
    topic_manager: *TopicManager,
    shutdown: std.atomic.Value(bool),
    envp: [*:null]const ?[*:0]const u8,
    thread: ?std.Thread,
    process_table: ProcessTable,

    /// Create a new HookDaemon. Call `start()` to begin polling.
    pub fn init(
        allocator: Allocator,
        hook_table: *HookTable,
        topic_manager: *TopicManager,
        envp: [*:null]const ?[*:0]const u8,
    ) HookDaemon {
        return .{
            .allocator = allocator,
            .hook_table = hook_table,
            .topic_manager = topic_manager,
            .shutdown = std.atomic.Value(bool).init(false),
            .envp = envp,
            .thread = null,
            .process_table = ProcessTable.init(),
        };
    }

    /// Spawn the daemon polling thread.
    pub fn start(self: *HookDaemon) !void {
        // Ensure hooks log directory exists
        self.ensureLogDir();
        self.thread = try std.Thread.spawn(.{}, daemonLoop, .{self});
    }

    /// Signal shutdown, terminate all running hooks, and join the daemon thread.
    pub fn stop(self: *HookDaemon) void {
        self.shutdown.store(true, .release);
        self.shutdownChildren();
        if (self.thread) |t| {
            t.join();
            self.thread = null;
        }
    }

    /// Return a pointer to the process table so the server can read it.
    pub fn getProcessTable(self: *HookDaemon) *ProcessTable {
        return &self.process_table;
    }

    /// Kill all running children belonging to a specific hook.
    /// Sends SIGTERM, waits up to 3s, then SIGKILL any remaining.
    pub fn killChildrenForHook(self: *HookDaemon, hook_id: u64) void {
        if (!self.process_table.hasHookId(hook_id)) return;

        logTimestampedFmt("Killing children for hook #{d}", .{hook_id});
        self.process_table.killByHookId(hook_id, .TERM);

        // Wait up to 3 seconds for graceful exit
        var waited: i64 = 0;
        while (waited < 3000) {
            self.reapChildren();
            if (!self.process_table.hasHookId(hook_id)) return;
            const ts = std.os.linux.timespec{ .sec = 0, .nsec = 100_000_000 };
            _ = std.os.linux.nanosleep(&ts, null);
            waited += 100;
        }

        // Force kill remaining
        if (self.process_table.hasHookId(hook_id)) {
            logTimestampedFmt("Force-killing remaining children for hook #{d}", .{hook_id});
            self.process_table.killByHookId(hook_id, .KILL);
            const ts = std.os.linux.timespec{ .sec = 0, .nsec = 200_000_000 };
            _ = std.os.linux.nanosleep(&ts, null);
            self.reapChildren();
        }
    }

    fn ensureLogDir(self: *HookDaemon) void {
        const path = std.fmt.allocPrint(self.allocator, "{s}/hooks", .{self.hook_table.data_dir}) catch return;
        defer self.allocator.free(path);
        const path_z = self.allocator.allocSentinel(u8, path.len, 0) catch return;
        defer self.allocator.free(path_z);
        @memcpy(path_z[0..path.len], path);
        _ = std.os.linux.mkdir(path_z.ptr, 0o755);
    }

    fn daemonLoop(self: *HookDaemon) void {
        // Baseline read before the first dispatch, and refreshed by the wait,
        // so a publish landing during dispatch is not slept through.
        var epoch = self.topic_manager.appendEpoch();
        while (!self.shutdown.load(.acquire)) {
            self.reapChildren();
            self.checkTimeouts();
            self.pollAndExecute();

            // Wake on a publish, or after 500ms, whichever comes first. The
            // timeout is not a poll interval for events -- it is the tick
            // reapChildren and checkTimeouts need, and neither is driven by
            // an append. Event dispatch itself is now immediate.
            epoch = self.topic_manager.waitForAppend(epoch, 500);
        }
    }

    /// Reap any terminated children with WNOHANG. Updates process table.
    fn reapChildren(self: *HookDaemon) void {
        while (true) {
            // Type.Fn.params ([]Param{.type}) became .param_types ([]?type) during
            // 0.17-dev (absent at dev.607, present by dev.1441; the renaming
            // release is unfetchable, so detect the field rather than compare
            // versions, per ba15d44). Note the element is already ?type in the
            // new shape -- there is no .type member to reach through.
            const FnInfo = @typeInfo(@TypeOf(std.os.linux.waitpid)).@"fn";
            const StatusPtr = if (@hasField(@TypeOf(FnInfo), "param_types"))
                FnInfo.param_types[1].?
            else
                FnInfo.params[1].type.?;
            const Status = @typeInfo(StatusPtr).pointer.child;
            var status: Status = 0;
            const WNOHANG: u32 = 1;
            const pid_raw = std.os.linux.waitpid(-1, &status, WNOHANG);
            const pid_i: isize = @bitCast(pid_raw);
            if (pid_i <= 0) break; // No more children to reap

            const pid: i32 = @intCast(pid_i);
            if (self.process_table.removeByPid(pid)) |entry| {
                const W = std.os.linux.W;
                // `Status` is derived from waitpid's signature so it tracks
                // whatever the toolchain declares, but the W.* decoders take
                // u32. Reinterpret the same bits rather than converting the
                // value -- a signed-to-unsigned @intCast would trap on the
                // high-bit statuses that encode core dumps.
                const status_bits: u32 = @bitCast(status);
                if (W.IFEXITED(status_bits)) {
                    const exit_code = W.EXITSTATUS(status_bits);
                    if (exit_code != 0) {
                        logTimestampedFmt("Hook #{d} (pid {d}) exited with status {d}", .{ entry.hook_id, pid, exit_code });
                    }
                    self.hook_table.recordExit(entry.hook_id, exit_code, entry.offset);
                } else if (W.IFSIGNALED(status_bits)) {
                    // Shell convention: signal death reads as 128 + signum.
                    // This includes daemon-timeout SIGKILLs, which previously
                    // decoded as exit 0 under the raw (status >> 8) & 0xFF.
                    const signum: u8 = @intCast(@intFromEnum(W.TERMSIG(status_bits)));
                    logTimestampedFmt("Hook #{d} (pid {d}) killed by signal {d}", .{ entry.hook_id, pid, signum });
                    self.hook_table.recordExit(entry.hook_id, 128 + signum, entry.offset);
                }
            }
        }
    }

    /// Kill processes that have exceeded the timeout.
    /// Sends SIGTERM to all timed-out processes first, then one grace sleep,
    /// then SIGKILL to any that remain — avoids N×1s blocking.
    fn checkTimeouts(self: *HookDaemon) void {
        const now = getMilliTimestamp();
        var buf: [MAX_CONCURRENT_HOOKS]ProcessEntry = undefined;
        const n = self.process_table.snapshot(&buf);

        // Phase 1: SIGTERM all timed-out processes
        var any_killed = false;
        for (buf[0..n]) |entry| {
            const elapsed_ms = now - entry.start_time;
            if (elapsed_ms > DEFAULT_HOOK_TIMEOUT_SECS * 1000) {
                logTimestampedFmt("Hook #{d} (pid {d}) timed out after {d}s, sending SIGTERM", .{
                    entry.hook_id, entry.pid, @divTrunc(elapsed_ms, 1000),
                });
                _ = std.os.linux.kill(-entry.pgid, .TERM);
                any_killed = true;
            }
        }
        if (!any_killed) return;

        // Phase 2: One grace period, then SIGKILL stragglers
        const ts = std.os.linux.timespec{ .sec = 1, .nsec = 0 };
        _ = std.os.linux.nanosleep(&ts, null);
        for (buf[0..n]) |entry| {
            const elapsed_ms = now - entry.start_time;
            if (elapsed_ms > DEFAULT_HOOK_TIMEOUT_SECS * 1000) {
                _ = std.os.linux.kill(-entry.pgid, .KILL);
            }
        }
    }

    /// SIGTERM all children → wait grace period → SIGKILL stragglers → reap.
    fn shutdownChildren(self: *HookDaemon) void {
        if (self.process_table.activeCount() == 0) return;

        logTimestampedFmt("Shutting down {d} running hook(s)...", .{self.process_table.activeCount()});
        self.process_table.killAll(.TERM);

        // Wait up to SHUTDOWN_GRACE_SECS for children to exit
        var waited: i64 = 0;
        while (waited < SHUTDOWN_GRACE_SECS * 1000) {
            self.reapChildren();
            if (self.process_table.activeCount() == 0) return;
            const ts = std.os.linux.timespec{ .sec = 0, .nsec = 100_000_000 };
            _ = std.os.linux.nanosleep(&ts, null);
            waited += 100;
        }

        // Force kill remaining
        if (self.process_table.activeCount() > 0) {
            logTimestampedFmt("Force-killing {d} remaining hook(s)", .{self.process_table.activeCount()});
            self.process_table.killAll(.KILL);
            const ts = std.os.linux.timespec{ .sec = 1, .nsec = 0 };
            _ = std.os.linux.nanosleep(&ts, null);
            self.reapChildren();
        }
    }

    fn pollAndExecute(self: *HookDaemon) void {
        const hooks = self.hook_table.snapshot(self.allocator) catch return;
        defer freeHookSnapshot(self.allocator, hooks);

        for (hooks) |hook| {
            self.processHook(hook) catch |err| switch (err) {
                // Topic may not exist yet or was deleted — silently skip
                // instead of spamming the log every poll cycle.
                error.NotFound => {},
                else => {
                    logTimestampedFmt("Hook #{d} error: {}", .{ hook.id, err });
                },
            };
        }
        // One hooks.json write per tick at most, however many cursors moved
        // (`air/v0.1/hook-scan-cursor-and-lag.org` P3).
        self.hook_table.flushCursors();
    }

    fn processHook(self: *HookDaemon, hook: Hook) !void {
        const pattern = hook.pattern;
        const is_pattern = std.mem.indexOfScalar(u8, pattern, '*') != null or
            (pattern.len > 0 and pattern[pattern.len - 1] == '.');

        // Cursor semantics differ by pattern shape (see
        // `TopicManager.tipForPatternLocked`):
        //   - exact topic   → topic-local skip count, advance by batch index
        //   - prefix/wildcard → global log offset, advance to event.offset + 1
        //
        // Pattern hooks also adopt the scan's watermark
        // (`air/v0.1/hook-scan-cursor-and-lag.org` P2). Without it, a hook
        // whose pattern matches nothing never advances, so every tick rescans
        // cursor→head and the scan grows with the log: seven such hooks on a
        // 143k-event store were doing ~320k read syscalls a second, forever.
        //
        // The watermark is only safe to persist if the dispatch loop ran to
        // completion. It may pass offsets examined and ruled out; it never
        // passes a match that was not delivered — but an *early exit* leaves
        // returned events undispatched, and those are matches. Hence
        // `dispatched_all`.
        var watermark: u64 = hook.cursor;
        const events = if (is_pattern) blk: {
            // Bounded by bytes as well as count: a hook behind a run of large
            // records would otherwise hold up to 116 of them per tick.
            // (air/v0.1/fetch-pattern-byte-bound.org)
            const scan = try self.topic_manager.fetchPatternByOffsetBounded(self.allocator, pattern, hook.cursor, 100, topic_mod.internal_scan_max_bytes);
            watermark = scan.watermark;
            break :blk scan.events;
        } else try self.topic_manager.fetch(self.allocator, pattern, hook.cursor, 100);
        defer {
            for (events) |e| store.freeEvent(self.allocator, e);
            self.allocator.free(events);
        }

        if (events.len == 0) {
            // The empty scan is the whole point: it proves every offset below
            // the watermark holds no match, so the next tick need not look
            // again. Exact-topic hooks have no watermark and keep their cursor.
            if (is_pattern) self.hook_table.updateCursor(hook.id, watermark);
            return;
        }

        var dispatched_all = false;
        var cursor_after_dispatch = hook.cursor;
        defer if (is_pattern and dispatched_all) {
            self.hook_table.updateCursor(hook.id, @max(cursor_after_dispatch, watermark));
        };

        for (events, 0..) |event, i| {
            var spawn_failed = false;
            self.executeHookCommand(hook, event) catch |err| switch (err) {
                error.ConcurrentLimitReached => {
                    // Don't advance cursor — retry these events on next poll cycle.
                    logTimestampedFmt("Hook #{d}: concurrent limit reached, will retry", .{hook.id});
                    return;
                },
                else => {
                    logTimestampedFmt("Hook #{d} command failed: {}", .{ hook.id, err });
                    spawn_failed = true;
                },
            };
            const new_cursor: u64 = if (is_pattern)
                event.offset + 1
            else
                hook.cursor + i + 1;
            self.hook_table.recordDelivery(hook.id, new_cursor, spawn_failed, event.offset);
            cursor_after_dispatch = new_cursor;

            if (hook.once) {
                self.hook_table.remove(hook.id) catch {};
                logTimestampedFmt("Hook #{d} (once) auto-removed after firing.", .{hook.id});
                // Deliberately not `dispatched_all`: the hook is gone, there is
                // no cursor left to write.
                return;
            }
        }
        dispatched_all = true;
    }

    fn executeHookCommand(self: *HookDaemon, hook: Hook, event: store.Event) !void {
        // Enforce concurrent limit — return typed error so caller can stop
        // advancing the cursor and retry on the next poll cycle.
        if (self.process_table.activeCount() >= MAX_CONCURRENT_HOOKS) {
            return error.ConcurrentLimitReached;
        }

        const json = try buildEventJsonFromStore(self.allocator, event);
        defer self.allocator.free(json);

        var offset_buf: [20]u8 = undefined;
        const offset_str = std.fmt.bufPrint(&offset_buf, "{d}", .{event.offset}) catch "0";
        var ts_buf: [20]u8 = undefined;
        const ts_str = std.fmt.bufPrint(&ts_buf, "{d}", .{event.timestamp}) catch "0";

        var shell_cmd: std.ArrayList(u8) = .empty;
        defer shell_cmd.deinit(self.allocator);

        // cd to hook's cwd
        try shell_cmd.appendSlice(self.allocator, "cd '");
        try appendShellEscaped(&shell_cmd, self.allocator, hook.cwd);
        try shell_cmd.appendSlice(self.allocator, "' && ");

        // Custom env vars
        if (hook.env) |env| {
            for (env) |env_pair| {
                if (std.mem.indexOfScalar(u8, env_pair, '=')) |eq_pos| {
                    const key = env_pair[0..eq_pos];
                    if (key.len == 0) continue;
                    if (!isValidEnvKey(key)) continue;
                    try shell_cmd.appendSlice(self.allocator, key);
                    try shell_cmd.appendSlice(self.allocator, "='");
                    try appendShellEscaped(&shell_cmd, self.allocator, env_pair[eq_pos + 1 ..]);
                    try shell_cmd.appendSlice(self.allocator, "' ");
                }
            }
        }

        try shell_cmd.appendSlice(self.allocator, "EVER_TOPIC='");
        try appendShellEscaped(&shell_cmd, self.allocator, event.topic);
        try shell_cmd.appendSlice(self.allocator, "' EVER_OFFSET='");
        try shell_cmd.appendSlice(self.allocator, offset_str);
        try shell_cmd.appendSlice(self.allocator, "' EVER_TIMESTAMP='");
        try shell_cmd.appendSlice(self.allocator, ts_str);
        try shell_cmd.appendSlice(self.allocator, "' EVER_KEY='");
        if (event.key) |k| try appendShellEscaped(&shell_cmd, self.allocator, k);
        try shell_cmd.appendSlice(self.allocator, "' EVER_DATA='");
        try appendShellEscaped(&shell_cmd, self.allocator, json);
        try shell_cmd.appendSlice(self.allocator, "' exec ");

        // Pass command string directly — no per-word quoting so shell
        // metacharacters (redirects, pipes, etc.) work as intended.
        try shell_cmd.appendSlice(self.allocator, hook.command);

        const cmd_z = try self.allocator.allocSentinel(u8, shell_cmd.items.len, 0);
        defer self.allocator.free(cmd_z);
        @memcpy(cmd_z[0..shell_cmd.items.len], shell_cmd.items);

        // Build log file path: <data-dir>/hooks/<hook-id>-<timestamp>.log
        const now_ms = getMilliTimestamp();
        var log_path_buf: [256]u8 = undefined;
        const log_path = std.fmt.bufPrint(&log_path_buf, "{s}/hooks/{d}-{d}.log", .{
            self.hook_table.data_dir, hook.id, now_ms,
        }) catch return error.PathTooLong;
        const log_path_z = try self.allocator.allocSentinel(u8, log_path.len, 0);
        defer self.allocator.free(log_path_z);
        @memcpy(log_path_z[0..log_path.len], log_path);

        // Open log file for child stdout/stderr
        const log_fd_rc = std.os.linux.open(
            log_path_z.ptr,
            .{ .ACCMODE = .WRONLY, .CREAT = true, .TRUNC = true },
            0o644,
        );
        const log_fd_i: isize = @bitCast(log_fd_rc);
        if (log_fd_i < 0) return error.LogFileOpen;
        const log_fd: i32 = @intCast(log_fd_rc);

        // Write context header to log file
        {
            var header: std.ArrayList(u8) = .empty;
            defer header.deinit(self.allocator);

            header.appendSlice(self.allocator, "=== Hook Execution ===\n") catch {};

            // Hook ID and name
            if (hook.name) |hname| {
                var id_buf: [64]u8 = undefined;
                const id_line = std.fmt.bufPrint(&id_buf, "Hook:      #{d} ({s})\n", .{ hook.id, hname }) catch "";
                header.appendSlice(self.allocator, id_line) catch {};
            } else {
                var id_buf: [64]u8 = undefined;
                const id_line = std.fmt.bufPrint(&id_buf, "Hook:      #{d}\n", .{hook.id}) catch "";
                header.appendSlice(self.allocator, id_line) catch {};
            }

            header.appendSlice(self.allocator, "Pattern:   ") catch {};
            header.appendSlice(self.allocator, hook.pattern) catch {};
            header.appendSlice(self.allocator, "\n") catch {};

            header.appendSlice(self.allocator, "Command:   ") catch {};
            header.appendSlice(self.allocator, hook.command) catch {};
            header.appendSlice(self.allocator, "\n") catch {};

            header.appendSlice(self.allocator, "Topic:     ") catch {};
            header.appendSlice(self.allocator, event.topic) catch {};
            header.appendSlice(self.allocator, "\n") catch {};

            header.appendSlice(self.allocator, "Offset:    ") catch {};
            header.appendSlice(self.allocator, offset_str) catch {};
            header.appendSlice(self.allocator, "\n") catch {};

            // Timestamp
            {
                var ts_hdr = std.os.linux.timespec{ .sec = 0, .nsec = 0 };
                _ = std.os.linux.clock_gettime(.REALTIME, &ts_hdr);
                const secs: u64 = @intCast(ts_hdr.sec);
                const SECS_PER_DAY = 86400;
                const days = secs / SECS_PER_DAY;
                const day_secs = secs % SECS_PER_DAY;
                const hr: u8 = @intCast(day_secs / 3600);
                const mn: u8 = @intCast((day_secs % 3600) / 60);
                const sc: u8 = @intCast(day_secs % 60);
                var y: u16 = 1970;
                var rem = days;
                while (true) {
                    const il = (y % 4 == 0 and y % 100 != 0) or (y % 400 == 0);
                    const yd: u64 = if (il) 366 else 365;
                    if (rem < yd) break;
                    rem -= yd;
                    y += 1;
                }
                const il2 = (y % 4 == 0 and y % 100 != 0) or (y % 400 == 0);
                const md = [12]u8{ 31, if (il2) 29 else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31 };
                var mo: u8 = 0;
                while (mo < 12) : (mo += 1) {
                    if (rem < md[mo]) break;
                    rem -= md[mo];
                }
                var ts_fmt_buf: [32]u8 = undefined;
                const ts_line = std.fmt.bufPrint(&ts_fmt_buf, "Timestamp: {d:0>4}-{d:0>2}-{d:0>2} {d:0>2}:{d:0>2}:{d:0>2}\n", .{ y, mo + 1, @as(u8, @intCast(rem + 1)), hr, mn, sc }) catch "";
                header.appendSlice(self.allocator, ts_line) catch {};
            }

            header.appendSlice(self.allocator, "Payload:   ") catch {};
            header.appendSlice(self.allocator, json) catch {};
            header.appendSlice(self.allocator, "\n") catch {};

            header.appendSlice(self.allocator, "===\n\n") catch {};

            writeAllFd(log_fd, header.items);
        }

        // Create pipe for stdin delivery
        var pipe_fds: [2]i32 = undefined;
        const pipe_rc = std.os.linux.pipe2(&pipe_fds, .{ .CLOEXEC = true });
        if (@as(isize, @bitCast(pipe_rc)) < 0) {
            _ = std.os.linux.close(log_fd);
            return error.PipeFailed;
        }

        const pid = std.os.linux.fork();
        const pid_i: isize = @bitCast(pid);

        if (pid_i < 0) {
            _ = std.os.linux.close(pipe_fds[0]);
            _ = std.os.linux.close(pipe_fds[1]);
            _ = std.os.linux.close(log_fd);
            return error.ForkFailed;
        }

        if (pid_i == 0) {
            // ── Child process ──
            // Own process group so we can signal the whole tree.
            _ = std.os.linux.setpgid(0, 0);

            // Redirect stdin from pipe
            _ = std.os.linux.close(pipe_fds[1]);
            _ = std.os.linux.dup2(pipe_fds[0], 0);
            _ = std.os.linux.close(pipe_fds[0]);

            // Redirect stdout + stderr to log file
            _ = std.os.linux.dup2(log_fd, 1);
            _ = std.os.linux.dup2(log_fd, 2);
            _ = std.os.linux.close(log_fd);

            const sh: [*:0]const u8 = "/bin/sh";
            const dash_c: [*:0]const u8 = "-c";
            const argv = [_]?[*:0]const u8{ sh, dash_c, cmd_z.ptr, null };
            _ = std.os.linux.execve(sh, @ptrCast(&argv), self.envp);
            std.os.linux.exit(127);
        }

        // ── Parent process ──
        _ = std.os.linux.close(pipe_fds[0]);
        _ = std.os.linux.close(log_fd);

        // Write JSON to stdin pipe, then close for EOF
        writeAllFd(pipe_fds[1], json);
        _ = std.os.linux.close(pipe_fds[1]);

        const child_pid: i32 = @intCast(pid_i);

        // Build display string for `hook ps`
        var cmd_display: [128]u8 = undefined;
        const cmd_display_len: u8 = @intCast(@min(hook.command.len, 127));
        @memcpy(cmd_display[0..cmd_display_len], hook.command[0..cmd_display_len]);

        // Copy pattern into fixed buffer
        var pat_buf: [128]u8 = undefined;
        const pat_len: u8 = @intCast(@min(hook.pattern.len, 128));
        @memcpy(pat_buf[0..pat_len], hook.pattern[0..pat_len]);

        // Copy log path into fixed buffer
        var lp_buf: [256]u8 = undefined;
        const lp_len: u8 = @intCast(@min(log_path.len, 255));
        @memcpy(lp_buf[0..lp_len], log_path[0..lp_len]);

        const entry = ProcessEntry{
            .hook_id = hook.id,
            .pid = child_pid,
            .pgid = child_pid, // setpgid(0,0) makes pgid == pid
            .offset = event.offset,
            .start_time = now_ms,
            .log_path = lp_buf,
            .log_path_len = lp_len,
            .pattern = pat_buf,
            .pattern_len = pat_len,
            .command_display = cmd_display,
            .command_display_len = cmd_display_len,
        };

        if (!self.process_table.add(entry)) {
            // Table full — should not happen since we checked above, but be safe
            logTimestampedFmt("Hook #{d}: process table full, killing pid {d}", .{ hook.id, child_pid });
            _ = std.os.linux.kill(-child_pid, .KILL);
        } else {
            logTimestampedFmt("Hook #{d}: started pid {d}, log: {s}", .{ hook.id, child_pid, log_path });
        }
    }
};

fn isValidEnvKey(key: []const u8) bool {
    if (key[0] >= '0' and key[0] <= '9') return false;
    for (key) |c| {
        if (!((c >= 'a' and c <= 'z') or (c >= 'A' and c <= 'Z') or
            (c >= '0' and c <= '9') or c == '_')) return false;
    }
    return true;
}

/// Write all bytes to a raw file descriptor, retrying on partial writes.
fn writeAllFd(fd: i32, data: []const u8) void {
    var written: usize = 0;
    while (written < data.len) {
        const rc = std.os.linux.write(fd, data[written..].ptr, data[written..].len);
        const n: isize = @bitCast(rc);
        if (n <= 0) break;
        written += @intCast(n);
    }
}

/// Append a string with single-quote escaping for safe shell interpolation.
/// Inside single quotes, the only character that needs escaping is the single quote itself.
fn appendShellEscaped(list: *std.ArrayList(u8), allocator: Allocator, s: []const u8) !void {
    for (s) |c| {
        if (c == '\'') {
            try list.appendSlice(allocator, "'\\''");
        } else {
            try list.append(allocator, c);
        }
    }
}

fn buildEventJsonFromStore(allocator: Allocator, event: store.Event) ![]u8 {
    var json: std.ArrayList(u8) = .empty;
    errdefer json.deinit(allocator);

    try json.appendSlice(allocator, "{\"topic\":\"");
    try appendJsonEscaped(&json, allocator, event.topic);
    try json.appendSlice(allocator, "\",\"offset\":");
    {
        var buf: [20]u8 = undefined;
        try json.appendSlice(allocator, std.fmt.bufPrint(&buf, "{d}", .{event.offset}) catch "0");
    }
    try json.appendSlice(allocator, ",\"timestamp\":");
    {
        var buf: [20]u8 = undefined;
        try json.appendSlice(allocator, std.fmt.bufPrint(&buf, "{d}", .{event.timestamp}) catch "0");
    }
    if (event.key) |k| {
        try json.appendSlice(allocator, ",\"key\":\"");
        try appendJsonEscaped(&json, allocator, k);
        try json.append(allocator, '"');
    } else {
        try json.appendSlice(allocator, ",\"key\":null");
    }
    try json.appendSlice(allocator, ",\"value\":\"");
    try appendJsonEscaped(&json, allocator, event.value);
    try json.appendSlice(allocator, "\"}");
    return json.toOwnedSlice(allocator);
}

/// Append a string with JSON escaping for all special and control characters.
fn appendJsonEscaped(json: *std.ArrayList(u8), allocator: Allocator, s: []const u8) !void {
    for (s) |c| switch (c) {
        '"' => try json.appendSlice(allocator, "\\\""),
        '\\' => try json.appendSlice(allocator, "\\\\"),
        '\n' => try json.appendSlice(allocator, "\\n"),
        '\t' => try json.appendSlice(allocator, "\\t"),
        '\r' => try json.appendSlice(allocator, "\\r"),
        0x08 => try json.appendSlice(allocator, "\\b"),
        0x0C => try json.appendSlice(allocator, "\\f"),
        else => {
            if (c < 0x20) {
                var buf: [6]u8 = undefined;
                _ = std.fmt.bufPrint(&buf, "\\u{X:0>4}", .{c}) catch unreachable;
                try json.appendSlice(allocator, &buf);
            } else {
                try json.append(allocator, c);
            }
        },
    };
}

fn logTimestampedFmt(comptime fmt: []const u8, args: anytype) void {
    // Keep test runs quiet: the build runner surfaces any stderr output from
    // a test binary as a step diagnostic, and these daemon log lines are
    // expected noise when tests exercise failing hooks.
    if (@import("builtin").is_test) return;
    var ts = std.os.linux.timespec{ .sec = 0, .nsec = 0 };
    _ = std.os.linux.clock_gettime(.REALTIME, &ts);
    const secs: u64 = @intCast(ts.sec);

    const SECS_PER_DAY = 86400;
    const days = secs / SECS_PER_DAY;
    const day_secs = secs % SECS_PER_DAY;
    const hour: u8 = @intCast(day_secs / 3600);
    const minute: u8 = @intCast((day_secs % 3600) / 60);
    const second: u8 = @intCast(day_secs % 60);

    var y: u16 = 1970;
    var remaining = days;
    while (true) {
        const is_leap = (y % 4 == 0 and y % 100 != 0) or (y % 400 == 0);
        const year_days: u64 = if (is_leap) 366 else 365;
        if (remaining < year_days) break;
        remaining -= year_days;
        y += 1;
    }
    const is_leap = (y % 4 == 0 and y % 100 != 0) or (y % 400 == 0);
    const month_days = [12]u8{ 31, if (is_leap) 29 else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31 };
    var m: u8 = 0;
    while (m < 12) : (m += 1) {
        if (remaining < month_days[m]) break;
        remaining -= month_days[m];
    }

    var buf: [1024]u8 = undefined;
    const msg = std.fmt.bufPrint(&buf, fmt, args) catch "<message truncated>";
    std.debug.print("[{d:0>4}-{d:0>2}-{d:0>2} {d:0>2}:{d:0>2}:{d:0>2}] {s}\n", .{ y, m + 1, @as(u8, @intCast(remaining + 1)), hour, minute, second, msg });
}

fn getMilliTimestamp() i64 {
    var ts: std.os.linux.timespec = undefined;
    const rc = std.os.linux.clock_gettime(.REALTIME, &ts);
    if (rc != 0) return 0;
    return @as(i64, @intCast(ts.sec)) * 1000 + @divTrunc(@as(i64, @intCast(ts.nsec)), 1_000_000);
}

// ── Tests ───────────────────────────────────────────────────────────────────

test "HookTable add, list, remove" {
    const allocator = std.testing.allocator;

    // Use a temp directory
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    // Get the path string for the temp dir
    const tmp_path = try std.fmt.allocPrint(allocator, "/tmp/.ever-hook-test-{d}", .{std.os.linux.getpid()});
    defer allocator.free(tmp_path);

    // Create the dir
    const tmp_z = try allocator.allocSentinel(u8, tmp_path.len, 0);
    defer allocator.free(tmp_z);
    @memcpy(tmp_z[0..tmp_path.len], tmp_path);
    _ = std.os.linux.mkdir(tmp_z.ptr, 0o755);

    var table = try HookTable.init(allocator, tmp_path);
    defer table.deinit();

    const id1 = try table.add("test.topic", "echo hello", "/tmp");
    const id2 = try table.add("agent.", "echo hello", "/home");

    try std.testing.expectEqual(@as(u64, 1), id1);
    try std.testing.expectEqual(@as(u64, 2), id2);

    try std.testing.expectEqual(@as(usize, 2), table.count());

    try table.remove(id1);
    {
        const snap = try table.snapshot(allocator);
        defer freeHookSnapshot(allocator, snap);
        try std.testing.expectEqual(@as(usize, 1), snap.len);
        try std.testing.expectEqual(@as(u64, 2), snap[0].id);
    }

    // Cleanup temp dir
    const hooks_json_z = try allocator.allocSentinel(u8, tmp_path.len + 11, 0);
    defer allocator.free(hooks_json_z);
    @memcpy(hooks_json_z[0..tmp_path.len], tmp_path);
    @memcpy(hooks_json_z[tmp_path.len .. tmp_path.len + 11], "/hooks.json");
    _ = std.os.linux.unlink(hooks_json_z.ptr);
    _ = std.os.linux.rmdir(tmp_z.ptr);
}

test "HookTable addWithCursor stores explicit initial cursor" {
    const allocator = std.testing.allocator;
    const tmp_path = try std.fmt.allocPrint(allocator, "/tmp/.ever-hook-cursor-{d}", .{std.os.linux.getpid()});
    defer allocator.free(tmp_path);
    const tmp_z = try allocator.allocSentinel(u8, tmp_path.len, 0);
    defer allocator.free(tmp_z);
    @memcpy(tmp_z[0..tmp_path.len], tmp_path);
    _ = std.os.linux.mkdir(tmp_z.ptr, 0o755);

    var table = try HookTable.init(allocator, tmp_path);
    defer table.deinit();

    const id_tip = try table.addWithCursor("t.a", "echo", "/tmp", false, null, null, 42);
    const id_zero = try table.addWithCursor("t.b", "echo", "/tmp", true, null, null, 0);
    _ = id_zero;

    const snap = try table.snapshot(allocator);
    defer freeHookSnapshot(allocator, snap);
    var saw_42 = false;
    var saw_0 = false;
    for (snap) |h| {
        if (h.id == id_tip) {
            try std.testing.expectEqual(@as(u64, 42), h.cursor);
            saw_42 = true;
        } else {
            try std.testing.expectEqual(@as(u64, 0), h.cursor);
            saw_0 = true;
        }
    }
    try std.testing.expect(saw_42);
    try std.testing.expect(saw_0);

    // Cleanup
    const hooks_json_z = try allocator.allocSentinel(u8, tmp_path.len + 11, 0);
    defer allocator.free(hooks_json_z);
    @memcpy(hooks_json_z[0..tmp_path.len], tmp_path);
    @memcpy(hooks_json_z[tmp_path.len .. tmp_path.len + 11], "/hooks.json");
    _ = std.os.linux.unlink(hooks_json_z.ptr);
    _ = std.os.linux.rmdir(tmp_z.ptr);
}

test "HookTable reload preserves stored cursor" {
    const allocator = std.testing.allocator;
    const tmp_path = try std.fmt.allocPrint(allocator, "/tmp/.ever-hook-reload-{d}", .{std.os.linux.getpid()});
    defer allocator.free(tmp_path);
    const tmp_z = try allocator.allocSentinel(u8, tmp_path.len, 0);
    defer allocator.free(tmp_z);
    @memcpy(tmp_z[0..tmp_path.len], tmp_path);
    _ = std.os.linux.mkdir(tmp_z.ptr, 0o755);

    var id: u64 = 0;
    {
        var table = try HookTable.init(allocator, tmp_path);
        defer table.deinit();
        id = try table.addWithCursor("t.persist", "echo", "/tmp", false, null, "persist-hook", 17);
        // Advance cursor to simulate daemon progress. Since
        // hook-scan-cursor-and-lag.org P3 this is two steps: `updateCursor`
        // marks the table dirty and `flushCursors` writes, so that a tick
        // advancing many hooks costs one hooks.json write rather than one per
        // hook. The daemon calls the flush at the end of every tick.
        table.updateCursor(id, 25);
        table.flushCursors();
    }
    {
        var table = try HookTable.init(allocator, tmp_path);
        defer table.deinit();
        const snap = try table.snapshot(allocator);
        defer freeHookSnapshot(allocator, snap);
        try std.testing.expectEqual(@as(usize, 1), snap.len);
        try std.testing.expectEqual(id, snap[0].id);
        // Reload must keep the advanced cursor, not reset to 0 or to the
        // initial cursor — this is the "persistence round-trip" guarantee the
        // spec relies on for existing hooks.
        try std.testing.expectEqual(@as(u64, 25), snap[0].cursor);
    }

    // Cleanup
    const hooks_json_z = try allocator.allocSentinel(u8, tmp_path.len + 11, 0);
    defer allocator.free(hooks_json_z);
    @memcpy(hooks_json_z[0..tmp_path.len], tmp_path);
    @memcpy(hooks_json_z[tmp_path.len .. tmp_path.len + 11], "/hooks.json");
    _ = std.os.linux.unlink(hooks_json_z.ptr);
    _ = std.os.linux.rmdir(tmp_z.ptr);
}

test "a cursor advance costs at most one hooks.json write per tick" {
    // hook-scan-cursor-and-lag.org P3. Adopting the scan watermark advances a
    // pattern hook's cursor on *every* tick, matched or not. If updateCursor
    // saved, the daemon would rewrite the whole table once per hook per tick —
    // on the store that prompted this, 78 hooks at 2 Hz — trading a CPU bug for
    // an I/O one. The acceptance criterion is the write count, so that is what
    // this asserts; a version that saves per call passes every other test here.
    const allocator = std.testing.allocator;
    const tmp_path = try std.fmt.allocPrint(allocator, "/tmp/.ever-hook-writes-{d}", .{std.os.linux.getpid()});
    defer allocator.free(tmp_path);
    const tmp_z = try allocator.allocSentinel(u8, tmp_path.len, 0);
    defer allocator.free(tmp_z);
    @memcpy(tmp_z[0..tmp_path.len], tmp_path);
    _ = std.os.linux.mkdir(tmp_z.ptr, 0o755);

    var table = try HookTable.init(allocator, tmp_path);
    defer table.deinit();

    const a = try table.addWithCursor("a.", "echo", "/tmp", false, null, "a", 0);
    const b = try table.addWithCursor("b.", "echo", "/tmp", false, null, "b", 0);
    const c = try table.addWithCursor("c.", "echo", "/tmp", false, null, "c", 0);

    // A tick in which three hooks advance: no write until the flush.
    const before = table.test_save_count;
    table.updateCursor(a, 10);
    table.updateCursor(b, 20);
    table.updateCursor(c, 30);
    try std.testing.expect(table.cursors_dirty);
    try std.testing.expectEqual(before, table.test_save_count);

    table.flushCursors();
    try std.testing.expectEqual(before + 1, table.test_save_count);
    try std.testing.expect(!table.cursors_dirty);

    // A tick in which nothing advances must not write at all — this is what
    // keeps an idle store's hooks.json quiet.
    const after = table.test_save_count;
    table.updateCursor(a, 10); // equal, not greater
    table.updateCursor(b, 5); // backwards
    try std.testing.expect(!table.cursors_dirty);
    table.flushCursors();
    try std.testing.expectEqual(after, table.test_save_count);

    // And the non-advancing updates were dropped, not applied.
    const snap = try table.snapshot(allocator);
    defer freeHookSnapshot(allocator, snap);
    for (snap) |h| {
        if (h.id == a) try std.testing.expectEqual(@as(u64, 10), h.cursor);
        if (h.id == b) try std.testing.expectEqual(@as(u64, 20), h.cursor);
    }
}


// ── Hook failure visibility tests (air/v0.1/hook-failure-visibility.org) ────

const test_envp: [*:null]const ?[*:0]const u8 = &[_:null]?[*:0]const u8{};

/// Create a scratch data dir for a HookTable under /tmp (HookTable takes a
/// path string, not a Dir handle).
fn makeFailTestDir(allocator: Allocator, suffix: []const u8) ![]u8 {
    const path = try std.fmt.allocPrint(allocator, "/tmp/.ever-hookfail-{d}-{s}", .{ std.os.linux.getpid(), suffix });
    errdefer allocator.free(path);
    const path_z = try allocator.allocSentinel(u8, path.len, 0);
    defer allocator.free(path_z);
    @memcpy(path_z[0..path.len], path);
    _ = std.os.linux.mkdir(path_z.ptr, 0o755);
    return path;
}

/// Recursively remove a scratch data dir (hooks.json + hooks/ log files).
fn cleanupFailTestDir(allocator: Allocator, path: []const u8) void {
    std.Io.Dir.cwd().deleteTree(std.testing.io, path) catch {};
    allocator.free(path);
}

/// Reap until no children remain (or ~10s timeout).
fn reapUntilDone(daemon: *HookDaemon) void {
    var waited: usize = 0;
    while (daemon.process_table.activeCount() > 0 and waited < 10_000) {
        daemon.reapChildren();
        const ts = std.os.linux.timespec{ .sec = 0, .nsec = 10_000_000 };
        _ = std.os.linux.nanosleep(&ts, null);
        waited += 10;
    }
    daemon.reapChildren();
}

test "a pattern hook that matches nothing still advances its cursor" {
    // hook-scan-cursor-and-lag.org P2, and the reason it was written: a
    // prefix hook whose pattern never matches used to keep its cursor, so
    // every tick rescanned cursor→head and the scan grew with the log. Seven
    // such hooks on a 143k-event store were issuing ~320k read syscalls a
    // second, permanently, and getting worse with every publish.
    //
    // The assertion is on the *cursor*, not on elapsed time or syscall counts:
    // a cursor that advances is what makes the next scan short, and it is the
    // only part that is deterministic.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    var tm = try TopicManager.init(allocator, std.testing.io, tmp.dir, .{ .sync_on_append = false });
    defer tm.deinit();
    try tm.createTopic("other.topic");

    const dir = try makeFailTestDir(allocator, "nomatch");
    defer cleanupFailTestDir(allocator, dir);
    var ht = try HookTable.init(allocator, dir);
    defer ht.deinit();
    // Prefix pattern; nothing published will ever match it.
    const id = try ht.addWithCursor("nomatch.", "echo", "/tmp", false, null, null, 0);

    var daemon = HookDaemon.init(allocator, &ht, &tm, test_envp);
    daemon.ensureLogDir();

    for (0..40) |_| _ = try tm.publish("other.topic", null, "x");
    daemon.pollAndExecute();

    const head = tm.log.nextOffset();
    {
        const snap = try ht.snapshot(allocator);
        defer freeHookSnapshot(allocator, snap);
        // Pre-fix this was 0 and stayed 0 forever, whatever the log did.
        try std.testing.expectEqual(head, snap[0].cursor);
        // Nothing matched, so nothing was delivered: the cursor moved by scan,
        // not by dispatch. Both halves matter — an implementation that fired a
        // handler on a non-match would also advance.
        try std.testing.expectEqual(@as(u64, 0), snap[0].fired_count);
    }

    // The advance is durable, and a second tick over no new events neither
    // rescans nor rewrites.
    const saves = ht.test_save_count;
    daemon.pollAndExecute();
    try std.testing.expectEqual(saves, ht.test_save_count);

    // And a later matching publish is still delivered — the cursor passed only
    // offsets it had individually tested, so nothing was skipped.
    try tm.createTopic("nomatch.late");
    _ = try tm.publish("nomatch.late", null, "hit");
    daemon.pollAndExecute();
    reapUntilDone(&daemon);
    {
        const snap = try ht.snapshot(allocator);
        defer freeHookSnapshot(allocator, snap);
        try std.testing.expectEqual(@as(u64, 1), snap[0].fired_count);
        try std.testing.expect(snap[0].cursor > head);
    }
    _ = id;
}

test "failure visibility: failing command records failure counters" {
    // Spec test (a): hook with a nonexistent handler; /bin/sh spawns fine and
    // exits 127. Two sequential deliveries → fired_count=2, failure_count=2,
    // last_exit_status=127, last_failed_offset = second event's global offset.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    var tm = try TopicManager.init(allocator, std.testing.io, tmp.dir, .{ .sync_on_append = false });
    defer tm.deinit();
    try tm.createTopic("t.fail");

    const dir = try makeFailTestDir(allocator, "fail");
    defer cleanupFailTestDir(allocator, dir);
    var ht = try HookTable.init(allocator, dir);
    defer ht.deinit();
    _ = try ht.addWithCursor("t.fail", "/nonexistent/handler", "/tmp", false, null, null, 0);

    var daemon = HookDaemon.init(allocator, &ht, &tm, test_envp);
    daemon.ensureLogDir();

    // Deliver sequentially so the *second* event is deterministically the
    // most recently reaped failure.
    _ = try tm.publish("t.fail", null, "one");
    daemon.pollAndExecute();
    reapUntilDone(&daemon);

    const off2 = try tm.publish("t.fail", null, "two");
    daemon.pollAndExecute();
    reapUntilDone(&daemon);

    const snap = try ht.snapshot(allocator);
    defer freeHookSnapshot(allocator, snap);
    try std.testing.expectEqual(@as(usize, 1), snap.len);
    try std.testing.expectEqual(@as(u64, 2), snap[0].fired_count);
    try std.testing.expectEqual(@as(u64, 2), snap[0].failure_count);
    try std.testing.expectEqual(@as(?u8, 127), snap[0].last_exit_status);
    try std.testing.expectEqual(@as(?u64, off2), snap[0].last_failed_offset);
}

test "failure visibility: healthy hook records clean exit" {
    // Spec test (b): a hook whose command exits 0 → failure_count=0,
    // last_exit_status=0, last_failed_offset stays null.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    var tm = try TopicManager.init(allocator, std.testing.io, tmp.dir, .{ .sync_on_append = false });
    defer tm.deinit();
    try tm.createTopic("t.ok");
    _ = try tm.publish("t.ok", null, "one");

    const dir = try makeFailTestDir(allocator, "ok");
    defer cleanupFailTestDir(allocator, dir);
    var ht = try HookTable.init(allocator, dir);
    defer ht.deinit();
    // Absolute path — the test envp has no PATH.
    _ = try ht.addWithCursor("t.ok", "/bin/sh -c 'exit 0'", "/tmp", false, null, null, 0);

    var daemon = HookDaemon.init(allocator, &ht, &tm, test_envp);
    daemon.ensureLogDir();
    daemon.pollAndExecute();
    reapUntilDone(&daemon);

    const snap = try ht.snapshot(allocator);
    defer freeHookSnapshot(allocator, snap);
    try std.testing.expectEqual(@as(u64, 1), snap[0].fired_count);
    try std.testing.expectEqual(@as(u64, 0), snap[0].failure_count);
    try std.testing.expectEqual(@as(?u8, 0), snap[0].last_exit_status);
    try std.testing.expectEqual(@as(?u64, null), snap[0].last_failed_offset);
}

test "failure visibility: signal-killed child records 128 plus signum" {
    // Spec test (c): a child killed by SIGKILL must read as 128+9=137, not
    // exit 0 (the old raw (status >> 8) & 0xFF decode bug).
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    var tm = try TopicManager.init(allocator, std.testing.io, tmp.dir, .{ .sync_on_append = false });
    defer tm.deinit();
    try tm.createTopic("t.sig");
    const off = try tm.publish("t.sig", null, "one");

    const dir = try makeFailTestDir(allocator, "sig");
    defer cleanupFailTestDir(allocator, dir);
    var ht = try HookTable.init(allocator, dir);
    defer ht.deinit();
    // Busy-loop until killed; absolute /bin/sh, no PATH needed.
    _ = try ht.addWithCursor("t.sig", "/bin/sh -c 'while :; do :; done'", "/tmp", false, null, null, 0);

    var daemon = HookDaemon.init(allocator, &ht, &tm, test_envp);
    daemon.ensureLogDir();
    daemon.pollAndExecute();

    // Kill the spawned child. Signal both the process group and the pid
    // directly: right after fork the child may not have called setpgid(0,0)
    // yet, so a group-only kill can race and miss it (leaving an orphaned
    // busy loop and a hung test).
    var buf: [MAX_CONCURRENT_HOOKS]ProcessEntry = undefined;
    const n = daemon.process_table.snapshot(&buf);
    try std.testing.expectEqual(@as(usize, 1), n);
    _ = std.os.linux.kill(-buf[0].pgid, .KILL);
    _ = std.os.linux.kill(buf[0].pid, .KILL);
    reapUntilDone(&daemon);

    const snap = try ht.snapshot(allocator);
    defer freeHookSnapshot(allocator, snap);
    try std.testing.expectEqual(@as(u64, 1), snap[0].fired_count);
    try std.testing.expectEqual(@as(u64, 1), snap[0].failure_count);
    try std.testing.expectEqual(@as(?u8, 137), snap[0].last_exit_status);
    try std.testing.expectEqual(@as(?u64, off), snap[0].last_failed_offset);
}

test "failure visibility: counters survive table reload" {
    // Spec test (d): counters persist in hooks.json across a restart.
    const allocator = std.testing.allocator;
    const dir = try makeFailTestDir(allocator, "reload");
    defer cleanupFailTestDir(allocator, dir);

    var id: u64 = 0;
    {
        var ht = try HookTable.init(allocator, dir);
        defer ht.deinit();
        id = try ht.addWithCursor("t.persist", "/nonexistent/handler", "/tmp", false, null, null, 0);
        ht.recordDelivery(id, 1, true, 40); // spawn failure at offset 40
        ht.recordDelivery(id, 2, false, 0); // clean spawn
        ht.recordExit(id, 127, 41); // reaped nonzero exit at offset 41
    }
    {
        var ht = try HookTable.init(allocator, dir);
        defer ht.deinit();
        const snap = try ht.snapshot(allocator);
        defer freeHookSnapshot(allocator, snap);
        try std.testing.expectEqual(@as(usize, 1), snap.len);
        try std.testing.expectEqual(id, snap[0].id);
        try std.testing.expectEqual(@as(u64, 2), snap[0].fired_count);
        try std.testing.expectEqual(@as(u64, 2), snap[0].failure_count);
        try std.testing.expectEqual(@as(?u8, 127), snap[0].last_exit_status);
        try std.testing.expectEqual(@as(?u64, 41), snap[0].last_failed_offset);
    }
}

test "failure visibility: old-format hooks.json loads with zeroed counters" {
    // Spec test (e): a hooks.json written before this change (no counter
    // fields) must load cleanly with defaults.
    const allocator = std.testing.allocator;
    const dir = try makeFailTestDir(allocator, "oldfmt");
    defer cleanupFailTestDir(allocator, dir);

    const old_json =
        \\{"hooks":[{"id":7,"name":"legacy","pattern":"t.old","command":"echo hi","cwd":"/tmp","cursor":3,"created_at":0,"once":false,"env":null}],"next_id":8}
    ;
    const path = try std.fmt.allocPrint(allocator, "{s}/hooks.json", .{dir});
    defer allocator.free(path);
    const path_z = try allocator.allocSentinel(u8, path.len, 0);
    defer allocator.free(path_z);
    @memcpy(path_z[0..path.len], path);
    const fd_rc = std.os.linux.open(path_z.ptr, .{ .ACCMODE = .WRONLY, .CREAT = true, .TRUNC = true }, 0o644);
    try std.testing.expect(@as(isize, @bitCast(fd_rc)) >= 0);
    const fd: i32 = @intCast(fd_rc);
    writeAllFd(fd, old_json);
    _ = std.os.linux.close(fd);

    var ht = try HookTable.init(allocator, dir);
    defer ht.deinit();
    const snap = try ht.snapshot(allocator);
    defer freeHookSnapshot(allocator, snap);
    try std.testing.expectEqual(@as(usize, 1), snap.len);
    try std.testing.expectEqual(@as(u64, 7), snap[0].id);
    try std.testing.expectEqual(@as(u64, 3), snap[0].cursor);
    try std.testing.expectEqual(@as(u64, 0), snap[0].fired_count);
    try std.testing.expectEqual(@as(u64, 0), snap[0].failure_count);
    try std.testing.expectEqual(@as(?u8, null), snap[0].last_exit_status);
    try std.testing.expectEqual(@as(?u64, null), snap[0].last_failed_offset);
}

test "failure visibility: ConcurrentLimitReached increments nothing" {
    // Spec test (f): when the process table is full, the event is not
    // consumed — cursor and all counters stay untouched.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    var tm = try TopicManager.init(allocator, std.testing.io, tmp.dir, .{ .sync_on_append = false });
    defer tm.deinit();
    try tm.createTopic("t.limit");
    _ = try tm.publish("t.limit", null, "one");

    const dir = try makeFailTestDir(allocator, "limit");
    defer cleanupFailTestDir(allocator, dir);
    var ht = try HookTable.init(allocator, dir);
    defer ht.deinit();
    _ = try ht.addWithCursor("t.limit", "/bin/sh -c 'exit 0'", "/tmp", false, null, null, 0);

    var daemon = HookDaemon.init(allocator, &ht, &tm, test_envp);
    daemon.ensureLogDir();

    // Fill the process table with dummy entries (no real children).
    var i: usize = 0;
    while (i < MAX_CONCURRENT_HOOKS) : (i += 1) {
        try std.testing.expect(daemon.process_table.add(.{
            .hook_id = 9999,
            .pid = -1,
            .pgid = -1,
            .offset = 0,
            .start_time = getMilliTimestamp(),
            .log_path = @splat(0),
            .log_path_len = 0,
            .pattern = @splat(0),
            .pattern_len = 0,
            .command_display = @splat(0),
            .command_display_len = 0,
        }));
    }

    daemon.pollAndExecute();

    const snap = try ht.snapshot(allocator);
    defer freeHookSnapshot(allocator, snap);
    try std.testing.expectEqual(@as(u64, 0), snap[0].cursor);
    try std.testing.expectEqual(@as(u64, 0), snap[0].fired_count);
    try std.testing.expectEqual(@as(u64, 0), snap[0].failure_count);
    try std.testing.expectEqual(@as(?u8, null), snap[0].last_exit_status);
    try std.testing.expectEqual(@as(?u64, null), snap[0].last_failed_offset);
}
