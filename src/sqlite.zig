const std = @import("std");

/// An owned database connection. Finalize its statements and call deinit once.
pub const Db = struct {
    handle: *Connection,

    /// Opens or creates a named database file with read/write access requested.
    /// Anonymous and in-memory databases return error.InvalidPath.
    /// Foreign keys are enabled and the busy timeout is 3000 ms.
    pub fn open(path: [:0]const u8) !Db {
        if (std.mem.findScalar(u8, path, 0) != null) return error.InvalidPath;
        var handle: ?*Connection = null;
        const readwrite = 0x00000002;
        const create = 0x00000004;
        const rc = sqlite3_open_v2(path.ptr, &handle, readwrite | create, null);
        errdefer if (handle) |conn| {
            _ = sqlite3_close_v2(conn);
        };
        try check(rc);
        const db: Db = .{ .handle = handle.? };
        if (!hasDatabaseFile(db.handle, "main")) return error.InvalidPath;
        try check(sqlite3_busy_timeout(db.handle, 3000));
        try db.exec("PRAGMA foreign_keys = ON");
        return db;
    }

    pub fn deinit(self: Db) void {
        _ = sqlite3_close_v2(self.handle);
    }

    /// Executes all statements in sql, discarding result rows.
    pub fn exec(self: Db, sql: [:0]const u8) !void {
        if (std.mem.findScalar(u8, sql, 0) != null) return error.InvalidSql;
        try check(sqlite3_exec(self.handle, sql.ptr, null, null, null));
    }

    /// Prepares the first statement in sql. The caller owns the returned statement.
    pub fn prepare(self: Db, sql: []const u8) !Stmt {
        const len = std.math.cast(c_int, sql.len) orelse return error.ValueTooLarge;
        if (std.mem.findScalar(u8, sql, 0) != null) return error.InvalidSql;
        if (sql.len == 0) return error.EmptyStatement;
        var handle: ?*Statement = null;
        try check(sqlite3_prepare_v2(self.handle, sql.ptr, len, &handle, null));
        return .{ .handle = handle orelse return error.EmptyStatement };
    }

    /// Applies pending migrations from an append-only list in one IMMEDIATE transaction.
    /// main.user_version counts applied scripts. Use an idle connection exclusively,
    /// with all databases attached and no custom authorizer.
    ///
    /// Pass null to skip ownership checks. Zero returns error.InvalidApplicationId.
    /// A matching main.application_id requires version 1 through migrations.len
    /// (error.UnsupportedSchemaVersion). A file with ID zero can be claimed only if
    /// its version is zero and its main schema is empty. An empty list leaves it
    /// unclaimed. Other ownership mismatches return error.ApplicationIdMismatch.
    ///
    /// Pending scripts require journaling on main and writable attachments (error.JournalingDisabled).
    /// Multiple writable files each need DELETE, PERSIST, or TRUNCATE and synchronous >= NORMAL
    /// (error.UnsafeMultiFileCommit). Scripts cannot attach databases or disable journaling.
    /// In multi-file mode they also cannot set synchronous or select other journal modes on
    /// writable files. These operations return error.PermissionDenied.
    ///
    /// On error.CommitOutcomeUnknown, COMMIT reported an I/O error and the migrations
    /// may already be applied. Once storage is healthy, reopen, reattach the same files,
    /// and call again with the same arguments.
    /// On error.RollbackFailed the transaction is still open. Close the connection.
    pub fn enforceSchema(self: Db, migrations: []const [:0]const u8, application_id: ?i32) !void {
        if (application_id == 0) return error.InvalidApplicationId;
        const target = std.math.cast(i32, migrations.len) orelse return error.ValueTooLarge;
        try self.begin();
        self.migrateAndCommit(migrations, target, application_id) catch |err| {
            self.rollback() catch {
                if (sqlite3_get_autocommit(self.handle) == 0) return error.RollbackFailed;
            };
            return err;
        };
    }

    fn migrateAndCommit(self: Db, migrations: []const [:0]const u8, target: i32, application_id: ?i32) !void {
        const version = try self.readHeader("user_version");
        if (application_id) |id| try self.checkOwnership(id, version);
        if (version < 0 or version > target) return error.UnsupportedSchemaVersion;
        if (version == target) return self.commit();

        const multi_file = try self.checkMigrationJournals();
        try self.execMigrationScripts(migrations[@intCast(version)..], multi_file);
        if (application_id) |id| try self.writeHeader("application_id", id);
        try self.writeHeader("user_version", target);
        self.commit() catch |err| {
            if (err == error.DatabaseIO) return error.CommitOutcomeUnknown;
            return err;
        };
    }

    fn checkMigrationJournals(self: Db) !bool {
        var writable_files: usize = 0;
        var unsafe_file = false;
        var index: c_int = 0;
        while (sqlite3_db_name(self.handle, index)) |schema| : (index += 1) {
            const writable = sqlite3_db_readonly(self.handle, schema) == 0;
            if (index != 0 and !writable) continue;
            const journal = try self.readSchemaPragma(schema, "journal_mode");
            defer journal.deinit();
            const mode = (try journal.text(0)) orelse return error.SQLiteError;
            if (std.mem.eql(u8, mode, "off")) return error.JournalingDisabled;

            if (!writable or !hasDatabaseFile(self.handle, schema)) continue;
            writable_files += 1;
            const sync = try self.readSchemaPragma(schema, "synchronous");
            defer sync.deinit();
            if (!isMultiFileJournal(mode) or sync.int(0) <= 0) unsafe_file = true;
        }
        const multi_file = writable_files > 1;
        if (multi_file and unsafe_file) return error.UnsafeMultiFileCommit;
        return multi_file;
    }

    fn readSchemaPragma(self: Db, schema: [*:0]const u8, comptime pragma: []const u8) !Stmt {
        // %w doubles embedded quotes in a SQLite identifier.
        const sql = sqlite3_mprintf("PRAGMA \"%w\"." ++ pragma, schema) orelse return error.OutOfMemory;
        defer sqlite3_free(sql);
        const stmt = try self.prepare(std.mem.span(sql));
        errdefer stmt.deinit();
        if (!try stmt.step()) return error.SQLiteError;
        return stmt;
    }

    fn checkOwnership(self: Db, expected_id: i32, version: i64) !void {
        const stored_id = try self.readHeader("application_id");
        if (stored_id == expected_id) {
            if (version == 0) return error.UnsupportedSchemaVersion;
            return;
        }
        if (stored_id != 0 or version != 0) return error.ApplicationIdMismatch;
        const schema = try self.prepare("SELECT 1 FROM main.sqlite_schema LIMIT 1");
        defer schema.deinit();
        if (try schema.step()) return error.ApplicationIdMismatch;
    }

    fn readHeader(self: Db, comptime name: []const u8) !i64 {
        const stmt = try self.prepare("PRAGMA main." ++ name);
        defer stmt.deinit();
        if (!try stmt.step()) return error.UnsupportedSchemaVersion;
        return stmt.int(0);
    }

    fn writeHeader(self: Db, comptime name: []const u8, value: i32) !void {
        var buffer: [64]u8 = undefined;
        const sql = std.mem.printSentinel(&buffer, "PRAGMA main." ++ name ++ " = {d}", .{value}, 0) catch unreachable;
        try self.exec(sql);
    }

    fn execMigrationScripts(self: Db, scripts: []const [:0]const u8, multi_file: bool) !void {
        try check(sqlite3_set_authorizer(self.handle, migrationAuthorizer, if (multi_file) self.handle else null));
        defer _ = sqlite3_set_authorizer(self.handle, null, null);
        for (scripts) |sql| try self.exec(sql);
    }

    /// Acquires the write transaction immediately.
    pub fn begin(self: Db) !void {
        try self.exec("BEGIN IMMEDIATE");
    }

    pub fn commit(self: Db) !void {
        try self.exec("COMMIT");
    }

    pub fn rollback(self: Db) !void {
        try self.exec("ROLLBACK");
    }

    pub fn lastId(self: Db) i64 {
        return sqlite3_last_insert_rowid(self.handle);
    }
};

/// Bind parameters starting at 1. Read columns of the current row starting at 0.
pub const Stmt = struct {
    handle: *Statement,

    /// Finalizes the statement. Call once, including after a step error.
    pub fn deinit(self: Stmt) void {
        _ = sqlite3_finalize(self.handle);
    }

    pub fn bindInt(self: Stmt, index: c_int, value: i64) !void {
        try check(sqlite3_bind_int64(self.handle, index, value));
    }

    /// SQLite copies the UTF-8 bytes before this call returns.
    pub fn bindText(self: Stmt, index: c_int, value: []const u8) !void {
        const len = std.math.cast(c_int, value.len) orelse return error.ValueTooLarge;
        const transient: Destructor = @ptrFromInt(std.math.maxInt(usize)); // SQLITE_TRANSIENT
        // SQLite treats a null pointer as SQL NULL, even with a length of zero.
        const ptr: [*]const u8 = if (len == 0) "" else value.ptr;
        try check(sqlite3_bind_text(self.handle, index, ptr, len, transient));
    }

    pub fn bindNull(self: Stmt, index: c_int) !void {
        try check(sqlite3_bind_null(self.handle, index));
    }

    /// Returns true for a row and false at completion. Step writes with RETURNING
    /// to completion to receive any commit error.
    pub fn step(self: Stmt) !bool {
        const rc = sqlite3_step(self.handle);
        return switch (rc) {
            100 => true, // SQLITE_ROW
            101 => false, // SQLITE_DONE
            else => resultError(rc),
        };
    }

    /// Uses SQLite's integer conversion, which returns zero for SQL NULL.
    pub fn int(self: Stmt, col: c_int) i64 {
        return sqlite3_column_int64(self.handle, col);
    }

    pub fn optionalInt(self: Stmt, col: c_int) ?i64 {
        if (sqlite3_column_type(self.handle, col) == sqlite_null) return null;
        return self.int(col);
    }

    /// SQL NULL returns null. All other text is borrowed, including empty strings.
    /// Copy it before stepping, finalizing, or converting the column to another type.
    pub fn text(self: Stmt, col: c_int) !?[]const u8 {
        if (sqlite3_column_type(self.handle, col) == sqlite_null) return null;
        const ptr = sqlite3_column_text(self.handle, col) orelse return error.OutOfMemory;
        return ptr[0..@intCast(sqlite3_column_bytes(self.handle, col))];
    }
};

fn check(rc: c_int) !void {
    if (rc != 0) return resultError(rc);
}

fn resultError(rc: c_int) error{
    SqlError,
    PermissionDenied,
    Aborted,
    DatabaseBusy,
    OutOfMemory,
    ReadOnlyDatabase,
    Interrupted,
    DatabaseIO,
    InvalidDatabase,
    DiskFull,
    CannotOpenDatabase,
    SchemaChanged,
    ValueTooLarge,
    ConstraintViolation,
    TypeMismatch,
    Misuse,
    ParameterOutOfRange,
    SQLiteError,
} {
    // Extended result codes keep the primary code in their low byte.
    return switch (rc & 0xff) {
        1 => error.SqlError,
        3, 23 => error.PermissionDenied,
        4 => error.Aborted,
        5, 6 => error.DatabaseBusy,
        7 => error.OutOfMemory,
        8 => error.ReadOnlyDatabase,
        9 => error.Interrupted,
        10 => error.DatabaseIO,
        11, 26 => error.InvalidDatabase,
        13 => error.DiskFull,
        14 => error.CannotOpenDatabase,
        17 => error.SchemaChanged,
        18 => error.ValueTooLarge,
        19 => error.ConstraintViolation,
        20 => error.TypeMismatch,
        21 => error.Misuse,
        25 => error.ParameterOutOfRange,
        else => error.SQLiteError,
    };
}

const Connection = opaque {};
const Statement = opaque {};
const Destructor = ?*align(1) const fn (?*anyopaque) callconv(.c) void;
const ExecCallback = ?*const fn (?*anyopaque, c_int, [*]?[*:0]u8, [*][*:0]u8) callconv(.c) c_int;
const Authorizer = *const fn (?*anyopaque, c_int, ?[*:0]const u8, ?[*:0]const u8, ?[*:0]const u8, ?[*:0]const u8) callconv(.c) c_int;
const sqlite_null = 5;

fn hasDatabaseFile(handle: *Connection, schema: [*:0]const u8) bool {
    const path = sqlite3_db_filename(handle, schema) orelse return false;
    return path[0] != 0;
}

fn isMultiFileJournal(mode: []const u8) bool {
    // SQLite also accepts case-insensitive prefixes in journal_mode assignments.
    return std.ascii.startsWithIgnoreCase("delete", mode) or
        std.ascii.startsWithIgnoreCase("persist", mode) or
        std.ascii.startsWithIgnoreCase("truncate", mode);
}

fn migrationAuthorizer(multi_file_db: ?*anyopaque, action: c_int, name: ?[*:0]const u8, value: ?[*:0]const u8, schema: ?[*:0]const u8, _: ?[*:0]const u8) callconv(.c) c_int {
    const sqlite_transaction = 22;
    const sqlite_attach = 24;
    const sqlite_pragma = 19;
    const sqlite_deny = 1;
    if (action == sqlite_transaction or action == sqlite_attach) return sqlite_deny;
    if (action != sqlite_pragma or value == null) return 0;
    const pragma = std.mem.span(name.?);
    const journal = std.ascii.eqlIgnoreCase(pragma, "journal_mode");
    const setting = std.mem.span(value.?);
    if (journal and setting.len != 0 and std.ascii.startsWithIgnoreCase("off", setting)) return sqlite_deny;

    const handle: *Connection = @ptrCast(multi_file_db orelse return 0);
    if (journal) {
        if (isMultiFileJournal(setting)) return 0;
    } else if (!std.ascii.eqlIgnoreCase(pragma, "synchronous")) return 0;

    // An unqualified journal_mode assignment targets all attached databases.
    if (schema) |target| {
        if (sqlite3_db_readonly(handle, target) != 0 or !hasDatabaseFile(handle, target)) return 0;
    }
    return sqlite_deny;
}

extern "c" fn sqlite3_open_v2([*:0]const u8, *?*Connection, c_int, ?[*:0]const u8) c_int;
extern "c" fn sqlite3_db_name(*Connection, c_int) ?[*:0]const u8;
extern "c" fn sqlite3_db_readonly(*Connection, [*:0]const u8) c_int;
extern "c" fn sqlite3_mprintf([*:0]const u8, ...) ?[*:0]u8;
extern "c" fn sqlite3_free(?*anyopaque) void;
extern "c" fn sqlite3_db_filename(*Connection, [*:0]const u8) ?[*:0]const u8;
extern "c" fn sqlite3_close_v2(*Connection) c_int;
extern "c" fn sqlite3_get_autocommit(*Connection) c_int;
extern "c" fn sqlite3_busy_timeout(*Connection, c_int) c_int;
extern "c" fn sqlite3_set_authorizer(*Connection, ?Authorizer, ?*anyopaque) c_int;
extern "c" fn sqlite3_exec(*Connection, [*:0]const u8, ExecCallback, ?*anyopaque, ?*?[*:0]u8) c_int;
extern "c" fn sqlite3_prepare_v2(*Connection, [*]const u8, c_int, *?*Statement, ?*?[*]const u8) c_int;
extern "c" fn sqlite3_last_insert_rowid(*Connection) i64;
extern "c" fn sqlite3_finalize(*Statement) c_int;
extern "c" fn sqlite3_bind_int64(*Statement, c_int, i64) c_int;
extern "c" fn sqlite3_bind_text(*Statement, c_int, [*]const u8, c_int, Destructor) c_int;
extern "c" fn sqlite3_bind_null(*Statement, c_int) c_int;
extern "c" fn sqlite3_step(*Statement) c_int;
extern "c" fn sqlite3_column_int64(*Statement, c_int) i64;
extern "c" fn sqlite3_column_type(*Statement, c_int) c_int;
extern "c" fn sqlite3_column_text(*Statement, c_int) ?[*]const u8;
extern "c" fn sqlite3_column_bytes(*Statement, c_int) c_int;

const TestFile = struct {
    tmp: std.testing.TmpDir,
    path: [:0]const u8,

    fn init() !TestFile {
        var tmp = std.testing.tmpDir(.{});
        errdefer tmp.cleanup();
        const allocator = std.testing.allocator;
        const directory = try tmp.dir.realPathFileAlloc(std.testing.io, ".", allocator);
        defer allocator.free(directory);
        return .{
            .tmp = tmp,
            .path = try std.Io.Dir.path.joinZ(allocator, &.{ directory, "test.db" }),
        };
    }

    fn deinit(self: *TestFile) void {
        std.testing.allocator.free(self.path);
        self.tmp.cleanup();
    }
};

test "bound text is copied and retains embedded zeros, empty text, and NULL" {
    var file = try TestFile.init();
    defer file.deinit();
    const db = try Db.open(file.path);
    defer db.deinit();
    const stmt = try db.prepare("SELECT ?, ?, ?");
    defer stmt.deinit();

    var bytes = [_]u8{ 'a', 0, 'b' };
    try stmt.bindText(1, &bytes);
    bytes[0] = 'c';
    try stmt.bindText(2, "");
    try stmt.bindNull(3);

    try std.testing.expect(try stmt.step());
    try std.testing.expectEqualStrings("a\x00b", (try stmt.text(0)).?);
    try std.testing.expectEqualStrings("", (try stmt.text(1)).?);
    try std.testing.expect((try stmt.text(2)) == null);
    try std.testing.expect(stmt.optionalInt(2) == null);
    try std.testing.expect(!try stmt.step());
}

test "open requires a named database file" {
    for ([_][:0]const u8{ "", ":memory:", "test.db\x00suffix" }) |path| {
        try std.testing.expectError(error.InvalidPath, Db.open(path));
    }
}

test "invalid SQL, bindings, and execution failures retain distinct errors" {
    var file = try TestFile.init();
    defer file.deinit();
    const db = try Db.open(file.path);
    defer db.deinit();
    try std.testing.expectError(error.EmptyStatement, db.prepare("-- comment"));
    try std.testing.expectError(error.InvalidSql, db.prepare("SELECT 1\x00suffix"));
    try std.testing.expectError(error.InvalidSql, db.exec("CREATE TABLE t(x)\x00suffix"));
    try db.exec("CREATE TABLE t(x INTEGER UNIQUE); INSERT INTO t VALUES (1)");
    const stmt = try db.prepare("INSERT INTO t VALUES (?)");
    defer stmt.deinit();
    try std.testing.expectError(error.ParameterOutOfRange, stmt.bindInt(2, 1));
    try stmt.bindInt(1, 1);
    try std.testing.expectError(error.ConstraintViolation, stmt.step());
    try std.testing.expectError(error.SqlError, db.rollback());
}

test "a fresh file has an empty schema and only committed rows survive reopening" {
    var file = try TestFile.init();
    defer file.deinit();
    {
        const db = try Db.open(file.path);
        defer db.deinit();
        try expectScalar(db, "SELECT count(*) FROM sqlite_schema", 0);

        try db.begin();
        try db.exec("CREATE TABLE entries(id INTEGER PRIMARY KEY); INSERT INTO entries VALUES (17)");
        try db.commit();
        try db.begin();
        try db.exec("INSERT INTO entries VALUES (23)");
        try db.rollback();
    }

    const reopened = try Db.open(file.path);
    defer reopened.deinit();
    try expectScalar(reopened, "SELECT id FROM entries", 17);
}

fn expectScalar(db: Db, sql: []const u8, expected: i64) !void {
    const stmt = try db.prepare(sql);
    defer stmt.deinit();
    try std.testing.expect(try stmt.step());
    try std.testing.expectEqual(expected, stmt.int(0));
    try std.testing.expect(!try stmt.step());
}

test "null ownership preserves the application ID and retries only pending migrations" {
    var migrations = [_][:0]const u8{
        "CREATE TABLE items(id INTEGER PRIMARY KEY); INSERT INTO items VALUES (1)",
        "CREATE TABLE tags(id INTEGER PRIMARY KEY); INSERT INTO items VALUES (2)",
        "INSERT INTO tags VALUES (3); INSERT INTO items VALUES (1)",
    };
    var file = try TestFile.init();
    defer file.deinit();
    {
        const db = try Db.open(file.path);
        defer db.deinit();
        try db.exec("PRAGMA main.application_id = 91");
        try db.enforceSchema(&.{}, null);
        try expectScalar(db, "SELECT count(*) FROM sqlite_schema", 0);
        try db.enforceSchema(migrations[0..1], null);
        try expectScalar(db, "PRAGMA user_version", 1);
    }

    const db = try Db.open(file.path);
    defer db.deinit();
    try std.testing.expectError(error.ConstraintViolation, db.enforceSchema(&migrations, null));
    try expectScalar(db, "PRAGMA user_version", 1);
    try expectScalar(db, "SELECT count(*) FROM items", 1);
    try expectScalar(db, "SELECT count(*) FROM sqlite_schema WHERE name = 'tags'", 0);

    migrations[2] = "INSERT INTO tags VALUES (3)";
    try db.enforceSchema(&migrations, null);
    try db.enforceSchema(&migrations, null);
    try expectScalar(db, "PRAGMA main.application_id", 91);
    try expectScalar(db, "PRAGMA user_version", 3);
    try expectScalar(db, "SELECT id FROM tags", 3);
    try expectScalar(db, "SELECT count(*) FROM items", 2);
}

test "migration scripts cannot commit their enclosing transaction" {
    var file = try TestFile.init();
    defer file.deinit();
    const db = try Db.open(file.path);
    defer db.deinit();
    const migrations = [_][:0]const u8{"CREATE TABLE items(id INTEGER PRIMARY KEY)"};

    try std.testing.expectError(error.PermissionDenied, db.enforceSchema(&.{
        "CREATE TABLE items(id INTEGER PRIMARY KEY); END TRANSACTION; INSERT INTO items VALUES (1)",
    }, null));
    try expectScalar(db, "PRAGMA user_version", 0);
    try expectScalar(db, "SELECT count(*) FROM sqlite_schema", 0);
    try db.enforceSchema(&migrations, null);

    try db.begin();
    try db.exec("INSERT INTO items VALUES (2)");
    try std.testing.expectError(error.SqlError, db.enforceSchema(&migrations, null));
    try db.commit();
    try expectScalar(db, "SELECT id FROM items", 2);
}

test "an application claims a pristine file and upgrades it after reopening" {
    const owner: i32 = std.math.minInt(i32);
    const migrations = [_][:0]const u8{
        "CREATE TABLE items(id INTEGER PRIMARY KEY); INSERT INTO items VALUES (1)",
        "UPDATE items SET id = id + 1",
    };
    var file = try TestFile.init();
    defer file.deinit();
    {
        const db = try Db.open(file.path);
        defer db.deinit();
        try std.testing.expectError(error.InvalidApplicationId, db.enforceSchema(&migrations, 0));
        try db.enforceSchema(&.{}, owner);
        try expectScalar(db, "PRAGMA main.application_id", 0);
        try expectScalar(db, "PRAGMA main.user_version", 0);
        try expectScalar(db, "SELECT count(*) FROM main.sqlite_schema", 0);

        try db.enforceSchema(migrations[0..1], owner);
        try expectScalar(db, "PRAGMA main.application_id", owner);
        try expectScalar(db, "PRAGMA main.user_version", 1);
    }

    const db = try Db.open(file.path);
    defer db.deinit();
    try db.enforceSchema(&migrations, owner);
    try std.testing.expectError(error.ApplicationIdMismatch, db.enforceSchema(&migrations, 42));
    try expectScalar(db, "PRAGMA main.application_id", owner);
    try expectScalar(db, "PRAGMA main.user_version", 2);
    try expectScalar(db, "SELECT id FROM items", 2);
}

test "unsupported versions are preserved with and without ownership checks" {
    var file = try TestFile.init();
    defer file.deinit();
    const db = try Db.open(file.path);
    defer db.deinit();
    const migrations = [_][:0]const u8{"CREATE TABLE items(id INTEGER PRIMARY KEY)"};

    try db.exec("PRAGMA main.application_id = 12");
    try std.testing.expectError(error.UnsupportedSchemaVersion, db.enforceSchema(&migrations, 12));
    try expectScalar(db, "PRAGMA main.user_version", 0);
    try db.exec("PRAGMA main.user_version = -1");
    try std.testing.expectError(error.UnsupportedSchemaVersion, db.enforceSchema(&migrations, null));
    try expectScalar(db, "PRAGMA main.user_version", -1);
    try db.exec("PRAGMA main.user_version = 2");
    try std.testing.expectError(error.UnsupportedSchemaVersion, db.enforceSchema(&migrations, null));
    try std.testing.expectError(error.UnsupportedSchemaVersion, db.enforceSchema(&migrations, 12));
    try std.testing.expectError(error.ApplicationIdMismatch, db.enforceSchema(&migrations, 42));
    try expectScalar(db, "PRAGMA main.application_id", 12);
    try expectScalar(db, "PRAGMA main.user_version", 2);
    try expectScalar(db, "SELECT count(*) FROM main.sqlite_schema", 0);
}

test "existing schema or version prevents claiming an unowned file" {
    var file = try TestFile.init();
    defer file.deinit();
    const db = try Db.open(file.path);
    defer db.deinit();
    const migrations = [_][:0]const u8{"CREATE TABLE items(id INTEGER PRIMARY KEY)"};

    try db.exec("PRAGMA main.user_version = -1");
    try std.testing.expectError(error.ApplicationIdMismatch, db.enforceSchema(&migrations, 12));
    try expectScalar(db, "PRAGMA main.user_version", -1);
    try expectScalar(db, "PRAGMA main.application_id", 0);
    try expectScalar(db, "SELECT count(*) FROM main.sqlite_schema", 0);

    try db.exec("PRAGMA main.user_version = 0; CREATE TABLE existing(value INTEGER); INSERT INTO existing VALUES (7)");
    try std.testing.expectError(error.ApplicationIdMismatch, db.enforceSchema(&migrations, 12));
    try std.testing.expectError(error.ApplicationIdMismatch, db.enforceSchema(&.{}, 12));
    try expectScalar(db, "PRAGMA main.application_id", 0);
    try expectScalar(db, "PRAGMA main.user_version", 0);
    try expectScalar(db, "SELECT count(*) FROM main.sqlite_schema", 1);
    try expectScalar(db, "SELECT value FROM existing", 7);
}

test "a failed first commit rolls back the application ID, version, and schema" {
    var file = try TestFile.init();
    defer file.deinit();
    {
        const db = try Db.open(file.path);
        defer db.deinit();
        try std.testing.expectError(error.ConstraintViolation, db.enforceSchema(&.{
            "CREATE TABLE parent(id INTEGER PRIMARY KEY)",
            "CREATE TABLE child(id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED); INSERT INTO child VALUES (1)",
        }, 12));
    }

    const db = try Db.open(file.path);
    defer db.deinit();
    try expectScalar(db, "PRAGMA main.application_id", 0);
    try expectScalar(db, "PRAGMA main.user_version", 0);
    try expectScalar(db, "SELECT count(*) FROM main.sqlite_schema", 0);
    try db.enforceSchema(&.{"CREATE TABLE parent(id INTEGER PRIMARY KEY)"}, 42);
    try expectScalar(db, "PRAGMA main.application_id", 42);
    try expectScalar(db, "PRAGMA main.user_version", 1);
}

test "competing connections can only claim a file for one application" {
    const Race = struct {
        const migrations = [_][:0]const u8{"CREATE TABLE items(id INTEGER PRIMARY KEY)"};

        fn claim(db: Db, ready: *std.Io.Event, start: *std.Io.Event) !void {
            ready.set(std.testing.io);
            start.waitUncancelable(std.testing.io);
            try db.enforceSchema(&migrations, 202);
        }
    };
    var file = try TestFile.init();
    defer file.deinit();
    const first = try Db.open(file.path);
    defer first.deinit();
    const second = try Db.open(file.path);
    defer second.deinit();

    var ready: std.Io.Event = .unset;
    var start: std.Io.Event = .unset;
    var contender = try std.testing.io.concurrent(Race.claim, .{ second, &ready, &start });
    ready.waitUncancelable(std.testing.io);
    start.set(std.testing.io);
    const first_result = first.enforceSchema(&Race.migrations, 101);
    const second_result = contender.await(std.testing.io);

    var winner: i32 = 101;
    if (first_result) |_| {
        try std.testing.expectError(error.ApplicationIdMismatch, second_result);
    } else |err| {
        try std.testing.expectEqual(error.ApplicationIdMismatch, err);
        try second_result;
        winner = 202;
    }
    try expectScalar(first, "PRAGMA main.application_id", winner);
    try expectScalar(second, "PRAGMA main.user_version", 1);

    // Even a claim with no pending migrations must wait for the write lock.
    try second.exec("PRAGMA busy_timeout = 0");
    try first.begin();
    defer first.rollback() catch {};
    try std.testing.expectError(error.DatabaseBusy, second.enforceSchema(&Race.migrations, winner));
}

test "single-file migrations require journaling before and during scripts" {
    var file = try TestFile.init();
    defer file.deinit();
    const db = try Db.open(file.path);
    defer db.deinit();
    const initial: [:0]const u8 = "CREATE TABLE items(id INTEGER PRIMARY KEY)";
    const insert: [:0]const u8 = "INSERT INTO items VALUES (7)";
    try db.enforceSchema(&.{initial}, 31);
    try db.exec("PRAGMA main.journal_mode = OFF");
    try expectScalar(db, "SELECT journal_mode = 'off' FROM pragma_journal_mode", 1);

    try db.enforceSchema(&.{initial}, 31);
    try std.testing.expectError(error.JournalingDisabled, db.enforceSchema(&.{ initial, insert }, 31));
    try db.exec("PRAGMA main.journal_mode = DELETE");

    for ([_][:0]const u8{
        "PRAGMA main.Journal_Mode('oFf')",
        "PRAGMA journal_mode = o",
    }) |pragma| {
        try std.testing.expectError(error.PermissionDenied, db.enforceSchema(&.{ initial, insert, pragma }, 31));
    }
    try expectScalar(db, "SELECT journal_mode <> 'off' FROM pragma_journal_mode", 1);
    try expectScalar(db, "SELECT count(*) FROM items", 0);
    try expectScalar(db, "PRAGMA main.user_version", 1);
    try expectScalar(db, "PRAGMA main.application_id", 31);

    try db.enforceSchema(&.{ initial, "PRAGMA main.journal_mode; PRAGMA main.journal_mode = DELETE", insert }, 31);
    try expectScalar(db, "SELECT id FROM items", 7);
}

test "enforceSchema reports a failed rollback that leaves its transaction open" {
    const Fault = struct {
        fn denyRollback(_: ?*anyopaque, action: c_int, operation: ?[*:0]const u8, _: ?[*:0]const u8, _: ?[*:0]const u8, _: ?[*:0]const u8) callconv(.c) c_int {
            const sqlite_transaction = 22;
            const sqlite_deny = 1;
            if (action == sqlite_transaction and std.mem.eql(u8, std.mem.span(operation.?), "ROLLBACK")) return sqlite_deny;
            return 0;
        }
    };
    var file = try TestFile.init();
    defer file.deinit();
    const db = try Db.open(file.path);
    defer db.deinit();
    try db.exec("PRAGMA main.user_version = 1");
    {
        // The version check fails before the runner installs its script authorizer.
        try check(sqlite3_set_authorizer(db.handle, Fault.denyRollback, null));
        defer _ = sqlite3_set_authorizer(db.handle, null, null);
        try std.testing.expectError(error.RollbackFailed, db.enforceSchema(&.{}, null));
        try std.testing.expect(sqlite3_get_autocommit(db.handle) == 0);
    }
    try db.rollback();
    try std.testing.expect(sqlite3_get_autocommit(db.handle) != 0);
}

test "an automatic SQLite rollback preserves the original migration error" {
    var file = try TestFile.init();
    defer file.deinit();
    const db = try Db.open(file.path);
    defer db.deinit();
    try std.testing.expectError(error.ConstraintViolation, db.enforceSchema(&.{
        "CREATE TABLE items(id INTEGER PRIMARY KEY)",
        "INSERT OR ROLLBACK INTO items VALUES (1), (1)",
    }, 71));
    try std.testing.expect(sqlite3_get_autocommit(db.handle) != 0);
    try expectScalar(db, "SELECT count(*) FROM main.sqlite_schema", 0);
    try expectScalar(db, "PRAGMA main.user_version", 0);
    try expectScalar(db, "PRAGMA main.application_id", 0);
}

test "a commit I/O error can leave the migration applied" {
    const Fault = struct {
        const WalHook = *const fn (?*anyopaque, *Connection, [*:0]const u8, c_int) callconv(.c) c_int;
        extern "c" fn sqlite3_wal_hook(*Connection, ?WalHook, ?*anyopaque) ?*anyopaque;

        fn afterCommit(_: ?*anyopaque, _: *Connection, _: [*:0]const u8, _: c_int) callconv(.c) c_int {
            return 10; // SQLITE_IOERR
        }
    };
    var file = try TestFile.init();
    defer file.deinit();
    const migrations = [_][:0]const u8{
        "CREATE TABLE items(id INTEGER); INSERT INTO items VALUES (1)",
    };
    {
        const db = try Db.open(file.path);
        defer db.deinit();
        try db.exec("PRAGMA journal_mode = WAL");
        _ = Fault.sqlite3_wal_hook(db.handle, Fault.afterCommit, null);
        try std.testing.expectError(error.CommitOutcomeUnknown, db.enforceSchema(&migrations, 31));
    }

    const db = try Db.open(file.path);
    defer db.deinit();
    try expectScalar(db, "PRAGMA main.application_id", 31);
    try expectScalar(db, "PRAGMA main.user_version", 1);
    try db.enforceSchema(&migrations, 31);
    try expectScalar(db, "SELECT count(*) FROM items", 1);
}

test "a failed migration preserves both the main and attached database files" {
    var primary = try TestFile.init();
    defer primary.deinit();
    var auxiliary = try TestFile.init();
    defer auxiliary.deinit();

    const initial: [:0]const u8 = "CREATE TABLE items(id INTEGER PRIMARY KEY); INSERT INTO items VALUES (1)";
    {
        const db = try Db.open(primary.path);
        defer db.deinit();
        try db.enforceSchema(&.{initial}, 31);
        try attachTestDatabase(db, auxiliary.path, "side\"db");
        try db.exec(
            \\CREATE TABLE "side""db".items(id INTEGER PRIMARY KEY);
            \\INSERT INTO "side""db".items VALUES (2);
            \\PRAGMA "side""db".application_id = 42;
            \\PRAGMA "side""db".user_version = 7;
            \\PRAGMA "side""db".journal_mode = OFF;
        );
        try db.enforceSchema(&.{initial}, 31);
        try std.testing.expectError(error.JournalingDisabled, db.enforceSchema(&.{
            initial, "SELECT * FROM missing_table",
        }, 31));

        try db.exec(
            \\PRAGMA "side""db".journal_mode = DELETE
        );
        // The deferred constraint fails after the runner writes main.user_version.
        try std.testing.expectError(error.ConstraintViolation, db.enforceSchema(&.{
            initial,
            \\UPDATE main.items SET id = 10;
            \\UPDATE "side""db".items SET id = 20;
            \\CREATE TABLE "side""db".added(id INTEGER);
            \\PRAGMA "side""db".application_id = 99;
            \\PRAGMA "side""db".user_version = 8;
            \\CREATE TABLE main.child(id INTEGER REFERENCES items(id) DEFERRABLE INITIALLY DEFERRED);
            \\INSERT INTO main.child VALUES (999);
        }, 31));
    }

    const db = try Db.open(primary.path);
    defer db.deinit();
    try expectScalar(db, "SELECT id FROM items", 1);
    try expectScalar(db, "SELECT count(*) FROM sqlite_schema", 1);
    try expectScalar(db, "PRAGMA main.application_id", 31);
    try expectScalar(db, "PRAGMA main.user_version", 1);

    const side = try Db.open(auxiliary.path);
    defer side.deinit();
    try expectScalar(side, "SELECT id FROM items", 2);
    try expectScalar(side, "SELECT count(*) FROM sqlite_schema", 1);
    try expectScalar(side, "PRAGMA main.application_id", 42);
    try expectScalar(side, "PRAGMA main.user_version", 7);
}

fn attachTestDatabase(db: Db, path: []const u8, schema: []const u8) !void {
    const attach = try db.prepare("ATTACH DATABASE ? AS ?");
    defer attach.deinit();
    try attach.bindText(1, path);
    try attach.bindText(2, schema);
    try std.testing.expect(!try attach.step());
}

test "cross-file migrations require disk rollback journals and synchronization on both files" {
    var primary = try TestFile.init();
    defer primary.deinit();
    var auxiliary = try TestFile.init();
    defer auxiliary.deinit();
    const migrations = [_][:0]const u8{
        "CREATE TABLE main.items(id INTEGER PRIMARY KEY); INSERT INTO main.items VALUES (1)",
        "UPDATE main.items SET id = 10; UPDATE side.items SET id = 20",
    };
    {
        const db = try Db.open(primary.path);
        defer db.deinit();
        try db.enforceSchema(migrations[0..1], 31);
        try attachTestDatabase(db, auxiliary.path, "side");
        try db.exec("CREATE TABLE side.items(id INTEGER PRIMARY KEY); INSERT INTO side.items VALUES (2)");
        try db.exec("PRAGMA side.application_id = 42; PRAGMA side.user_version = 7");

        for ([_][:0]const u8{
            "PRAGMA main.journal_mode = WAL",
            "PRAGMA side.journal_mode = WAL",
            "PRAGMA main.journal_mode = MEMORY",
            "PRAGMA side.journal_mode = MEMORY",
            "PRAGMA main.synchronous = OFF",
            "PRAGMA side.synchronous = OFF",
        }) |setting| {
            try db.exec(setting);
            try db.enforceSchema(migrations[0..1], 31);
            try std.testing.expectError(error.UnsafeMultiFileCommit, db.enforceSchema(&migrations, 31));
            try db.exec("PRAGMA main.journal_mode = DELETE; PRAGMA side.journal_mode = DELETE");
            try db.exec("PRAGMA main.synchronous = NORMAL; PRAGMA side.synchronous = NORMAL");
        }
        try expectScalar(db, "SELECT id FROM main.items", 1);
        try expectScalar(db, "SELECT id FROM side.items", 2);
        try expectScalar(db, "PRAGMA main.user_version", 1);
        try expectScalar(db, "PRAGMA main.application_id", 31);
        try db.exec("PRAGMA main.journal_mode = PERSIST; PRAGMA side.journal_mode = TRUNCATE");
        try db.enforceSchema(&migrations, 31);
    }

    const db = try Db.open(primary.path);
    defer db.deinit();
    try attachTestDatabase(db, auxiliary.path, "side");
    try expectScalar(db, "SELECT id FROM main.items", 10);
    try expectScalar(db, "SELECT id FROM side.items", 20);
    try expectScalar(db, "PRAGMA main.user_version", 2);
    try expectScalar(db, "PRAGMA side.user_version", 7);
    try expectScalar(db, "PRAGMA side.application_id", 42);
}

test "multi-file scripts cannot attach databases or weaken commit settings" {
    var primary = try TestFile.init();
    defer primary.deinit();
    var auxiliary = try TestFile.init();
    defer auxiliary.deinit();
    const db = try Db.open(primary.path);
    defer db.deinit();
    try attachTestDatabase(db, auxiliary.path, "side");

    const initial: [:0]const u8 = "CREATE TABLE main.items(id INTEGER); CREATE TABLE side.items(id INTEGER)";
    const insert: [:0]const u8 = "INSERT INTO main.items VALUES (1); INSERT INTO side.items VALUES (1)";
    try db.enforceSchema(&.{initial}, 42);
    for ([_][:0]const u8{
        "ATTACH DATABASE '' AS late",
        "PRAGMA main.JoUrNaL_mOdE('mE')",
        "PRAGMA side.journal_mode = w",
        "PRAGMA journal_mode = MEMORY",
        "PRAGMA side.SyNcHrOnOuS = 'OFF'",
        "PRAGMA synchronous(0)",
    }) |sql| {
        try std.testing.expectError(error.PermissionDenied, db.enforceSchema(&.{ initial, insert, sql }, 42));
    }
    try expectScalar(db, "SELECT count(*) FROM pragma_database_list WHERE name = 'late'", 0);
    try expectScalar(db, "SELECT count(*) FROM main.items", 0);
    try expectScalar(db, "SELECT count(*) FROM side.items", 0);
    try expectScalar(db, "PRAGMA main.user_version", 1);
    try db.enforceSchema(&.{ initial, "PRAGMA side.synchronous; PRAGMA main.journal_mode; PRAGMA side.journal_mode = p", insert }, 42);
    try expectScalar(db, "SELECT id FROM main.items", 1);
    try expectScalar(db, "SELECT id FROM side.items", 1);
}

test "a third writable file must also support a cross-file commit" {
    var primary = try TestFile.init();
    defer primary.deinit();
    var first = try TestFile.init();
    defer first.deinit();
    var second = try TestFile.init();
    defer second.deinit();
    const db = try Db.open(primary.path);
    defer db.deinit();
    try attachTestDatabase(db, first.path, "first");
    try attachTestDatabase(db, second.path, "second");
    try db.exec("ATTACH ':memory:' AS ram; PRAGMA second.synchronous = OFF");

    const migrations = [_][:0]const u8{
        "PRAGMA ram.journal_mode = MEMORY; CREATE TABLE second.items(id INTEGER)",
    };
    try std.testing.expectError(error.UnsafeMultiFileCommit, db.enforceSchema(&migrations, null));
    try expectScalar(db, "SELECT count(*) FROM second.sqlite_schema", 0);
    try expectScalar(db, "PRAGMA main.user_version", 0);
    try db.exec("PRAGMA second.synchronous = NORMAL");
    try db.enforceSchema(&migrations, null);
    try expectScalar(db, "SELECT count(*) FROM second.sqlite_schema", 1);
    try expectScalar(db, "PRAGMA main.user_version", 1);
}

test "temporary, in-memory, and read-only databases leave single-file commit settings available" {
    const SQLite = struct {
        extern "c" fn sqlite3_db_config(*Connection, c_int, ...) c_int;
        const enable_attach_write = 1021;
    };
    var primary = try TestFile.init();
    defer primary.deinit();
    var auxiliary = try TestFile.init();
    defer auxiliary.deinit();
    {
        const side = try Db.open(auxiliary.path);
        defer side.deinit();
        try side.exec("CREATE TABLE lookup(id INTEGER); INSERT INTO lookup VALUES (7)");
    }

    const db = try Db.open(primary.path);
    defer db.deinit();
    try db.exec("CREATE TEMP TABLE scratch(id INTEGER); ATTACH DATABASE ':memory:' AS ram");
    try check(SQLite.sqlite3_db_config(db.handle, SQLite.enable_attach_write, @as(c_int, 0), @as(?*c_int, null)));
    try attachTestDatabase(db, auxiliary.path, "side");
    try std.testing.expectEqual(@as(c_int, 1), sqlite3_db_readonly(db.handle, "side"));

    const migrations = [_][:0]const u8{
        "CREATE TABLE main.items(id INTEGER)",
        "INSERT INTO main.items SELECT id FROM side.lookup",
    };
    try db.exec("PRAGMA main.journal_mode = WAL; PRAGMA main.synchronous = OFF");
    try expectScalar(db, "SELECT journal_mode = 'wal' FROM pragma_journal_mode('main')", 1);
    try db.enforceSchema(migrations[0..1], 31);
    try db.exec("PRAGMA main.journal_mode = MEMORY");
    try expectScalar(db, "SELECT journal_mode = 'memory' FROM pragma_journal_mode('main')", 1);
    try db.enforceSchema(&migrations, 31);
    try expectScalar(db, "SELECT id FROM main.items", 7);
}
