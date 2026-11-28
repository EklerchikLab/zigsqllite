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
        // SQLite reports a null or empty filename for a temporary or in-memory database.
        const filename = sqlite3_db_filename(db.handle, "main") orelse return error.InvalidPath;
        if (filename[0] == 0) return error.InvalidPath;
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

    /// Applies the pending suffix of an append-only list of SQL scripts to main.
    /// main.user_version counts applied scripts, starting at zero. A negative or
    /// newer database version returns error.UnsupportedSchemaVersion.
    /// Use an idle connection with no custom SQLite authorizer. The runner owns
    /// the transaction and commits the scripts and version together.
    pub fn enforceSchema(self: Db, migrations: []const [:0]const u8) !void {
        const target = std.math.cast(i32, migrations.len) orelse return error.ValueTooLarge;
        try self.begin();
        errdefer self.rollback() catch {};

        // Read under the write lock so another connection cannot apply the same scripts.
        const applied = try self.appliedMigrationCount();
        if (applied > migrations.len) return error.UnsupportedSchemaVersion;
        if (applied < migrations.len) {
            try self.execMigrationScripts(migrations[applied..]);
            var buffer: [64]u8 = undefined;
            const sql = std.mem.printSentinel(&buffer, "PRAGMA main.user_version = {d}", .{target}, 0) catch unreachable;
            try self.exec(sql);
        }
        try self.commit();
    }

    fn appliedMigrationCount(self: Db) !usize {
        const stmt = try self.prepare("PRAGMA main.user_version");
        defer stmt.deinit();
        if (!try stmt.step()) return error.UnsupportedSchemaVersion;
        return std.math.cast(usize, stmt.int(0)) orelse error.UnsupportedSchemaVersion;
    }

    fn execMigrationScripts(self: Db, scripts: []const [:0]const u8) !void {
        // Let SQLite recognize transaction commands in multi-statement scripts
        // before they can commit or roll back the runner's transaction.
        try check(sqlite3_set_authorizer(self.handle, migrationAuthorizer, null));
        defer _ = sqlite3_set_authorizer(self.handle, null, null);
        for (scripts) |sql| try self.exec(sql);
    }

    /// Starts an IMMEDIATE transaction, acquiring the write transaction up front.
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

/// An owned prepared statement. Bind parameters starting at 1. After step
/// returns true, read columns from 0 through the last column of the current row.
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

    /// Returns true for a row. For writes with RETURNING, keep stepping to observe
    /// any commit error. Stop after false (completion) or an error.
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

fn migrationAuthorizer(_: ?*anyopaque, action: c_int, _: ?[*:0]const u8, _: ?[*:0]const u8, _: ?[*:0]const u8, _: ?[*:0]const u8) callconv(.c) c_int {
    const sqlite_transaction = 22;
    const sqlite_deny = 1;
    return if (action == sqlite_transaction) sqlite_deny else 0;
}

extern "c" fn sqlite3_open_v2([*:0]const u8, *?*Connection, c_int, ?[*:0]const u8) c_int;
extern "c" fn sqlite3_db_filename(*Connection, [*:0]const u8) ?[*:0]const u8;
extern "c" fn sqlite3_close_v2(*Connection) c_int;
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
    try std.testing.expectError(error.InvalidPath, Db.open(":memory:"));
    try std.testing.expectError(error.InvalidPath, Db.open(""));
}

test "invalid inputs and execution failures retain distinct errors" {
    try std.testing.expectError(error.InvalidPath, Db.open("test.db\x00suffix"));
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
        const schema = try db.prepare("SELECT name FROM sqlite_schema");
        defer schema.deinit();
        try std.testing.expect(!try schema.step());

        try db.begin();
        try db.exec("CREATE TABLE entries(id INTEGER PRIMARY KEY); INSERT INTO entries VALUES (17)");
        try db.commit();
        try db.begin();
        try db.exec("INSERT INTO entries VALUES (23)");
        try db.rollback();
    }

    const reopened = try Db.open(file.path);
    defer reopened.deinit();
    const rows = try reopened.prepare("SELECT id FROM entries ORDER BY id");
    defer rows.deinit();
    try std.testing.expect(try rows.step());
    try std.testing.expectEqual(@as(i64, 17), rows.int(0));
    try std.testing.expect(!try rows.step());
}

fn expectScalar(db: Db, sql: []const u8, expected: i64) !void {
    const stmt = try db.prepare(sql);
    defer stmt.deinit();
    try std.testing.expect(try stmt.step());
    try std.testing.expectEqual(expected, stmt.int(0));
    try std.testing.expect(!try stmt.step());
}

test "enforceSchema applies only pending scripts in order across reopen" {
    const migrations = [_][:0]const u8{
        "CREATE TABLE items(id INTEGER PRIMARY KEY); INSERT INTO items VALUES (1)",
        "ALTER TABLE items ADD COLUMN quantity INTEGER DEFAULT 0",
        "UPDATE items SET quantity = quantity + 7",
    };
    var file = try TestFile.init();
    defer file.deinit();
    {
        const db = try Db.open(file.path);
        defer db.deinit();
        try db.enforceSchema(&.{});
        try expectScalar(db, "SELECT count(*) FROM sqlite_schema", 0);
        try db.enforceSchema(migrations[0..1]);
        try expectScalar(db, "PRAGMA user_version", 1);
    }

    const db = try Db.open(file.path);
    defer db.deinit();
    try db.enforceSchema(&migrations);
    try db.enforceSchema(&migrations);
    try expectScalar(db, "PRAGMA user_version", 3);
    try expectScalar(db, "SELECT quantity FROM items WHERE id = 1", 7);
}

test "failed migrations roll back all pending scripts and can be retried" {
    var file = try TestFile.init();
    defer file.deinit();
    const db = try Db.open(file.path);
    defer db.deinit();
    var migrations = [_][:0]const u8{
        "CREATE TABLE items(id INTEGER PRIMARY KEY); INSERT INTO items VALUES (1)",
        "CREATE TABLE tags(id INTEGER PRIMARY KEY); INSERT INTO items VALUES (2)",
        "INSERT INTO tags VALUES (3); INSERT INTO items VALUES (1)",
    };
    try db.enforceSchema(migrations[0..1]);
    try std.testing.expectError(error.ConstraintViolation, db.enforceSchema(&migrations));
    try expectScalar(db, "PRAGMA user_version", 1);
    try expectScalar(db, "SELECT count(*) FROM items", 1);
    try expectScalar(db, "SELECT count(*) FROM sqlite_schema WHERE name = 'tags'", 0);

    migrations[2] = "INSERT INTO tags VALUES (3)";
    try db.enforceSchema(&migrations);
    try expectScalar(db, "PRAGMA user_version", 3);
    try expectScalar(db, "SELECT id FROM tags", 3);
    try expectScalar(db, "SELECT count(*) FROM items", 2);
}

test "enforceSchema preserves negative and newer database versions" {
    var file = try TestFile.init();
    defer file.deinit();
    const db = try Db.open(file.path);
    defer db.deinit();
    const migrations = [_][:0]const u8{"CREATE TABLE items(id INTEGER PRIMARY KEY)"};

    try db.exec("PRAGMA user_version = -1");
    try std.testing.expectError(error.UnsupportedSchemaVersion, db.enforceSchema(&migrations));
    try expectScalar(db, "PRAGMA user_version", -1);
    try db.exec("PRAGMA user_version = 2");
    try std.testing.expectError(error.UnsupportedSchemaVersion, db.enforceSchema(&migrations));
    try expectScalar(db, "PRAGMA user_version", 2);
    try expectScalar(db, "SELECT count(*) FROM sqlite_schema", 0);
}

test "migration scripts cannot commit their enclosing transaction" {
    var file = try TestFile.init();
    defer file.deinit();
    const db = try Db.open(file.path);
    defer db.deinit();
    const migrations = [_][:0]const u8{"CREATE TABLE items(id INTEGER PRIMARY KEY)"};

    try std.testing.expectError(error.PermissionDenied, db.enforceSchema(&.{
        "CREATE TABLE items(id INTEGER PRIMARY KEY); END TRANSACTION; INSERT INTO items VALUES (1)",
    }));
    try expectScalar(db, "PRAGMA user_version", 0);
    try expectScalar(db, "SELECT count(*) FROM sqlite_schema", 0);
    try db.enforceSchema(&migrations);

    try db.begin();
    try db.exec("INSERT INTO items VALUES (2)");
    try std.testing.expectError(error.SqlError, db.enforceSchema(&migrations));
    try db.commit();
    try expectScalar(db, "SELECT id FROM items", 2);
}
