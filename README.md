# jolt-duckdb

An in-process DuckDB driver for Jolt's shared `jdbc.core` driver SPI.
Requiring `jdbc.duckdb` registers `duckdb:` without loading or downloading the
native library. Run `jolt -M:setup-native` for the pinned DuckDB 1.5.5 release,
or set `JOLT_DUCKDB_LIB`.

Add the library to `deps.edn`, pinning the exact commit you intend to deploy:

```clojure
{io.github.chucklehead-dev/jolt-duckdb
 {:git/url "https://github.com/chucklehead-dev/jolt-duckdb.git"
  :git/sha "<release-commit-sha>"}}
```

```clojure
(require '[db.jdbc] '[jdbc.duckdb] '[jdbc.core :as jdbc])
(with-open [conn (jdbc/connection "duckdb::memory:")]
  (jdbc/fetch conn ["select ? as answer" 42]))
```

SQL vectors produced by HoneySQL work unchanged; HoneySQL is a test-only
dependency because the driver accepts the neutral JDBC vector shape rather than
calling HoneySQL itself. The initial decoder supports
booleans, signed integers through HUGEINT, the complete UTINYINT, USMALLINT,
UINTEGER, UBIGINT, and UHUGEINT domains, FLOAT/DOUBLE, exact DECIMAL values,
DATE as `java.time.LocalDate`, TIME/TIME_NS as `java.time.LocalTime`, UUID as
`java.util.UUID`, TIMESTAMP plus its second/millisecond/nanosecond variants as
`java.time.LocalDateTime`, TIMESTAMP_TZ as `java.time.Instant`, VARCHAR, BLOB,
and NULL.
The same `LocalDate`, nanosecond-precise `LocalTime`, UUID,
microsecond-aligned `LocalDateTime`/`Instant`, and `BigDecimal` values can be
used as prepared-statement parameters. DuckDB DECIMAL parameters retain exact
scale and precision through width 38; finer-than-microsecond
`LocalDateTime`/`Instant` parameters and wider decimals are rejected instead
of being rounded silently.
DuckDB's timestamp infinities are also rejected because `java.time` has no
lossless infinity value. TIME_TZ is not yet exposed: unlike TIME it is a packed
offset-bearing physical type and needs a separate `OffsetTime` ABI slice.
Automatic integer parameters deliberately remain signed BIGINT binds. A plain
Clojure integer carries no unsigned-width intent, so values above signed int64
are rejected rather than guessed as one of DuckDB's four unsigned types.

For bounded bulk loading, the driver-specific `jdbc.duckdb/append-rows!` API
uses DuckDB's row-wise Appender without widening `db.driver`:

```clojure
(require '[db.jdbc]
         '[jdbc.core :as jdbc]
         '[jdbc.duckdb :as duckdb])

(with-open [conn (jdbc/connection "duckdb:events.duckdb")]
  (duckdb/append-rows!
   conn
   {:schema "main" :table "events" :columns ["id" "message"]
    :max-rows 10000}
   [[1 "started"] [2 "finished"]]))
```

The API accepts positional row vectors and the lossless scalar target types
listed above, plus NULL. It validates a strict portable identifier subset,
explicit column order, row width, type/range/precision, and a positive row
bound before or during append. FLOAT, TIME_TZ, nested values, maps, and implicit
casts are excluded. It serializes on the handle lock and destroys native
appender state exactly once on success or failure. VARCHAR uses explicit UTF-8
byte lengths, so embedded NULs are preserved. DECIMAL values are rescaled only
when the target column's declared width and scale can represent the exact value;
rounding and width overflow are rejected.

The API accepts the same ordinary connection used by `jdbc/atomic`. It does not
own a transaction: DuckDB may flush earlier complete chunks before a later row
fails, so callers requiring all-or-nothing loading should call `append-rows!`
inside `jdbc/atomic` with that same connection.

DuckDB transactions are exposed as flat transactions; nested savepoints and
generated keys are rejected by the shared capability layer.

## Bounded Parquet export

The driver implements the neutral `db.export/QueryBytesDriver` capability for
Parquet only:

```clojure
(require '[jdbc.duckdb :as duckdb])

(duckdb/query-bytes
 conn ["select id, message from events where id > ?" 100]
 {:format :parquet :max-rows 10000 :max-bytes 16777216})
```

The query must be a single balanced `SELECT` or `WITH` form. It is nested below
a generated outer row limit while its positional parameters remain bound. COPY
stages to a private `Files/createTempDirectory` because DuckDB does not bind its
output path. Jolt creates the directory and its `0700` mode in one `mkdir(2)`;
only the adapter generates and quotes the fixed private file literal. After
COPY, the adapter
opens that file with `O_NOFOLLOW`, verifies the opened descriptor is a regular
file, rejects its size before allocation, performs bounded short-read/EINTR
handling, proves EOF with one extra-byte read, and verifies the descriptor size
again. File and directory deletion is attempted on success, query failure,
oversize rejection, and read failure; a cleanup error fails the operation after
both paths have been attempted. No path is accepted, returned, or retained in
public error diagnostics. The capability advertises
`:staging :private-temp-file` so hosts can account for that implementation
choice. This staging path supports the same published Linux/macOS amd64/arm64
targets as the native driver.

The NIO staging implementation currently requires Jolt commit `c666a2d0` or a
later release containing that change. Stock Jolt v0.7.28 still creates the
directory before applying its mode; use this repository's `main` branch (which
retains the `mkdtemp` boundary) with that runtime.

## Development

Install the pinned native library and run the full driver suite:

```sh
jolt -M:setup-native
jolt -M:test
```

The installer streams release archives through `curl`, verifies them with
`sha256sum` on Linux or `shasum` on macOS (with `openssl` as a fallback), and
extracts them with `unzip`; these standard platform tools must be available.

The tests include deterministic unit/integration coverage and shrinking
`jolt-hegel` properties. CI currently exercises Linux x86-64, one of the
platforms supported by the pinned DuckDB archive.

## License

Copyright © 2026 contributors. Distributed under the Eclipse Public License
2.0; see `LICENSE`.
