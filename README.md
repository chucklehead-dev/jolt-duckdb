# jolt-duckdb

An in-process DuckDB driver for Jolt's shared `jdbc.core` driver SPI.
Requiring `jdbc.duckdb` registers `duckdb:` without loading or downloading the
native library. Run `jolt -M:setup-native` for the pinned DuckDB 1.5.5 release,
or set `JOLT_DUCKDB_LIB`.

```clojure
(require '[db.jdbc] '[jdbc.duckdb] '[jdbc.core :as jdbc])
(with-open [conn (jdbc/connection "duckdb::memory:")]
  (jdbc/fetch conn ["select ? as answer" 42]))
```

SQL vectors produced by HoneySQL work unchanged. The initial decoder supports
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
DuckDB transactions are exposed as flat transactions; nested savepoints and
generated keys are rejected by the shared capability layer.
