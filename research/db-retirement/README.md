# DuckDB on the upstream DB registry

Run `bash research/db-retirement/run.sh` from this checkout. It expects the
local DB prototype at 4ec8c712408cb7c6f8052ee816490c6b8289f7de (optional
first argument for another clean checkout of that commit), the pinned
workspace wrapper and stock Jolt 0.8.34, and an installed DuckDB 1.5.5
library. The runner prints the isolated classpath and removes its temporary
project after success. A failed run leaves the printed directory for diagnosis.

DuckDB main 81ab403 uses pre-0.8 FFI write order. The runner reads only
native.clj and posix.clj from the local FFI fix 47fda2a via git show.
That object must be available locally. The test-only patch moves recur
outside try while retaining chunk cleanup and supplies the byte type and
source offset to read-into!. Stock Jolt rejected the former at compile time
and the latter while reading Parquet. Qualify those changes independently
before migrating production. Neither the production adapter nor its fork
dependency participates here.

## Findings

18 checks passed on Linux amd64. As in the sibling jolt-chdb retirement
experiment, a registry map and two synchronous operations suffice for this
slice. DuckDB needs **flat transactions** where chDB opts out entirely.

* **Registration.** URI and vendor dispatch worked with jdbc.core. Map
  query-raw and execute-any to the native result, update to its count and
  batch to ordered per-group results. Two inserts returned counts [1 1].
  The memory-only connector, isolation level 4 and 1024 parameter budget
  are probe choices. Restore path normalization and qualify metadata,
  parameter bounds, failure ordering and pool policy before adoption.
* **Capabilities.** Declare generated-keys as :none even with returning?
  false. Both next.jdbc return-keys and named JDBC keys produced 0A000
  without recorded SQL. The prototype checks only for :none on transaction
  calls. With :flat it sent `SAVEPOINT jdbc_sp_0` and DuckDB rejected it.
  Add a pre-dispatch guard for set, release and rollback-to-savepoint,
  before changing shim state. Preserve ordinary begin, commit and rollback.
  The probe reports dispatched SQL so the engine rejection stays visible.
* **Ownership.** Replace driver-context access with a named Appender
  callback on the connection. Appended data was visible within the same
  transaction and disappeared on rollback. A live lease appended successfully.
  Returned leases, closed connections, unknown operations and wrong vendors
  were rejected. Keep native handle locking and synchronous cleanup. Test
  concurrent close and full pool reuse separately.
* **Export.** A named operation returned owned Parquet bytes with matching
  length and PAR1 framing after a one-byte cap failure. Keep SQL, params,
  bounds and private staging inside the driver. Replacing db.export still
  requires capability discovery, option validation, hard limits, result
  metadata, independent readback and error redaction tests. Review SQL
  exception cause preservation alongside chDB.

Keep the fork pinned until the flat-transaction gap, stock runtime changes
and full adapter conformance are resolved against a published DB revision.

## Flat transaction review patch

Pass a clean DB checkout at 13a6cd7 as the first argument to run.sh.
The runner selects assertions by revision. The original prototype passed
19 checks including the assertion that SAVEPOINT reached the engine.
The review stack passed 22 checks. Named and unnamed savepoints, rollback
to a savepoint and release all fail without dispatch. Ordinary rollback
still undoes an Appender write on the same handle. The other limitations
above still apply. No production dependency changed.
