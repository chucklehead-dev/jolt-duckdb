# Stock Jolt driver qualification

This run exercises the real jdbc.duckdb adapter with the published casselc/db
SPI. The separate run.sh experiment still builds its historical fixture
from 47fda2a and stock-jolt.patch.

## Linux amd64 checkpoint

On both Jolt 0.8.6 and 0.8.34 with Chez 10.4.1 and cached DuckDB 1.5.5, each seed passed
168 deterministic checks and 202 valid cases in 11 Hegel properties.
The seeds were 20261214 and 8670949455027907979. The latter reproduces
the pre-fix timestamp failure. DuckDB returned exactly 2148000000 epoch
microseconds, but decoding produced 1970-01-01T00:35:48.032704.
Using mod for the subsecond remainder fixes both LocalDateTime and Instant.
The suite also covers nonzero FFI offsets, cleanup after a column setup
exception, multi-chunk results, Appender transactions and Parquet readback.

## Minimum runtime

The initial 0.8.6 run failed in the POSIX staging reader with an
ArityException on the six-argument jolt.ffi/read-into! call. On 0.8.6
the function takes a pointer, byte array, destination index and length.
On 0.8.34 it also needs the element type and source offset. A one-byte
probe selects the function once on first use. Both paths copy directly
into the bounded output array. The short-read test exercises nonzero
destination offsets. No remaining failure required a floor above 0.8.6.

## Published fork qualification

Both seeds passed on each runtime with the canonical dependency key
`jolt-lang/db` shared with jolt-chdb and oscope. It resolves to
`casselc/db` at `3f724e7e1119161a44a70a47f0d9a0f3f365f704`.
The production and test classpaths resolved the same Git revision and
its transitive `jolt-lang/time` at `80e5fc22d9ddd8ee2f2f525580fbc643d0ecba4c`.
No local DB checkout or command-line dependency override participated.

Run from the DuckDB checkout in the workspace with the native libraries installed.

```sh
set -e
wrapper=/home/chuck/ai-src/tools/jolt-with-chez-10.4.1
current=/home/chuck/ai-src/artifacts/jolt-0834-compat-20261214/runtime/jolt-v0.8.34-x86_64-linux/jolt
for runtime in /home/chuck/.local/bin/jolt-0.8.6 "$current"; do
  "$wrapper" "$runtime" --version
  "$wrapper" "$runtime" -Srepro -Spath
  "$wrapper" "$runtime" -Srepro -A:test -Spath
  for seed in 20261214 8670949455027907979; do
    HEGEL_SEED=$seed "$wrapper" "$runtime" -Srepro -M:test
  done
done
```

The previous DB revision 0c559d78 and interim cb06349c failed at timestamp
decoding with their default time dependencies. Selecting time 80e5fc22
separately worked with cb06349c. The published merge now supplies that
revision directly.
