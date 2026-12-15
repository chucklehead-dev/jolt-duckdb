# Stock Jolt driver qualification

This run exercises the real jdbc.duckdb adapter with the published casselc/db
SPI. The separate run.sh experiment still builds its historical fixture
from 47fda2a and stock-jolt.patch.

## Linux amd64 checkpoint

On Jolt 0.8.34, Chez 10.4.1 and cached DuckDB 1.5.5, each seed passed
168 deterministic checks and 202 valid cases in 11 Hegel properties.
The seeds were 20261214 and 8670949455027907979. The latter reproduces
the pre-fix timestamp failure. DuckDB returned exactly 2148000000 epoch
microseconds, but decoding produced 1970-01-01T00:35:48.032704.
Using mod for the subsecond remainder fixes both LocalDateTime and Instant.
The suite also covers nonzero FFI offsets, cleanup after a column setup
exception, multi-chunk results, Appender transactions and Parquet readback.

The checked-in DB revision 0c559d78 failed at timestamp decoding with its
transitive time dependency. Published DB main cb06349c alone also failed.
Both passing runs selected the following published Git revisions for the
test process only. No local DB checkout participated.

```sh
export HEGEL_SEED=20261214
/home/chuck/ai-src/tools/jolt-with-chez-10.4.1 \
  /home/chuck/ai-src/artifacts/jolt-0834-compat-20261214/runtime/jolt-v0.8.34-x86_64-linux/jolt \
  -Srepro -Sdeps '{:deps
    {io.github.casselc/db
     {:git/url "https://github.com/casselc/db.git"
      :git/sha "cb06349c7ffe55e423021e402d4f182f4a27bcf7"}
     io.github.jolt-lang/time
     {:git/url "https://github.com/jolt-lang/time.git"
      :git/sha "80e5fc22d9ddd8ee2f2f525580fbc643d0ecba4c"}}}' -M:test
```

For the pending DB merge, verify the resolved classpath first and repeat
both seeds against the published revision with its own time dependency.
