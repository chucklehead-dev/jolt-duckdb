(ns jdbc.duckdb-test
  (:require [db.jdbc]
            [db.jdbc-shim :as shim]
            [honey.sql :as sql]
            [jdbc.core :as jdbc]
            [jdbc.duckdb]
            [jdbc.duckdb.native :as native]
            [jdbc.duckdb-property-test :as property]
            [jdbc.proto :as proto]))

(def failures (atom 0))
(defn- check [label expected actual]
  (if (= expected actual) (println "  ok  " label)
      (do (swap! failures inc)
          (println "  FAIL" label "- expected" (pr-str expected) "got" (pr-str actual)))))
(defn- throws? [f] (try (f) false (catch Throwable _ true)))
(defn- thrown-data [f]
  (try (f) nil (catch Throwable t (ex-data t))))

(defn- private-native-var [symbol]
  (or (ns-resolve 'jdbc.duckdb.native symbol)
      (throw (ex-info (str "missing private DuckDB binding var: " symbol)
                      {:symbol symbol}))))

(defn -main [& _]
  (reset! failures 0)
  (println "DuckDB driver conformance")
  (check "unsupported result errors identify column and physical type"
         {:column 3 :type 999}
         (select-keys
          (thrown-data #(@(private-native-var 'decoder-for) nil 3 999))
          [:column :type]))
  (with-open [conn (jdbc/connection "duckdb::memory:")]
    (check "product metadata" "DuckDB"
           (.getDatabaseProductName (.getMetaData (proto/connection conn))))
    (check "DDL count" 0 (jdbc/execute! conn "create table item (id bigint, name varchar, payload blob)"))
    (check "typed parameters and insert count" 1
           (jdbc/execute! conn ["insert into item values (?, ?, ?)" 1 "one" (byte-array [0 -1 2])]))
    (check "nil binding" 1 (jdbc/execute! conn ["insert into item values (?, ?, ?)" 2 nil (byte-array [])]))
    (check "scalar decoding" {:b true :i 42 :d 1.5 :s "hello" :n nil}
           (jdbc/fetch-one conn "select true b, 42::bigint i, 1.5::double d, 'hello' s, NULL::varchar n"))
    (check "unsigned scalar boundaries decode exactly"
           {:u8_min 0 :u8_max 255
            :u16_min 0 :u16_max 65535
            :u32_min 0 :u32_max 4294967295
            :u64_min 0 :u64_signed_edge 9223372036854775807
            :u64_above_signed 9223372036854775808N
            :u64_max 18446744073709551615N}
           (jdbc/fetch-one
            conn
            (str "select 0::UTINYINT u8_min, 255::UTINYINT u8_max, "
                 "0::USMALLINT u16_min, 65535::USMALLINT u16_max, "
                 "0::UINTEGER u32_min, 4294967295::UINTEGER u32_max, "
                 "0::UBIGINT u64_min, "
                 "9223372036854775807::UBIGINT u64_signed_edge, "
                 "9223372036854775808::UBIGINT u64_above_signed, "
                 "18446744073709551615::UBIGINT u64_max")))
    (check "SUM(BIGINT) decodes its HUGEINT result without a cast"
           18446744073709551614N
           (:total (jdbc/fetch-one
                    conn
                    (str "select sum(v) total from (values "
                         "(9223372036854775807::BIGINT), "
                         "(9223372036854775807::BIGINT)) t(v)"))))
    (check "HUGEINT signed boundaries decode exactly"
           {:minimum -170141183460469231731687303715884105728N
            :negative -18446744073709551617N
            :maximum 170141183460469231731687303715884105727N}
           (jdbc/fetch-one
            conn
            (str "select cast('-170141183460469231731687303715884105728' as HUGEINT) minimum, "
                 "cast('-18446744073709551617' as HUGEINT) negative, "
                 "cast('170141183460469231731687303715884105727' as HUGEINT) maximum")))
    (check "UHUGEINT unsigned boundaries decode exactly"
           {:zero 0
            :above_signed 170141183460469231731687303715884105728N
            :maximum 340282366920938463463374607431768211455N}
           (jdbc/fetch-one
            conn
            (str "select cast('0' as UHUGEINT) zero, "
                 "cast('170141183460469231731687303715884105728' as UHUGEINT) above_signed, "
                 "cast('340282366920938463463374607431768211455' as UHUGEINT) maximum")))
    (let [row (jdbc/fetch-one
               conn
               "select date '1969-12-31' d, timestamp '1969-12-31 23:59:59.999999' ts")]
      (check "DATE decoding uses LocalDate" java.time.LocalDate (class (:d row)))
      (check "DATE decoding preserves pre-epoch values" "1969-12-31" (str (:d row)))
      (check "TIMESTAMP decoding uses LocalDateTime" java.time.LocalDateTime (class (:ts row)))
      (check "TIMESTAMP decoding preserves negative subsecond values"
             "1969-12-31T23:59:59.999999" (str (:ts row))))
    (let [uuid-zero (java.util.UUID/fromString "00000000-0000-0000-0000-000000000000")
          uuid-high (java.util.UUID/fromString "ffffffff-ffff-ffff-ffff-ffffffffffff")
          row (jdbc/fetch-one
               conn
               (str "select time '23:59:59.999999' tm, "
                    "cast('23:59:59.999999999' as TIME_NS) tm_ns, "
                    "cast('1969-12-31 23:59:59' as TIMESTAMP_S) ts_s, "
                    "cast('1969-12-31 23:59:59.999' as TIMESTAMP_MS) ts_ms, "
                    "cast('1969-12-31 23:59:59.999999999' as TIMESTAMP_NS) ts_ns, "
                    "TIMESTAMPTZ '1969-12-31 23:59:59.999999+00' ts_tz, "
                    "UUID '00000000-0000-0000-0000-000000000000' uuid_zero, "
                    "UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff' uuid_high"))]
      (check "TIME decodes to LocalTime at microsecond precision"
             (java.time.LocalTime/of 23 59 59 999999000) (:tm row))
      (check "TIME_NS decodes to LocalTime without narrowing"
             (java.time.LocalTime/of 23 59 59 999999999) (:tm_ns row))
      (check "TIMESTAMP_S preserves negative epoch seconds"
             "1969-12-31T23:59:59" (str (:ts_s row)))
      (check "TIMESTAMP_MS preserves negative epoch milliseconds"
             "1969-12-31T23:59:59.999" (str (:ts_ms row)))
      (check "TIMESTAMP_NS preserves negative epoch nanoseconds"
             "1969-12-31T23:59:59.999999999" (str (:ts_ns row)))
      (check "TIMESTAMP_TZ decodes as an absolute Instant"
             (java.time.Instant/parse "1969-12-31T23:59:59.999999Z") (:ts_tz row))
      (check "UUID zero bits survive DuckDB's physical sign-bit transform"
             uuid-zero (:uuid_zero row))
      (check "UUID all-one bits survive DuckDB's physical sign-bit transform"
             uuid-high (:uuid_high row)))
    (let [date (java.time.LocalDate/ofEpochDay -1)
          timestamp (java.time.LocalDateTime/ofEpochSecond
                     -1 999999000 java.time.ZoneOffset/UTC)
          decimal (java.math.BigDecimal/valueOf -1234567890123456789N 18)
          row (jdbc/fetch-one conn ["select ? d, ? ts, ? n"
                                    date timestamp decimal])]
      (check "LocalDate parameter binding preserves negative epoch"
             date (:d row))
      (check "LocalDateTime parameter binding preserves negative epoch micros"
             timestamp (:ts row))
      (check "BigDecimal parameter binding preserves precision and scale"
             decimal (:n row)))
    (let [time (java.time.LocalTime/of 12 34 56 123456789)
          instant (java.time.Instant/parse "2024-01-02T03:04:05.123456Z")
          uuid (java.util.UUID/fromString "00112233-4455-6677-8899-aabbccddeeff")
          row (jdbc/fetch-one conn ["select ? tm, ? ts_tz, ? id"
                                    time instant uuid])]
      (check "LocalTime parameter retains nanosecond TIME_NS precision"
             time (:tm row))
      (check "Instant parameter retains TIMESTAMP_TZ microseconds"
             instant (:ts_tz row))
      (check "UUID parameter retains its logical type and all 128 bits"
             uuid (:id row)))
    (check "LocalDateTime binding rejects sub-microsecond precision"
           true
           (throws? #(jdbc/fetch-one
                      conn
                      ["select ? ts"
                       (java.time.LocalDateTime/ofEpochSecond
                        0 1 java.time.ZoneOffset/UTC)])))
    (let [reserved -9223372036854775808N
          seconds (Math/floorDiv reserved 1000000)
          nanos (* (Math/floorMod reserved 1000000) 1000)]
      (check "LocalDateTime binding rejects DuckDB's reserved infinity sentinel"
             true
             (throws? #(jdbc/fetch-one
                        conn
                        ["select ? ts"
                         (java.time.LocalDateTime/ofEpochSecond
                          seconds nanos java.time.ZoneOffset/UTC)]))))
    (check "Instant binding rejects sub-microsecond precision"
           true
           (throws? #(jdbc/fetch-one
                      conn
                      ["select ? ts_tz" (java.time.Instant/ofEpochSecond 0 1)])))
    (check "infinite DuckDB timestamps are rejected explicitly"
           true
           (throws? #(jdbc/fetch-one conn "select TIMESTAMP 'infinity' ts")))
    (check "LocalDate binding rejects values outside DuckDB's day range"
           true
           (throws? #(jdbc/fetch-one
                      conn
                      ["select ? d" (java.time.LocalDate/of 999999999 12 31)])))
    (check "automatic integer binding remains signed BIGINT-only"
           true
           (throws? #(jdbc/fetch-one conn ["select ? n" 9223372036854775808N])))
    (let [row (jdbc/fetch-one
               conn
               (str "select -12.34::decimal(4,2) d16, "
                    "123456.789::decimal(9,3) d32, "
                    "-123456789012.345678::decimal(18,6) d64, "
                    "12345678901234567890.1234567890::decimal(30,10) d128"))
          values (mapv row [:d16 :d32 :d64 :d128])]
      (check "DECIMAL decoding stays exact across physical widths"
             ["-12.34" "123456.789" "-123456789012.345678"
              "12345678901234567890.1234567890"]
             (mapv str values))
      (check "DECIMAL decoding returns BigDecimal values"
             [true true true true]
             (mapv decimal? values)))
    (check "blob decoding" [0 -1 2]
           (vec (:payload (jdbc/fetch-one conn ["select payload from item where id = ?" 1]))))
    (check "empty blob differs from nil" 0
           (alength (:payload (jdbc/fetch-one conn ["select payload from item where id = ?" 2]))))
    (check "basic HoneySQL" [{:id 1 :name "one"}]
           (jdbc/fetch conn (sql/format {:select [:id :name] :from [:item] :where [:= :id 1]})))
    (check "HoneySQL quoted identifiers" [{:id 1 :name "one"}]
           (jdbc/fetch conn
                       (sql/format {:select [:id :name]
                                    :from [:item]
                                    :where [:= :id 1]}
                                   {:quoted true})))
    (check "HoneySQL nil predicate" [{:id 2 :name nil}]
           (jdbc/fetch conn
                       (sql/format {:select [:id :name]
                                    :from [:item]
                                    :where [:= :name nil]})))
    (check "HoneySQL IN and parameter ordering" [{:id 1 :name "one"}]
           (jdbc/fetch conn
                       (sql/format {:select [:id :name]
                                    :from [:item]
                                    :where [:and
                                            [:= :name "one"]
                                            [:in :id [2 1]]]})))
    (jdbc/execute! conn "create table sale (item_id bigint, amount bigint)")
    (jdbc/execute! conn ["insert into sale values (?, ?), (?, ?), (?, ?)"
                         1 7 1 5 2 100])
    (check "HoneySQL CTE aggregate join" [{:id 1 :total 12}]
           (jdbc/fetch
            conn
            (sql/format
             {:with [[:totals {:select [:item-id
                                        [[:cast [:sum :amount] :bigint] :total]]
                                :from [:sale]
                                :group-by [:item-id]}]]
              :select [:i.id :t.total]
              :from [[:item :i]]
              :join [[:totals :t] [:= :i.id :t.item-id]]
              :where [:= :i.id 1]})))
    (let [rows (jdbc/fetch
                conn
                (str "select i::BIGINT i, "
                     "case when i % 997 = 0 then NULL "
                     "else 'row-' || i::VARCHAR end s "
                     "from range(5000) t(i) order by i"))]
      ;; DuckDB's standard vector holds 2,048 rows, so this result necessarily
      ;; crosses several native data chunks.
      (check "multi-chunk result row count" 5000 (count rows))
      (check "multi-chunk first row" {:i 0 :s nil} (first rows))
      (check "multi-chunk boundary row" {:i 2048 :s "row-2048"} (nth rows 2048))
      (check "multi-chunk last row" {:i 4999 :s "row-4999"} (last rows)))
    (let [decode-var (private-native-var 'decode-varchar)
          destroy-chunk-var (private-native-var 'destroy-data-chunk!)
          destroy-result-var (private-native-var 'duckdb-destroy-result)
          original-decode @decode-var
          original-destroy-chunk @destroy-chunk-var
          original-destroy-result @destroy-result-var
          decoded (atom 0)
          destroyed-chunks (atom 0)
          destroyed-results (atom 0)
          failed?
          (with-redefs-fn
            {decode-var
             (fn [ptr row]
               (let [n (swap! decoded inc)]
                 (when (= n 2050)
                   (throw (ex-info "injected mid-decode failure" {:decoded n})))
                 (original-decode ptr row)))
             destroy-chunk-var
             (fn [chunk]
               (swap! destroyed-chunks inc)
               (original-destroy-chunk chunk))
             destroy-result-var
             (fn [result]
               (swap! destroyed-results inc)
               (original-destroy-result result))}
            #(throws?
              (fn []
                (jdbc/fetch
                 conn
                 "select i::VARCHAR s from range(5000) t(i) order by i"))))]
      (check "mid-decode failure is observed" true failed?)
      (check "mid-decode failure reaches the second chunk" 2050 @decoded)
      (check "mid-decode cleanup destroys both fetched chunks" 2 @destroyed-chunks)
      (check "mid-decode cleanup destroys the result" 1 @destroyed-results)
      (check "connection remains usable after mid-decode cleanup" 1
             (:n (jdbc/fetch-one conn "select 1 n"))))
    (jdbc/atomic conn (jdbc/execute! conn ["insert into item values (?, ?, ?)" 3 "tx" nil]))
    (check "flat transaction commits" 1
           (:n (jdbc/fetch-one conn "select count() n from item where id=3")))
    (check "flat nested transaction rejects" true
           (throws? #(jdbc/atomic conn (jdbc/atomic conn nil))))
    (check "generated keys reject before SQL" true
           (throws? #(jdbc/insert! conn :item {:id 4 :name "four"} {:returning true}))))
  (let [conn (jdbc/connection "duckdb::memory:")
        handle (:handle (shim/driver-context (proto/connection conn) :duckdb))]
    (try
      (native/query-raw
       handle
       (str "create table appended ("
            "ignored varchar default 'defaulted', id bigint, name varchar, "
            "u ubigint, flag boolean, d date, tm time_ns, ts timestamp_ns, "
            "tz timestamptz, uid uuid, amount decimal(20,4), payload blob)") [])
      (let [date (java.time.LocalDate/of 2024 1 2)
            time (java.time.LocalTime/of 12 34 56 123456789)
            timestamp (java.time.LocalDateTime/ofEpochSecond
                       -1 999999999 java.time.ZoneOffset/UTC)
            instant (java.time.Instant/parse "2024-01-02T03:04:05.123456Z")
            uuid (java.util.UUID/fromString "00112233-4455-6677-8899-aabbccddeeff")
            decimal (java.math.BigDecimal/valueOf 1234567890123456N 4)
            rows [["one\u0000lambda-λ" 1 18446744073709551615N true date time timestamp
                   instant uuid decimal (byte-array [0 -1 2])]
                  [nil 2 0 false nil nil nil nil nil nil (byte-array [])]]
            appended (jdbc.duckdb/append-rows!
                      conn
                      {:table "appended"
                       :columns ["name" "id" "u" "flag" "d" "tm" "ts"
                                 "tz" "uid" "amount" "payload"]}
                      rows)
            result (native/query-raw
                    handle
                    (str "select ignored, id, name, u, flag, d, tm, ts, tz, uid, "
                         "amount, payload from appended order by id") [])]
        (check "Appender returns the exact appended row count" 2 appended)
        (check "Appender honors explicit column order and scalar exactness"
               [["defaulted" 1 "one\u0000lambda-λ" 18446744073709551615N true date time
                 timestamp instant uuid decimal [0 -1 2]]
                ["defaulted" 2 nil 0 false nil nil nil nil nil nil []]]
               (mapv (fn [row] (update row 11 vec)) (:rows result))))
      (native/query-raw
       handle
       (str "create table appender_types ("
            "ts timestamp, ts_s timestamp_s, ts_ms timestamp_ms, tm time, "
            "huge hugeint, uhuge uhugeint, score double)") [])
      (let [ts (java.time.LocalDateTime/ofEpochSecond
                -1 999999000 java.time.ZoneOffset/UTC)
            ts-s (java.time.LocalDateTime/ofEpochSecond
                  -1 0 java.time.ZoneOffset/UTC)
            ts-ms (java.time.LocalDateTime/ofEpochSecond
                   -1 999000000 java.time.ZoneOffset/UTC)
            tm (java.time.LocalTime/of 23 59 59 999999000)
            huge -170141183460469231731687303715884105728N
            uhuge 340282366920938463463374607431768211455N
            destroy-var (private-native-var 'duckdb-appender-destroy)
            original-destroy @destroy-var
            destroys (atom 0)
            appended
            (with-redefs-fn
              {destroy-var (fn [p]
                             (swap! destroys inc)
                             (original-destroy p))}
              #(jdbc.duckdb/append-rows!
                conn
                {:table "appender_types"
                 :columns ["ts" "ts_s" "ts_ms" "tm" "huge" "uhuge" "score"]}
                [[ts ts-s ts-ms tm huge uhuge 1.25]]))]
        (check "Appender supports remaining exact scalar ABI paths" 1 appended)
        (check "Appender destroys native state exactly once after success"
               1 @destroys)
        (check "Appender scalar ABI paths round-trip without narrowing"
               [[ts ts-s ts-ms tm huge uhuge 1.25]]
               (:rows (native/query-raw
                       handle
                       "select ts, ts_s, ts_ms, tm, huge, uhuge, score from appender_types"
                       []))))
      (let [destroy-var (private-native-var 'duckdb-appender-destroy)
            original-destroy @destroy-var
            destroys (atom 0)
            failed?
            (with-redefs-fn
              {destroy-var (fn [p]
                             (swap! destroys inc)
                             (original-destroy p))}
              #(throws?
                (fn []
                  (jdbc.duckdb/append-rows!
                   conn {:table "appended" :columns ["id" "name"]}
                   [[3 "ok"] [4 99]]))))]
        (check "Appender observes a mid-row host type failure" true failed?)
        (check "Appender destroys native state exactly once after mid-row failure"
               1 @destroys)
        (check "Appender clears buffered rows after mid-row failure"
               0 (first (first (:rows (native/query-raw
                                       handle
                                       "select count(*) from appended where id >= 3" [])))))
        (check "Handle remains usable after Appender cleanup"
               1 (first (first (:rows (native/query-raw handle "select 1" []))))))
      (native/query-raw handle "create table unique_rows (id bigint primary key)" [])
      (let [destroy-var (private-native-var 'duckdb-appender-destroy)
            original-destroy @destroy-var
            destroys (atom 0)
            failed?
            (with-redefs-fn
              {destroy-var (fn [p]
                             (swap! destroys inc)
                             (original-destroy p))}
              #(throws?
                (fn []
                  (jdbc.duckdb/append-rows!
                   conn {:table "unique_rows" :columns ["id"]}
                   [[1] [1]]))))]
        (check "Appender close surfaces deferred constraint failures" true failed?)
        (check "Appender destroys native state exactly once after close failure"
               1 @destroys))
      (check "Appender rejects invalid identifiers before native creation"
             true
             (throws? #(jdbc.duckdb/append-rows!
                        conn {:table "bad;drop" :columns ["id"]} [])))
      (check "Appender rejects rows beyond its explicit bound"
             true
             (throws? #(jdbc.duckdb/append-rows!
                        conn {:table "appended" :columns ["id"] :max-rows 1}
                        [[10] [11]])))
      (native/query-raw handle "create schema app_schema" [])
      (native/query-raw handle "create table app_schema.scoped (id bigint)" [])
      (check "Appender targets an explicit validated schema"
             1
             (jdbc.duckdb/append-rows!
              conn {:schema "app_schema" :table "scoped" :columns ["id"]}
              [[42]]))
      (check "Appender explicit schema row is visible"
             [[42]]
             (:rows (native/query-raw handle "select id from app_schema.scoped" [])))
      (native/query-raw handle "create table app_decimal (v decimal(5,2))" [])
      (check "Appender rescales DECIMAL exactly to target metadata"
             1
             (jdbc.duckdb/append-rows!
              conn {:table "app_decimal" :columns ["v"]}
              [[(bigdec "1.2000")]]))
      (check "Appender retains target DECIMAL width and scale"
             [["1.20"]]
             (:rows (native/query-raw handle "select v::varchar from app_decimal" [])))
      (check "Appender rejects DECIMAL values requiring rounding"
             true
             (throws? #(jdbc.duckdb/append-rows!
                        conn {:table "app_decimal" :columns ["v"]}
                        [[(bigdec "1.234")]])))
      (check "Appender rejects DECIMAL values exceeding target width"
             true
             (throws? #(jdbc.duckdb/append-rows!
                        conn {:table "app_decimal" :columns ["v"]}
                        [[(bigdec "1000.00")]])))
      (native/query-raw handle "create table app_tx (id bigint)" [])
      (jdbc/atomic conn
        (jdbc.duckdb/append-rows!
         conn {:table "app_tx" :columns ["id"]} [[1] [2]]))
      (check "Appender participates in the ordinary connection commit"
             [[1] [2]]
             (:rows (native/query-raw handle "select id from app_tx order by id" [])))
      (try
        (jdbc/atomic conn
          (jdbc.duckdb/append-rows!
           conn {:table "app_tx" :columns ["id"]} [[3] [4]])
          (throw (ex-info "rollback appender batch" {})))
        (catch Throwable _ nil))
      (check "Appender participates in the ordinary connection rollback"
             [[1] [2]]
             (:rows (native/query-raw handle "select id from app_tx order by id" [])))

      (let [create-var (private-native-var 'duckdb-appender-create)
            destroy-var (private-native-var 'duckdb-appender-destroy)
            original-create @create-var
            original-destroy @destroy-var
            destroys (atom 0)
            error (with-redefs-fn
                    {create-var (fn [native-conn schema table out]
                                  (original-create native-conn schema table out)
                                  1)
                     destroy-var (fn [p]
                                   (swap! destroys inc)
                                   (original-destroy p))}
                    #(thrown-data
                      (fn [] (jdbc.duckdb/append-rows!
                              conn {:table "app_tx" :columns ["id"]} []))))]
        (check "Appender surfaces an injected create failure"
               :jdbc.duckdb.native/appender-create-failed (:type error))
        (check "Appender destroys a partially returned create handle once"
               1 @destroys))
      (let [add-var (private-native-var 'duckdb-appender-add-column)
            destroy-var (private-native-var 'duckdb-appender-destroy)
            original-destroy @destroy-var
            destroys (atom 0)
            error (with-redefs-fn
                    {add-var (fn [_ _] 1)
                     destroy-var (fn [p]
                                   (swap! destroys inc)
                                   (original-destroy p))}
                    #(thrown-data
                      (fn [] (jdbc.duckdb/append-rows!
                              conn {:table "app_tx" :columns ["id"]} []))))]
        (check "Appender surfaces an injected column configuration failure"
               :jdbc.duckdb.native/appender-column-failed (:type error))
        (check "Appender destroys once after configuration failure" 1 @destroys))
      (let [clear-var (private-native-var 'duckdb-appender-clear)
            destroy-var (private-native-var 'duckdb-appender-destroy)
            original-destroy @destroy-var
            destroys (atom 0)
            error (with-redefs-fn
                    {clear-var (fn [_] 1)
                     destroy-var (fn [p]
                                   (swap! destroys inc)
                                   (original-destroy p))}
                    #(thrown-data
                      (fn [] (jdbc.duckdb/append-rows!
                              conn {:table "app_tx" :columns ["id"]} [["bad"]]))))]
        (check "Appender surfaces an injected clear cleanup failure"
               :jdbc.duckdb.native/appender-clear-failed (:type error))
        (check "Appender clear failure retains the primary failure message"
               true (some? (:primary-message error)))
        (check "Appender destroys once after clear cleanup failure" 1 @destroys))
      (let [destroy-var (private-native-var 'duckdb-appender-destroy)
            original-destroy @destroy-var
            destroys (atom 0)
            error (with-redefs-fn
                    {destroy-var (fn [p]
                                   (swap! destroys inc)
                                   (original-destroy p)
                                   1)}
                    #(thrown-data
                      (fn [] (jdbc.duckdb/append-rows!
                              conn {:table "app_tx" :columns ["id"]} [[5]]))))]
        (check "Appender surfaces an injected destroy cleanup failure"
               :jdbc.duckdb.native/appender-destroy-failed (:type error))
        (check "Appender invokes a failing destroy exactly once" 1 @destroys))
      (native/query-raw handle "create table lock_rows (id bigint)" [])
      (let [create-var (private-native-var 'duckdb-appender-create)
            original-create @create-var
            entered (promise)
            release (promise)
            append-done (promise)
            query-done (promise)
            append-thread
            (Thread.
             #(deliver
               append-done
               (with-redefs-fn
                 {create-var (fn [conn schema table out]
                               (deliver entered true)
                               @release
                               (original-create conn schema table out))}
                 (fn []
                   (jdbc.duckdb/append-rows!
                    conn {:table "lock_rows" :columns ["id"]} [[1]])))))
            query-thread
            (Thread. #(deliver query-done
                               (native/query-raw handle "select count(*) from lock_rows" [])))]
        (.start append-thread)
        (check "Appender reaches native creation while owning the handle lock"
               true (deref entered 2000 ::timeout))
        (.start query-thread)
        (check "Queries cannot overlap an Appender on the same handle"
               ::timeout (deref query-done 100 ::timeout))
        (deliver release true)
        (check "Appender completes after releasing its native creation seam"
               1 (deref append-done 2000 ::timeout))
        (check "Waiting query resumes after Appender releases the handle lock"
               [[1]] (:rows (deref query-done 2000 nil))))
      (finally
        (.close conn))))
  (let [conn (jdbc/connection "duckdb::memory:")]
    (.close conn) (.close conn)
    (check "idempotent close and use-after-close" true
           (throws? #(jdbc/fetch conn "select 1")))
    (check "Appender rejects an ordinary closed connection"
           true
           (throws? #(jdbc.duckdb/append-rows!
                      conn {:table "anything" :columns ["id"]} []))))
  (with-open [sqlite (jdbc/connection ":memory:")]
    (check "Appender rejects an ordinary connection owned by another driver"
           true
           (throws? #(jdbc.duckdb/append-rows!
                      sqlite {:table "anything" :columns ["id"]} []))))
  (property/run-properties!)
  (if (zero? @failures) (println "all checks passed")
      (throw (ex-info (str @failures " checks failed") {:failures @failures}))))
