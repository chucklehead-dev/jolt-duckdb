(ns jdbc.duckdb-property-test
  (:require [clojure.string :as str]
            [db.jdbc-shim :as shim]
            [hegel.core :as h]
            [hegel.generator :as g]
            [hegel.stateful :as hs]
            [jdbc.core :as jdbc]
            [jdbc.duckdb :as duckdb]
            [jdbc.duckdb.native :as native]
            [jdbc.duckdb.posix :as posix]
            [jdbc.proto :as proto]))

(def ^:private base-options
  {:database ""
   :derandomize? true
   :verbosity :quiet})

(defn- fail! [origin message data]
  (throw (ex-info message (assoc data :hegel/origin origin))))

(defn- require! [origin expected actual]
  (when-not (= expected actual)
    (fail! origin "property assertion failed"
           {:expected expected :actual actual})))

(defn- throws? [f]
  (try (f) false (catch Throwable _ true)))

(defn- private-native-var [symbol]
  (or (ns-resolve 'jdbc.duckdb.native symbol)
      (throw (ex-info "missing private DuckDB export var"
                      {:symbol symbol}))))

(defn- path-exists? [path]
  (java.nio.file.Files/exists path (make-array java.nio.file.LinkOption 0)))

(defn- run-property! [name options body]
  (let [seed (System/getenv "HEGEL_SEED")
        options (cond-> (merge base-options {:name name} options)
                  (seq seed) (assoc :seed (parse-long seed)))
        result (h/run-test! options body)]
    (println "  hegel" name "seed" (:seed result)
             "valid" (:valid-test-cases result))
    (when-not (and (:passed? result) (not (:flaky? result)))
      (throw (ex-info (str "Hegel property failed: " name) result)))
    result))

(defn- scalar-roundtrips! []
  (run-property!
   "duckdb/scalar-roundtrips"
   {:test-cases 28}
   (fn [_]
     (let [i (h/draw! (g/integer))
           b (h/draw! (g/boolean))
           d (h/draw! (g/double {:min -1000000.0 :max 1000000.0
                                 :nan? false :infinity? false}))
           s (h/draw! (g/string {:max-size 48
                                 :alphabet "abcXYZ09 ?'\\\"-_/lambda-λ😀"}))
           payload (h/draw! (g/bytes {:max-size 72}))]
       (with-open [conn (jdbc/connection "duckdb::memory:")]
         (let [row (jdbc/fetch-one
                    conn
                    ["select ?::BIGINT i, ?::BOOLEAN b, ?::DOUBLE d, ?::VARCHAR s, ?::BLOB payload, ?::VARCHAR n"
                     i b d s payload nil])]
           (require! "duckdb/scalar/integer" i (:i row))
           (require! "duckdb/scalar/boolean" b (:b row))
           (require! "duckdb/scalar/double" d (:d row))
           (require! "duckdb/scalar/string" s (:s row))
           (require! "duckdb/scalar/binary" (vec payload) (vec (:payload row)))
           (require! "duckdb/scalar/null" nil (:n row))))))))

(defn- temporal-decimal-roundtrips! []
  (run-property!
   "duckdb/temporal-decimal-roundtrips"
   {:test-cases 24}
   (fn [_]
     (let [epoch-day (h/draw! (g/integer -50000 50000))
           epoch-second (h/draw! (g/integer -2208988800 4102444800))
           micros (h/draw! (g/integer 0 999999))
           unscaled (h/draw! (g/integer -999999999999 999999999999))
           scale (h/draw! (g/integer 0 6))
           date (java.time.LocalDate/ofEpochDay epoch-day)
           timestamp (java.time.LocalDateTime/ofEpochSecond
                      epoch-second (* micros 1000) java.time.ZoneOffset/UTC)
           decimal (java.math.BigDecimal/valueOf unscaled scale)
           row (with-open [conn (jdbc/connection "duckdb::memory:")]
                 (jdbc/fetch-one conn ["select ? d, ? ts, ? n"
                                       date timestamp decimal]))]
       (require! "duckdb/temporal/date" date (:d row))
       (require! "duckdb/temporal/timestamp" timestamp (:ts row))
       (require! "duckdb/decimal/exact" decimal (:n row))))))

(defn- extended-temporal-uuid-roundtrips! []
  (run-property!
   "duckdb/extended-temporal-uuid-roundtrips"
   {:test-cases 28}
   (fn [_]
     (let [epoch-second (h/draw! (g/integer -2208988800 4102444800))
           nanos (h/draw! (g/integer 0 999999999))
           nanos-of-day (h/draw! (g/integer 0 86399999999999))
           uuid (java.util.UUID/fromString (h/draw! (g/uuid)))
           second-value (java.time.LocalDateTime/ofEpochSecond
                         epoch-second 0 java.time.ZoneOffset/UTC)
           millis-value (java.time.LocalDateTime/ofEpochSecond
                         epoch-second (* (quot nanos 1000000) 1000000)
                         java.time.ZoneOffset/UTC)
           nanos-value (java.time.LocalDateTime/ofEpochSecond
                        epoch-second nanos java.time.ZoneOffset/UTC)
           time-value (java.time.LocalTime/ofNanoOfDay nanos-of-day)
           instant (java.time.Instant/ofEpochSecond
                    epoch-second (* (quot nanos 1000) 1000))
           sql (str "select ? tm, ? id, ? ts_tz, "
                    "cast('" second-value "' as TIMESTAMP_S) ts_s, "
                    "cast('" millis-value "' as TIMESTAMP_MS) ts_ms, "
                    "cast('" nanos-value "' as TIMESTAMP_NS) ts_ns")
           row (with-open [conn (jdbc/connection "duckdb::memory:")]
                 (jdbc/fetch-one conn [sql time-value uuid instant]))]
       (require! "duckdb/time-ns/exact" time-value (:tm row))
       (require! "duckdb/uuid/exact" uuid (:id row))
       (require! "duckdb/timestamp-tz/instant" instant (:ts_tz row))
       (require! "duckdb/timestamp-s/exact" second-value (:ts_s row))
       (require! "duckdb/timestamp-ms/exact" millis-value (:ts_ms row))
       (require! "duckdb/timestamp-ns/exact" nanos-value (:ts_ns row))))))

(defn- decimal-boundary-roundtrips! []
  (run-property!
   "duckdb/decimal-boundary-roundtrips"
   {:test-cases 24}
   (fn [_]
     (let [scale (h/draw! (g/integer 0 38))
           digit-count (h/draw! (g/integer 1 38))
           leading (h/draw! (g/integer 1 9))
           tail (h/draw! (g/string {:size (dec digit-count)
                                    :alphabet "0123456789"}))
           sign (if (h/draw! (g/boolean)) "-" "")
           decimal (bigdec (str sign leading tail
                                (when (pos? scale) "e-" )
                                (when (pos? scale) scale)))
           row (with-open [conn (jdbc/connection "duckdb::memory:")]
                 (jdbc/fetch-one conn ["select ? n" decimal]))]
       (require! "duckdb/decimal/boundary-exact" decimal (:n row))))))

(defn- hugeint-boundary-roundtrips! []
  (run-property!
   "duckdb/hugeint-boundary-roundtrips"
   {:test-cases 24}
   (fn [_]
     (let [a (h/draw! (g/integer))
           b (h/draw! (g/integer))
           signed-upper (h/draw! (g/integer))
           signed-lower (h/draw! (g/integer))
           unsigned-upper (+ 9223372036854775808N
                             (h/draw! (g/integer)))
           unsigned-lower (+ 9223372036854775808N
                             (h/draw! (g/integer)))
           lower-modulus 18446744073709551616N
           signed-value (+ (*' signed-upper lower-modulus)
                           (mod signed-lower lower-modulus))
           unsigned-value (+ (*' unsigned-upper lower-modulus)
                             unsigned-lower)
           row (with-open [conn (jdbc/connection "duckdb::memory:")]
                 (jdbc/fetch-one
                  conn
                  [(str "select sum(v) total, "
                        "cast('" signed-value "' as HUGEINT) signed_value, "
                        "cast('" unsigned-value "' as UHUGEINT) unsigned_value "
                        "from (values (?::BIGINT), (?::BIGINT)) t(v)")
                   a b]))]
       (require! "duckdb/hugeint/sum-bigint" (+' a b) (:total row))
       (require! "duckdb/hugeint/signed-words" signed-value (:signed_value row))
       (require! "duckdb/hugeint/unsigned-words" unsigned-value (:unsigned_value row))))))

(defn- unsigned-scalar-roundtrips! []
  (run-property!
   "duckdb/unsigned-scalar-roundtrips"
   {:test-cases 32}
   (fn [_]
     (let [u8 (h/draw! (g/integer 0 255))
           u16 (h/draw! (g/integer 0 65535))
           u32 (h/draw! (g/integer 0 4294967295))
           ;; g/integer spans every signed 64-bit word. Interpreting that word
           ;; modulo 2^64 covers DuckDB's complete UBIGINT domain and shrinks
           ;; naturally toward the signed/unsigned boundary.
           u64 (mod (h/draw! (g/integer)) 18446744073709551616N)
           row (with-open [conn (jdbc/connection "duckdb::memory:")]
                 (jdbc/fetch-one
                  conn
                  (str "select " u8 "::UTINYINT u8, "
                       u16 "::USMALLINT u16, "
                       u32 "::UINTEGER u32, "
                       u64 "::UBIGINT u64")))]
       (require! "duckdb/unsigned/utinyint" u8 (:u8 row))
       (require! "duckdb/unsigned/usmallint" u16 (:u16 row))
       (require! "duckdb/unsigned/uinteger" u32 (:u32 row))
       (require! "duckdb/unsigned/ubigint" u64 (:u64 row))))))

(defn- multi-chunk-roundtrips! []
  (run-property!
   "duckdb/multi-chunk-roundtrips"
   {:test-cases 8}
   (fn [_]
     ;; DuckDB's standard vector size is 2,048. Every generated result crosses
     ;; at least one native chunk boundary while varying the final partial
     ;; chunk and the validity masks decoded on either side of that boundary.
     (let [row-count (h/draw! (g/integer 2049 7000))
           null-every (h/draw! (g/integer 2 257))
           rows (with-open [conn (jdbc/connection "duckdb::memory:")]
                  (jdbc/fetch
                   conn
                   (str "select i::BIGINT i, "
                        "case when i % " null-every " = 0 then NULL "
                        "else 'row-' || i::VARCHAR end s "
                        "from range(" row-count ") t(i) order by i")))]
       (require! "duckdb/multi-chunk/count" row-count (count rows))
       (doseq [[i row] (map-indexed vector rows)]
         (require! "duckdb/multi-chunk/index" i (:i row))
         (require! "duckdb/multi-chunk/value"
                   (when-not (zero? (rem i null-every)) (str "row-" i))
                   (:s row)))))))

(defn- appender-roundtrips! []
  (run-property!
   "duckdb/appender-roundtrips"
   {:test-cases 12}
   (fn [_]
     (let [generated
           (h/draw!
            (g/vector
             {:max-size 64}
             (g/tuple (g/integer)
                      (g/string {:max-size 32 :alphabet "abcXYZ09 -_lambda-λ😀\u0000"})
                      (g/boolean)
                      (g/bytes {:max-size 32})
                      (g/integer -999999999 999999999))))
           rows (mapv (fn [index [word text flag payload decimal-unscaled]]
                        [index (mod word 18446744073709551616N)
                         text flag payload
                         (java.math.BigDecimal/valueOf decimal-unscaled 2)])
                      (range) generated)
           expected (mapv (fn [[index u text flag payload decimal]]
                            [index u text flag (vec payload) decimal]) rows)
           conn (jdbc/connection "duckdb::memory:")
           handle (:handle (shim/driver-context (proto/connection conn) :duckdb))]
       (try
         (native/query-raw
          handle
          (str "create table app_prop (idx bigint, u ubigint, text varchar, "
               "flag boolean, payload blob, amount decimal(12,2))")
          [])
         (require! "duckdb/appender/count" (count rows)
                   (duckdb/append-rows!
                    conn
                    {:table "app_prop"
                     :columns ["idx" "u" "text" "flag" "payload" "amount"]
                     :max-rows 64}
                    rows))
         (let [actual (->> (:rows (native/query-raw
                                   handle
                                   (str "select idx, u, text, flag, payload, amount "
                                        "from app_prop order by idx")
                                   []))
                           (mapv (fn [row] (update row 4 vec))))]
           (require! "duckdb/appender/rows" expected actual))
         (require! "duckdb/appender/reject-lossy-decimal" true
                   (throws? #(duckdb/append-rows!
                              conn
                              {:table "app_prop"
                               :columns ["idx" "u" "text" "flag" "payload" "amount"]}
                              [[999 0 "lossy" true (byte-array []) (bigdec "0.001")]])))
         (finally
           (.close conn)))))))

(defn- appender-swarm! []
  (run-property!
   "duckdb/appender-swarm"
   {:test-cases 8 :stateful-step-count 16}
   (fn [_]
     (let [conn (jdbc/connection "duckdb::memory:")
           handle (:handle (shim/driver-context (proto/connection conn) :duckdb))]
       (try
         (native/query-raw handle "create table app_swarm (id bigint, value varchar)" [])
         (hs/run!
          {:initial-state {:conn conn :handle handle :model []}
           :rules
           [(hs/rule
             :append-batch
             (fn [{:keys [conn model] :as state}]
               (let [size (h/draw! (g/integer 1 5))
                     texts (h/draw! (g/vector {:size size}
                                              (g/string {:max-size 16
                                                         :alphabet "abcXYZ09-_"})))
                     start (count model)
                     rows (mapv vector (range start (+ start size)) texts)]
                 (require! "duckdb/appender-swarm/count" size
                           (duckdb/append-rows!
                            conn {:table "app_swarm" :columns ["id" "value"]
                                    :max-rows 5}
                            rows))
                 (assoc state :model (into model rows)))))
            (hs/rule
             :query
             (fn [{:keys [handle model] :as state}]
               (require! "duckdb/appender-swarm/query" model
                         (:rows (native/query-raw
                                 handle
                                 "select id, value from app_swarm order by id" [])))
               state))
            (hs/rule
             :reject-bad-width
             (fn [{:keys [conn] :as state}]
               (require! "duckdb/appender-swarm/bad-width" true
                         (throws? #(duckdb/append-rows!
                                    conn
                                    {:table "app_swarm" :columns ["id" "value"]}
                                    [[1]])))
               state))]
           :invariants
           [(hs/invariant
             :database-matches-model
             (fn [{:keys [handle model]}]
               (= model (:rows (native/query-raw
                                handle
                                "select id, value from app_swarm order by id" [])))))]})
         (finally
           (.close conn)))))))

(defn- lifecycle-swarm! []
  (run-property!
   "duckdb/lifecycle-swarm"
   {:test-cases 10 :stateful-step-count 12}
   (fn [_]
     (let [conn (jdbc/connection "duckdb::memory:")]
       (try
         (hs/run!
          {:initial-state {:conn conn :closed? false}
           :rules
           [(hs/rule
             :query
             (fn [{:keys [conn closed?] :as state}]
               (if closed?
                 (require! "duckdb/lifecycle/query-after-close" true
                           (throws? #(jdbc/fetch conn "select 1")))
                 (require! "duckdb/lifecycle/query-open" 1
                           (:n (jdbc/fetch-one conn "select 1 n"))))
               state))
            (hs/rule
             :close
             (fn [{:keys [conn] :as state}]
               (.close conn)
               (assoc state :closed? true)))
            (hs/rule
             :idempotent-close
             (fn [{:keys [conn] :as state}]
               (.close conn)
               (.close conn)
               (assoc state :closed? true)))]
           :invariants
           [(hs/invariant :state-shape #(boolean? (:closed? %)))]})
         (.close conn)
         (require! "duckdb/lifecycle/mandatory-use-after-close" true
                   (throws? #(jdbc/fetch conn "select 1")))
         (finally
           (.close conn)))))))

(defn- export-failure-cleanup-property! []
  (run-property!
   "duckdb/export-failure-cleanup"
   {:test-cases 16}
   (fn [_]
     (let [stage (h/draw! (g/sampled-from [:copy :oversize :read :delete]))
           conn (jdbc/connection "duckdb::memory:")
           handle (:handle (shim/driver-context (proto/connection conn) :duckdb))
           create-var (private-native-var 'create-export-staging!)
           execute-var (private-native-var 'execute-export-copy!)
           read-var #'posix/read-regular-file-bounded
           delete-var (private-native-var 'delete-staged-path!)
           original-create @create-var
           original-execute @execute-var
           original-read @read-var
           original-delete @delete-var
           staging (atom nil)
           replacements
           {create-var (fn [] (let [value (original-create)]
                                (reset! staging value) value))
            execute-var (if (= stage :copy)
                          (fn [& _] (throw (ex-info "injected COPY failure" {})))
                          original-execute)
            read-var (case stage
                       :oversize
                       (fn [_ maximum]
                         (throw (ex-info "injected byte limit"
                                         {:jdbc/sql-error true
                                          :type ::posix/byte-limit
                                          :actual-bytes (inc maximum)
                                          :maximum-bytes maximum})))
                       :read
                       (fn [& _] (throw (ex-info "injected read failure" {})))
                       original-read)
            delete-var (if (= stage :delete)
                         (fn [path]
                           (original-delete path)
                           (throw (ex-info "injected delete report" {})))
                         original-delete)}]
       (try
         (require! "duckdb/export-failure/must-fail" true
                   (with-redefs-fn
                     replacements
                     #(throws? (fn [] (native/query-parquet-bytes
                                       handle "select ? n" [42]
                                       {:format :parquet :max-rows 1
                                        :max-bytes 1048576})))))
         (require! "duckdb/export-failure/file-cleanup" false
                   (path-exists? (:file @staging)))
         (require! "duckdb/export-failure/directory-cleanup" false
                   (path-exists? (:directory @staging)))
         (finally
           (.close conn)))))))

(defn run-properties! []
  (println "DuckDB Hegel properties")
  (scalar-roundtrips!)
  (temporal-decimal-roundtrips!)
  (extended-temporal-uuid-roundtrips!)
  (decimal-boundary-roundtrips!)
  (hugeint-boundary-roundtrips!)
  (unsigned-scalar-roundtrips!)
  (multi-chunk-roundtrips!)
  (appender-roundtrips!)
  (appender-swarm!)
  (lifecycle-swarm!)
  (export-failure-cleanup-property!))
