(ns jdbc.duckdb.native
  "Owned libduckdb v1.5.5 binding: library resolution/loading, database and
  connection lifetime, and one-shot statement execution over the current
  data-chunk/vector C API. Application code should use jdbc.duckdb.

  Requiring this namespace never touches the network: the library is loaded
  from JOLT_DUCKDB_LIB or a deterministic installed-cache path, and if neither
  exists, native calls fail closed with an explicit error naming
  `jolt -M:setup-native` (jdbc.duckdb.install) rather than downloading
  anything."
  (:require [clojure.string :as str]
            [jdbc.duckdb.posix :as posix]
            [jdbc.proto :as proto]
            [jolt.ffi :as ffi]))

;; Jolt's protocol dispatch does not currently route modeled java.time and
;; BigDecimal values through clojure.jdbc's Object fallback. These are already
;; decoded user values, so make their result-set conversion explicitly the
;; identity operation.
(extend-protocol proto/ISQLResultSetReadColumn
  java.time.LocalDate
  (from-sql-type [this _conn _metadata _index] this)

  java.time.LocalDateTime
  (from-sql-type [this _conn _metadata _index] this)

  java.time.LocalTime
  (from-sql-type [this _conn _metadata _index] this)

  java.time.Instant
  (from-sql-type [this _conn _metadata _index] this)

  java.util.UUID
  (from-sql-type [this _conn _metadata _index] this)

  java.math.BigDecimal
  (from-sql-type [this _conn _metadata _index] this))

;; Modeled Jolt classes do not currently inherit clojure.jdbc's Object
;; protocol fallback. Preserve these values through the JDBC shim so the
;; driver-specific native binder below can encode them without lossy coercion.
(extend-protocol proto/ISQLType
  java.time.LocalDate
  (as-sql-type [this _conn] this)
  (set-stmt-parameter! [this _conn stmt index] (.setObject stmt index this))

  java.time.LocalDateTime
  (as-sql-type [this _conn] this)
  (set-stmt-parameter! [this _conn stmt index] (.setObject stmt index this))

  java.time.LocalTime
  (as-sql-type [this _conn] this)
  (set-stmt-parameter! [this _conn stmt index] (.setObject stmt index this))

  java.time.Instant
  (as-sql-type [this _conn] this)
  (set-stmt-parameter! [this _conn stmt index] (.setObject stmt index this))

  java.util.UUID
  (as-sql-type [this _conn] this)
  (set-stmt-parameter! [this _conn stmt index] (.setObject stmt index this))

  java.math.BigDecimal
  (as-sql-type [this _conn] this)
  (set-stmt-parameter! [this _conn stmt index] (.setObject stmt index this)))

(def version "1.5.5")

;; Official DuckDB v1.5.5 release assets (github.com/duckdb/duckdb/releases),
;; Linux glibc amd64/arm64 and the macOS universal binary. SHA-256 digests are
;; the values GitHub's release API reports for these exact assets, verified
;; independently against the locally cached linux-amd64 zip's own sha256sum
;; before being written here.
(def assets
  {[:linux "amd64"]
   {:name "libduckdb-linux-amd64.zip"
    :sha256 "1fb8ce388157d84a25abe685a8a2520bf00c00321821968e4bb398fd766e7abb"}
   [:linux "arm64"]
   {:name "libduckdb-linux-arm64.zip"
    :sha256 "abe4f6f005ee0b448a058322f4263584b4bd1b6faf7ab4637b79eeaf978f8e9c"}
   [:darwin "amd64"]
   {:name "libduckdb-osx-universal.zip"
    :sha256 "7b5b8915cc382d0708636fe6385c0cdad5a61c9ff8ba2638b3e2141640783155"}
   [:darwin "arm64"]
   {:name "libduckdb-osx-universal.zip"
    :sha256 "7b5b8915cc382d0708636fe6385c0cdad5a61c9ff8ba2638b3e2141640783155"}})

(defn- nonblank-env [name]
  (let [value (System/getenv name)]
    (when-not (str/blank? value) value)))

(defn platform []
  (let [os-name (str/lower-case (or (System/getProperty "os.name") ""))
        arch-name (str/lower-case (or (System/getProperty "os.arch") ""))
        os (cond
             (str/includes? os-name "linux") :linux
             (or (str/includes? os-name "mac") (str/includes? os-name "darwin")) :darwin
             :else nil)
        arch (cond
               (contains? #{"x86_64" "amd64" "x64"} arch-name) "amd64"
               (contains? #{"aarch64" "arm64"} arch-name) "arm64"
               :else nil)]
    (when-not (and os arch (get assets [os arch]))
      (throw (ex-info "jolt-duckdb has no native release for this platform"
                      {:os os-name :arch arch-name})))
    {:os os :arch arch :library-name (if (= :darwin os) "libduckdb.dylib" "libduckdb.so")}))

(defn cache-directory []
  (or (nonblank-env "JOLT_DUCKDB_CACHE_DIR")
      (let [root (or (nonblank-env "XDG_CACHE_HOME")
                     (str (System/getProperty "user.home") "/.cache"))]
        (str root "/jolt-duckdb/" version "/" (name (:os (platform))) "-" (:arch (platform))))))

(defn library-path []
  (or (nonblank-env "JOLT_DUCKDB_LIB")
      (str (cache-directory) "/" (:library-name (platform)))))

(defonce ^:private loaded-library (atom nil))

(defn ensure-loaded! []
  (or @loaded-library
      (locking loaded-library
        (or @loaded-library
            (let [path (library-path)]
              (when-not (.isFile (java.io.File. path))
                (throw (ex-info (str "libduckdb is not installed at " path
                                     "; run jolt -m jdbc.duckdb.install or set JOLT_DUCKDB_LIB")
                                {:path path :type ::library-missing})))
              (let [library (ffi/load-library path)]
                (reset! loaded-library library)
                library))))))

;; --- ABI -----------------------------------------------------------------
;; duckdb_result is a fixed-shape value struct (three idx_t/uint64 fields,
;; three pointer fields); the layout below only needs to be size/alignment
;; correct for duckdb_execute_prepared's out-param and duckdb_fetch_chunk's
;; by-value argument, both of which take a caller-owned pointer to the bytes.
(def ^:private result-layout
  (ffi/layout [:struct [[:column-count :uint64]
                        [:row-count :uint64]
                        [:rows-changed :uint64]
                        [:columns :pointer]
                        [:error-message :pointer]
                        [:internal-data :pointer]]]))

(def ^:private date-layout
  (ffi/layout [:struct [[:days :int32]]]))

(def ^:private timestamp-layout
  (ffi/layout [:struct [[:micros :int64]]]))

(def ^:private time-ns-layout
  (ffi/layout [:struct [[:nanos :int64]]]))

(def ^:private hugeint-layout
  (ffi/layout [:struct [[:lower :uint64]
                        [:upper :int64]]]))

(def ^:private uhugeint-layout
  (ffi/layout [:struct [[:lower :uint64]
                        [:upper :uint64]]]))

(def ^:private decimal-layout
  (ffi/layout [:struct [[:width :uint8]
                        [:scale :uint8]
                        [:value [:struct [[:lower :uint64]
                                          [:upper :int64]]]]]]))

(ffi/defcfn duckdb-create-config "duckdb_create_config" [:pointer] :int)
(ffi/defcfn duckdb-set-config "duckdb_set_config" [:pointer :string :string] :int)
(ffi/defcfn duckdb-destroy-config "duckdb_destroy_config" [:pointer] :void)

;; :blocking (collect-safe) foreign procedures cannot take :string arguments
;; directly (Chez rejects a string argument on a __collect_safe procedure), so
;; the path/query arguments here are :pointer and manually converted with
;; ffi/with-c-string at the call sites below.
(ffi/defcfn duckdb-open-ext "duckdb_open_ext" [:pointer :pointer :pointer :pointer] :int :blocking)
(ffi/defcfn duckdb-close "duckdb_close" [:pointer] :void :blocking)
(ffi/defcfn duckdb-connect "duckdb_connect" [:pointer :pointer] :int :blocking)
(ffi/defcfn duckdb-disconnect "duckdb_disconnect" [:pointer] :void :blocking)
(ffi/defcfn duckdb-free "duckdb_free" [:pointer] :void)

(ffi/defcfn duckdb-prepare "duckdb_prepare" [:pointer :pointer :pointer] :int :blocking)
(ffi/defcfn duckdb-destroy-prepare "duckdb_destroy_prepare" [:pointer] :void :blocking)
(ffi/defcfn duckdb-prepare-error "duckdb_prepare_error" [:pointer] :string)

(ffi/defcfn duckdb-bind-null "duckdb_bind_null" [:pointer :uint64] :int)
(ffi/defcfn duckdb-bind-boolean "duckdb_bind_boolean" [:pointer :uint64 :uint8] :int)
(ffi/defcfn duckdb-bind-int64 "duckdb_bind_int64" [:pointer :uint64 :int64] :int)
(ffi/defcfn duckdb-bind-double "duckdb_bind_double" [:pointer :uint64 :double] :int)
(ffi/defcfn duckdb-bind-date
  "duckdb_bind_date"
  [:pointer :uint64 [:by-value [:struct [[:days :int32]]]]]
  :int)
(ffi/defcfn duckdb-bind-timestamp
  "duckdb_bind_timestamp"
  [:pointer :uint64 [:by-value [:struct [[:micros :int64]]]]]
  :int)
(ffi/defcfn duckdb-bind-timestamp-tz
  "duckdb_bind_timestamp_tz"
  [:pointer :uint64 [:by-value [:struct [[:micros :int64]]]]]
  :int)
(ffi/defcfn duckdb-bind-decimal
  "duckdb_bind_decimal"
  [:pointer :uint64
   [:by-value [:struct [[:width :uint8]
                        [:scale :uint8]
                        [:value [:struct [[:lower :uint64]
                                          [:upper :int64]]]]]]]]
  :int)
(ffi/defcfn duckdb-bind-varchar "duckdb_bind_varchar" [:pointer :uint64 :string] :int)
(ffi/defcfn duckdb-bind-blob "duckdb_bind_blob" [:pointer :uint64 :pointer :uint64] :int)
(ffi/defcfn duckdb-bind-value "duckdb_bind_value" [:pointer :uint64 :pointer] :int)
(ffi/defcfn duckdb-create-time-ns
  "duckdb_create_time_ns"
  [[:by-value [:struct [[:nanos :int64]]]]]
  :pointer)
(ffi/defcfn duckdb-create-timestamp-s
  "duckdb_create_timestamp_s"
  [[:by-value [:struct [[:seconds :int64]]]]]
  :pointer)
(ffi/defcfn duckdb-create-timestamp-ms
  "duckdb_create_timestamp_ms"
  [[:by-value [:struct [[:millis :int64]]]]]
  :pointer)
(ffi/defcfn duckdb-create-timestamp-ns
  "duckdb_create_timestamp_ns"
  [[:by-value [:struct [[:nanos :int64]]]]]
  :pointer)
(ffi/defcfn duckdb-create-timestamp-tz
  "duckdb_create_timestamp_tz"
  [[:by-value [:struct [[:micros :int64]]]]]
  :pointer)
(ffi/defcfn duckdb-create-decimal
  "duckdb_create_decimal"
  [[:by-value [:struct [[:width :uint8]
                        [:scale :uint8]
                        [:value [:struct [[:lower :uint64]
                                          [:upper :int64]]]]]]]]
  :pointer)
(ffi/defcfn duckdb-create-uuid
  "duckdb_create_uuid"
  [[:by-value [:struct [[:lower :uint64]
                        [:upper :uint64]]]]]
  :pointer)
(ffi/defcfn duckdb-destroy-value "duckdb_destroy_value" [:pointer] :void)

;; Row-wise Appender API (DuckDB 1.5.5). The appender itself is an owned
;; pointer and duckdb_appender_destroy takes pointer-to-pointer ownership.
(ffi/defcfn duckdb-appender-create
  "duckdb_appender_create" [:pointer :string :string :pointer] :int)
(ffi/defcfn duckdb-appender-add-column
  "duckdb_appender_add_column" [:pointer :string] :int)
(ffi/defcfn duckdb-appender-column-count
  "duckdb_appender_column_count" [:pointer] :uint64)
(ffi/defcfn duckdb-appender-column-type
  "duckdb_appender_column_type" [:pointer :uint64] :pointer)
(ffi/defcfn duckdb-get-type-id "duckdb_get_type_id" [:pointer] :int32)
(ffi/defcfn duckdb-appender-error "duckdb_appender_error" [:pointer] :string)
(ffi/defcfn duckdb-appender-clear "duckdb_appender_clear" [:pointer] :int)
(ffi/defcfn duckdb-appender-close "duckdb_appender_close" [:pointer] :int :blocking)
(ffi/defcfn duckdb-appender-destroy "duckdb_appender_destroy" [:pointer] :int :blocking)
(ffi/defcfn duckdb-appender-end-row "duckdb_appender_end_row" [:pointer] :int)
(ffi/defcfn duckdb-append-null "duckdb_append_null" [:pointer] :int)
(ffi/defcfn duckdb-append-bool "duckdb_append_bool" [:pointer :uint8] :int)
(ffi/defcfn duckdb-append-int8 "duckdb_append_int8" [:pointer :int8] :int)
(ffi/defcfn duckdb-append-int16 "duckdb_append_int16" [:pointer :int16] :int)
(ffi/defcfn duckdb-append-int32 "duckdb_append_int32" [:pointer :int32] :int)
(ffi/defcfn duckdb-append-int64 "duckdb_append_int64" [:pointer :int64] :int)
(ffi/defcfn duckdb-append-hugeint
  "duckdb_append_hugeint"
  [:pointer [:by-value [:struct [[:lower :uint64] [:upper :int64]]]]] :int)
(ffi/defcfn duckdb-append-uint8 "duckdb_append_uint8" [:pointer :uint8] :int)
(ffi/defcfn duckdb-append-uint16 "duckdb_append_uint16" [:pointer :uint16] :int)
(ffi/defcfn duckdb-append-uint32 "duckdb_append_uint32" [:pointer :uint32] :int)
(ffi/defcfn duckdb-append-uint64 "duckdb_append_uint64" [:pointer :uint64] :int)
(ffi/defcfn duckdb-append-uhugeint
  "duckdb_append_uhugeint"
  [:pointer [:by-value [:struct [[:lower :uint64] [:upper :uint64]]]]] :int)
(ffi/defcfn duckdb-append-double "duckdb_append_double" [:pointer :double] :int)
(ffi/defcfn duckdb-append-date
  "duckdb_append_date" [:pointer [:by-value [:struct [[:days :int32]]]]] :int)
(ffi/defcfn duckdb-append-time
  "duckdb_append_time" [:pointer [:by-value [:struct [[:micros :int64]]]]] :int)
(ffi/defcfn duckdb-append-timestamp
  "duckdb_append_timestamp" [:pointer [:by-value [:struct [[:micros :int64]]]]] :int)
(ffi/defcfn duckdb-append-varchar-length
  "duckdb_append_varchar_length" [:pointer :pointer :uint64] :int)
(ffi/defcfn duckdb-append-blob "duckdb_append_blob" [:pointer :pointer :uint64] :int)
(ffi/defcfn duckdb-append-value "duckdb_append_value" [:pointer :pointer] :int)

(ffi/defcfn duckdb-execute-prepared "duckdb_execute_prepared" [:pointer :pointer] :int :blocking)
(ffi/defcfn duckdb-destroy-result "duckdb_destroy_result" [:pointer] :void :blocking)
(ffi/defcfn duckdb-result-error "duckdb_result_error" [:pointer] :string)
(ffi/defcfn duckdb-column-count "duckdb_column_count" [:pointer] :uint64)
(ffi/defcfn duckdb-column-name "duckdb_column_name" [:pointer :uint64] :string)
(ffi/defcfn duckdb-column-type "duckdb_column_type" [:pointer :uint64] :int32)
(ffi/defcfn duckdb-column-logical-type "duckdb_column_logical_type" [:pointer :uint64] :pointer)
(ffi/defcfn duckdb-decimal-width "duckdb_decimal_width" [:pointer] :uint8)
(ffi/defcfn duckdb-decimal-scale "duckdb_decimal_scale" [:pointer] :uint8)
(ffi/defcfn duckdb-decimal-internal-type "duckdb_decimal_internal_type" [:pointer] :int32)
(ffi/defcfn duckdb-destroy-logical-type "duckdb_destroy_logical_type" [:pointer] :void)
(ffi/defcfn duckdb-rows-changed "duckdb_rows_changed" [:pointer] :uint64)

;; duckdb_fetch_chunk and duckdb_result_return_type take the duckdb_result BY
;; VALUE; the aggregate descriptor must be inlined here rather than
;; referencing result-layout, since the defcfn/foreign-fn macros require
;; literal signature data. The runtime call is still just a pointer to the
;; struct bytes (result-ptr below), same as every other duckdb_result-taking
;; function here.
(ffi/defcfn duckdb-result-return-type
  "duckdb_result_return_type"
  [[:by-value [:struct [[:column-count :uint64]
                        [:row-count :uint64]
                        [:rows-changed :uint64]
                        [:columns :pointer]
                        [:error-message :pointer]
                        [:internal-data :pointer]]]]]
  :int32)

(ffi/defcfn duckdb-fetch-chunk
  "duckdb_fetch_chunk"
  [[:by-value [:struct [[:column-count :uint64]
                        [:row-count :uint64]
                        [:rows-changed :uint64]
                        [:columns :pointer]
                        [:error-message :pointer]
                        [:internal-data :pointer]]]]]
  :pointer :blocking)

;; Cheap, non-blocking vector/chunk accessors: pointer reads with no I/O.
(ffi/defcfn duckdb-data-chunk-get-size "duckdb_data_chunk_get_size" [:pointer] :uint64)
(ffi/defcfn duckdb-data-chunk-get-vector "duckdb_data_chunk_get_vector" [:pointer :uint64] :pointer)
(ffi/defcfn duckdb-vector-get-data "duckdb_vector_get_data" [:pointer] :pointer)
(ffi/defcfn duckdb-vector-get-validity "duckdb_vector_get_validity" [:pointer] :pointer)
(ffi/defcfn duckdb-destroy-data-chunk "duckdb_destroy_data_chunk" [:pointer] :void :blocking)

(def ^:private DUCKDB-SUCCESS 0)

(defn- sql-ex
  ([message data]
   (ex-info message (assoc data :jdbc/sql-error true)))
  ([message data cause]
   (ex-info message (assoc data :jdbc/sql-error true) cause)))

;; --- config / open / connect / close --------------------------------------

(defn- set-config! [cfg option-name value]
  (let [rc (duckdb-set-config cfg option-name value)]
    (when-not (= DUCKDB-SUCCESS rc)
      (throw (sql-ex (str "duckdb_set_config failed for " option-name)
                     {:name option-name :rc rc})))))

(defn- destroy-config! [cfg]
  (when-not (ffi/null? cfg)
    (ffi/with-out [p :pointer]
      (ffi/write p :pointer cfg 0)
      (duckdb-destroy-config p))))

;; No hidden extension autoinstall/autoload, and no community extensions:
;; a query that names an unknown or community extension fails instead of
;; reaching the network.
(defn- create-config! []
  (let [cfg (ffi/with-out [cfgp :pointer]
              (ffi/write cfgp :pointer ffi/null 0)
              (let [rc (duckdb-create-config cfgp)]
                (when-not (= DUCKDB-SUCCESS rc)
                  (throw (sql-ex "duckdb_create_config failed" {:rc rc}))))
              (ffi/read cfgp :pointer))]
    (when (ffi/null? cfg)
      (throw (sql-ex "duckdb_create_config returned a null config" {})))
    (try
      (set-config! cfg "autoinstall_known_extensions" "false")
      (set-config! cfg "autoload_known_extensions" "false")
      (set-config! cfg "allow_community_extensions" "false")
      cfg
      (catch Throwable t
        (destroy-config! cfg)
        (throw t)))))

(defn- close-database! [db]
  (when-not (ffi/null? db)
    (ffi/with-out [p :pointer]
      (ffi/write p :pointer db 0)
      (duckdb-close p))))

(defn- open-database! [path]
  (let [cfg (create-config!)]
    (try
      (ffi/with-c-string [path-ptr path]
        (ffi/with-out [dbp :pointer]
          (ffi/write dbp :pointer ffi/null 0)
          (ffi/with-out [errp :pointer]
            (ffi/write errp :pointer ffi/null 0)
            (let [rc (duckdb-open-ext path-ptr dbp cfg errp)
                  db (ffi/read dbp :pointer)
                  err-ptr (ffi/read errp :pointer)]
              (if (and (= DUCKDB-SUCCESS rc) (not (ffi/null? db)))
                (do (when-not (ffi/null? err-ptr) (duckdb-free err-ptr))
                    db)
                (let [msg (if (ffi/null? err-ptr)
                            "duckdb_open_ext failed"
                            (ffi/ptr->string err-ptr))]
                  (when-not (ffi/null? err-ptr) (duckdb-free err-ptr))
                  (when-not (ffi/null? db) (close-database! db))
                  (throw (sql-ex (str "duckdb open failed: " path " — " msg) {:path path}))))))))
      (finally (destroy-config! cfg)))))

(defn- disconnect! [conn]
  (when-not (ffi/null? conn)
    (ffi/with-out [p :pointer]
      (ffi/write p :pointer conn 0)
      (duckdb-disconnect p))))

(defn- connect! [db]
  (ffi/with-out [connp :pointer]
    (ffi/write connp :pointer ffi/null 0)
    (let [rc (duckdb-connect db connp)
          conn (ffi/read connp :pointer)]
      (if (and (= DUCKDB-SUCCESS rc) (not (ffi/null? conn)))
        conn
        (do (disconnect! conn)
            (throw (sql-ex "duckdb_connect failed" {:rc rc})))))))

(defrecord DuckdbHandle [db conn closed? lock])

(defn open!
  "Open `path` (a filesystem path, or \":memory:\") and return a single-owner,
  fail-closed handle. Extension autoinstall/autoload and community extensions
  are disabled unconditionally."
  [path]
  (ensure-loaded!)
  (let [db (open-database! path)]
    (try
      (let [conn (connect! db)]
        (->DuckdbHandle db conn (atom false) (Object.)))
      (catch Throwable t
        (close-database! db)
        (throw t)))))

(defn close! [handle]
  (locking (:lock handle)
    (when (compare-and-set! (:closed? handle) false true)
      (try
        (disconnect! (:conn handle))
        (finally (close-database! (:db handle))))))
  nil)

(defn- live-conn! [handle]
  (when @(:closed? handle)
    (throw (sql-ex "duckdb handle is closed" {:db.duckdb/closed true})))
  (:conn handle))

;; --- bind ------------------------------------------------------------------

(defn- bind-blob! [stmt i v]
  (let [n (alength v)]
    (if (zero? n)
      (duckdb-bind-blob stmt i ffi/null 0)
      (let [ptr (ffi/alloc n)]
        (try
          (ffi/write-array ptr v)
          (duckdb-bind-blob stmt i ptr n)
          (finally (ffi/free ptr)))))))

(defn- raw-decimal-parts [v]
  ;; Current Jolt models BigDecimal as an exact value but does not yet expose
  ;; scale()/unscaledValue(). Its canonical string is sufficient to recover
  ;; both, including scientific notation and preserved trailing zeroes.
  (let [[_ sign integer fraction exponent]
        (re-matches #"([+-]?)([0-9]+)(?:\.([0-9]+))?(?:[eE]([+-]?[0-9]+))?"
                    (str v))]
    (when-not integer
      (throw (sql-ex "invalid BigDecimal representation" {:value (str v)})))
    (let [fraction (or fraction "")
          exponent (if exponent (parse-long exponent) 0)
          raw-digits (str integer fraction)
          initial-scale (- (count fraction) exponent)
          [digits scale] (if (neg? initial-scale)
                           [(str raw-digits
                                 (apply str (repeat (- initial-scale) "0")))
                            0]
                           [raw-digits initial-scale])
          significant (str/replace digits #"^0+(?=.)" "")
          width (max 1 scale (count significant))
          unscaled (*' (if (= sign "-") -1 1) (bigint digits))]
      {:width width :scale scale :unscaled unscaled})))

(defn- decimal-parts [v]
  (let [{:keys [width scale] :as parts} (raw-decimal-parts v)]
    (when (or (> width 38) (> scale 38))
      (throw (sql-ex "DuckDB DECIMAL bind exceeds maximum width 38"
                     {:value (str v) :width width :scale scale})))
    parts))

(defn- bind-decimal! [stmt i v]
  (let [{:keys [width scale unscaled]} (decimal-parts v)
        base 18446744073709551616N
        lower (mod unscaled base)
        upper (quot (- unscaled lower) base)]
    (ffi/with-layout [decimal decimal-layout]
      (ffi/write decimal :uint8 width 0)
      (ffi/write decimal :uint8 scale 1)
      (ffi/write decimal :uint64 lower 8)
      (ffi/write decimal :int64 upper 16)
      (duckdb-bind-decimal stmt i decimal))))

(defn- bind-date! [stmt i v]
  (let [days (.toEpochDay v)]
    (when (or (< days -2147483648) (> days 2147483647))
      (throw (sql-ex "DuckDB DATE bind is outside the int32 day range"
                     {:index i :epoch-day days})))
    (ffi/with-layout [date date-layout]
      (ffi/write date :int32 days 0)
      (duckdb-bind-date stmt i date))))

(defn- bind-timestamp! [stmt i v]
  (let [seconds (.toEpochSecond v java.time.ZoneOffset/UTC)
        ;; DuckDB TIMESTAMP is microsecond precision. Reject rather than
        ;; silently truncate a modeled LocalDateTime with finer precision.
        nanos (.getNano v)]
    (when-not (zero? (rem nanos 1000))
      (throw (sql-ex "DuckDB TIMESTAMP bind requires microsecond precision"
                     {:index i :nanoseconds nanos})))
    (let [micros (+ (*' seconds 1000000) (quot nanos 1000))]
      ;; DuckDB reserves both int64 endpoints for timestamp infinities.
      (when (or (<= micros -9223372036854775808N)
                (>= micros 9223372036854775807N))
        (throw (sql-ex "DuckDB TIMESTAMP bind is outside the finite int64 microsecond range"
                       {:index i :value (str v)})))
      (ffi/with-layout [timestamp timestamp-layout]
        (ffi/write timestamp :int64 micros 0)
        (duckdb-bind-timestamp stmt i timestamp)))))

(defn- destroy-value! [value]
  (when-not (ffi/null? value)
    (ffi/with-out [p :pointer]
      (ffi/write p :pointer value 0)
      (duckdb-destroy-value p))))

(defn- bind-owned-value! [stmt i value]
  (when (ffi/null? value)
    (throw (sql-ex "DuckDB value construction failed" {:index i})))
  (try
    (duckdb-bind-value stmt i value)
    (finally
      (destroy-value! value))))

(defn- bind-time! [stmt i v]
  ;; LocalTime is nanosecond precise, and DuckDB 1.5.5's typed value API has a
  ;; matching TIME_NS representation. The older duckdb_bind_time entry point is
  ;; only microsecond precise and would silently narrow valid host values.
  (let [nanos (.toNanoOfDay v)]
    (ffi/with-layout [time time-ns-layout]
      (ffi/write-field time time-ns-layout :nanos nanos)
      (bind-owned-value! stmt i (duckdb-create-time-ns time)))))

(defn- bind-instant! [stmt i v]
  (let [seconds (.getEpochSecond v)
        nanos (.getNano v)]
    (when-not (zero? (rem nanos 1000))
      (throw (sql-ex "DuckDB TIMESTAMP_TZ bind requires microsecond precision"
                     {:index i :nanoseconds nanos})))
    (let [micros (+ (*' seconds 1000000) (quot nanos 1000))]
      (when (or (< micros -9223372036854775807N)
                (> micros 9223372036854775806N))
        (throw (sql-ex "DuckDB TIMESTAMP_TZ bind is outside the finite int64 microsecond range"
                       {:index i :value (str v)})))
      (ffi/with-layout [timestamp timestamp-layout]
        (ffi/write-field timestamp timestamp-layout :micros micros)
        (duckdb-bind-timestamp-tz stmt i timestamp)))))

(defn- unsigned-word [signed]
  (mod signed 18446744073709551616N))

(defn- bind-uuid! [stmt i v]
  ;; duckdb_create_uuid consumes the natural unsigned UUID halves. Using the
  ;; typed value API is essential: duckdb_bind_uhugeint would erase UUID's
  ;; logical type even though the bits happen to fit the same two-word struct.
  (ffi/with-layout [uuid uhugeint-layout]
    (ffi/write-field uuid uhugeint-layout :lower
                     (unsigned-word (.getLeastSignificantBits v)))
    (ffi/write-field uuid uhugeint-layout :upper
                     (unsigned-word (.getMostSignificantBits v)))
    (bind-owned-value! stmt i (duckdb-create-uuid uuid))))

(defn- bind-params! [stmt params]
  (loop [i 1 ps (seq params)]
    (when ps
      (let [v (first ps)
            rc (cond
                 (nil? v)     (duckdb-bind-null stmt i)
                 (boolean? v) (duckdb-bind-boolean stmt i (if v 1 0))
                 (integer? v) (duckdb-bind-int64 stmt i (long v))
                 (instance? java.time.LocalDate v) (bind-date! stmt i v)
                 (instance? java.time.LocalDateTime v) (bind-timestamp! stmt i v)
                 (instance? java.time.LocalTime v) (bind-time! stmt i v)
                 (instance? java.time.Instant v) (bind-instant! stmt i v)
                 (instance? java.util.UUID v) (bind-uuid! stmt i v)
                 (decimal? v) (bind-decimal! stmt i v)
                 (number? v)  (duckdb-bind-double stmt i (double v))
                 (string? v)  (duckdb-bind-varchar stmt i v)
                 (bytes? v)   (bind-blob! stmt i v)
                 :else
                 (throw (sql-ex (str "unsupported DuckDB bind parameter type: " (class v))
                                {:index i})))]
        (when-not (= DUCKDB-SUCCESS rc)
          (throw (sql-ex (str "duckdb bind failed at param " i) {:rc rc :index i})))
        (recur (inc i) (next ps))))))

;; --- prepare / destroy -------------------------------------------------------

(defn- destroy-prepare! [stmt]
  (when-not (ffi/null? stmt)
    (ffi/with-out [p :pointer]
      (ffi/write p :pointer stmt 0)
      (duckdb-destroy-prepare p))))

(defn- prepare! [conn sql]
  (ffi/with-c-string [sql-ptr sql]
    (ffi/with-out [stmtp :pointer]
      (ffi/write stmtp :pointer ffi/null 0)
      (let [rc (duckdb-prepare conn sql-ptr stmtp)
            stmt (ffi/read stmtp :pointer)]
        (if (and (= DUCKDB-SUCCESS rc) (not (ffi/null? stmt)))
          stmt
          (let [msg (or (and (not (ffi/null? stmt)) (duckdb-prepare-error stmt))
                        "duckdb_prepare failed")]
            (destroy-prepare! stmt)
            (throw (sql-ex (str "duckdb prepare failed: " msg " — " sql) {}))))))))

;; --- decode ------------------------------------------------------------------
;; DUCKDB_TYPE values (duckdb.h); only the types this driver supports.
(def ^:private TY-BOOLEAN 1) (def ^:private TY-TINYINT 2) (def ^:private TY-SMALLINT 3)
(def ^:private TY-INTEGER 4) (def ^:private TY-BIGINT 5)
(def ^:private TY-UTINYINT 6) (def ^:private TY-USMALLINT 7)
(def ^:private TY-UINTEGER 8) (def ^:private TY-UBIGINT 9)
(def ^:private TY-HUGEINT 16) (def ^:private TY-UHUGEINT 32)
(def ^:private TY-FLOAT 10) (def ^:private TY-DOUBLE 11)
(def ^:private TY-TIMESTAMP 12) (def ^:private TY-DATE 13)
(def ^:private TY-TIME 14)
(def ^:private TY-TIMESTAMP-S 20) (def ^:private TY-TIMESTAMP-MS 21)
(def ^:private TY-TIMESTAMP-NS 22) (def ^:private TY-UUID 27)
(def ^:private TY-TIMESTAMP-TZ 31) (def ^:private TY-TIME-NS 39)
(def ^:private TY-VARCHAR 17) (def ^:private TY-BLOB 18)
(def ^:private TY-DECIMAL 19)

(defn- decode-bool [ptr row] (not (zero? (ffi/read ptr :uint8 row))))
(defn- decode-tinyint [ptr row] (ffi/read ptr :int8 row))
(defn- decode-smallint [ptr row] (ffi/read ptr :int16 (* row 2)))
(defn- decode-integer [ptr row] (ffi/read ptr :int32 (* row 4)))
(defn- decode-bigint [ptr row] (ffi/read ptr :int64 (* row 8)))
(defn- decode-utinyint [ptr row] (ffi/read ptr :uint8 row))
(defn- decode-usmallint [ptr row] (ffi/read ptr :uint16 (* row 2)))
(defn- decode-uinteger [ptr row] (ffi/read ptr :uint32 (* row 4)))
(defn- decode-ubigint [ptr row] (ffi/read ptr :uint64 (* row 8)))
(def ^:private TWO-TO-64 18446744073709551616N)

;; DuckDB's official C ABI represents both 128-bit integer vectors as two
;; little-endian 64-bit words. HUGEINT's upper word is signed while
;; UHUGEINT's is unsigned; exact integer arithmetic preserves the complete
;; signed/unsigned domains without routing through DuckDB's lossy double
;; conversion helpers.
(defn- decode-hugeint [ptr row]
  (let [value-ptr (+ ptr (* row (ffi/layout-size hugeint-layout)))
        lower (ffi/read-field value-ptr hugeint-layout :lower)
        upper (ffi/read-field value-ptr hugeint-layout :upper)]
    (+ (*' upper TWO-TO-64) lower)))

(defn- decode-uhugeint [ptr row]
  (let [value-ptr (+ ptr (* row (ffi/layout-size uhugeint-layout)))
        lower (ffi/read-field value-ptr uhugeint-layout :lower)
        upper (ffi/read-field value-ptr uhugeint-layout :upper)]
    (+ (*' upper TWO-TO-64) lower)))
(defn- decode-float [ptr row] (ffi/read ptr :float (* row 4)))
(defn- decode-double [ptr row] (ffi/read ptr :double (* row 8)))
(defn- decode-date [ptr row]
  (java.time.LocalDate/ofEpochDay (ffi/read ptr :int32 (* row 4))))

(def ^:private NANOS-PER-DAY 86400000000000)
(def ^:private MIN-I64 -9223372036854775808)
(def ^:private MAX-I64 9223372036854775807)

(defn- finite-timestamp-value! [value type row]
  ;; DuckDB reserves the two int64 endpoints for -infinity/+infinity for every
  ;; timestamp precision. java.time has no lossless infinity representation.
  (when (or (= value MIN-I64) (= value MAX-I64))
    (throw (sql-ex "DuckDB infinite timestamp cannot be represented by java.time"
                   {:type type :row row :value value})))
  value)

;; Stock Jolt 0.8.34 can narrow the dividend in compiled Math/floorMod.
;; mod keeps the full epoch and gives a positive remainder before 1970.
(defn- local-date-time-from-units [value units-per-second nanos-per-unit type row]
  (let [value (finite-timestamp-value! value type row)
        seconds (Math/floorDiv value units-per-second)
        nanos (* (mod value units-per-second) nanos-per-unit)]
    (try
      (java.time.LocalDateTime/ofEpochSecond seconds nanos java.time.ZoneOffset/UTC)
      (catch Throwable t
        (throw (sql-ex "DuckDB timestamp is outside java.time.LocalDateTime's finite range"
                       {:type type :row row :value value}))))))

(defn- instant-from-micros [value row]
  (let [value (finite-timestamp-value! value TY-TIMESTAMP-TZ row)
        seconds (Math/floorDiv value 1000000)
        nanos (* (mod value 1000000) 1000)]
    (try
      (java.time.Instant/ofEpochSecond seconds nanos)
      (catch Throwable t
        (throw (sql-ex "DuckDB TIMESTAMP_TZ is outside java.time.Instant's finite range"
                       {:type TY-TIMESTAMP-TZ :row row :value value}))))))

(defn- decode-timestamp [ptr row]
  (local-date-time-from-units (ffi/read ptr :int64 (* row 8))
                              1000000 1000 TY-TIMESTAMP row))
(defn- decode-timestamp-s [ptr row]
  (local-date-time-from-units (ffi/read ptr :int64 (* row 8))
                              1 1000000000 TY-TIMESTAMP-S row))
(defn- decode-timestamp-ms [ptr row]
  (local-date-time-from-units (ffi/read ptr :int64 (* row 8))
                              1000 1000000 TY-TIMESTAMP-MS row))
(defn- decode-timestamp-ns [ptr row]
  (local-date-time-from-units (ffi/read ptr :int64 (* row 8))
                              1000000000 1 TY-TIMESTAMP-NS row))
(defn- decode-timestamp-tz [ptr row]
  (instant-from-micros (ffi/read ptr :int64 (* row 8)) row))

(defn- local-time-from-nanos [nanos type row]
  (when (or (neg? nanos) (>= nanos NANOS-PER-DAY))
    (throw (sql-ex "DuckDB TIME value is outside one civil day"
                   {:type type :row row :value nanos})))
  (java.time.LocalTime/ofNanoOfDay nanos))

(defn- decode-time [ptr row]
  (local-time-from-nanos (*' (ffi/read ptr :int64 (* row 8)) 1000)
                         TY-TIME row))
(defn- decode-time-ns [ptr row]
  (local-time-from-nanos (ffi/read ptr :int64 (* row 8)) TY-TIME-NS row))

(defn- unsigned-to-signed-word [word]
  (if (>= word 9223372036854775808N)
    (- word 18446744073709551616N)
    word))

(defn- decode-uuid [ptr row]
  ;; DuckDB stores UUID in HUGEINT physical vectors with the upper word's sign
  ;; bit flipped so signed HUGEINT ordering matches unsigned UUID ordering.
  ;; BaseUUID::ToUHugeint/FromUHugeint expose the natural UUID words at the C
  ;; value API; undoing that flip here produces java.util.UUID's two signed
  ;; constructor words without a string or floating-point conversion.
  (let [value-ptr (+ ptr (* row (ffi/layout-size hugeint-layout)))
        lower (ffi/read-field value-ptr hugeint-layout :lower)
        stored-upper (ffi/read-field value-ptr hugeint-layout :upper)
        natural-upper (+ stored-upper 9223372036854775808N)]
    (java.util.UUID. (unsigned-to-signed-word natural-upper)
                     (unsigned-to-signed-word lower))))

;; duckdb_string_t is a 16-byte union: a uint32 length, then either 12 inline
;; data bytes (length <= 12) or a 4-byte prefix followed by an 8-byte
;; out-of-line char* (length > 12). Reading it directly avoids binding the
;; by-value duckdb_string_t_length/duckdb_string_t_data helpers.
(defn- string-t-length+addr [ptr row]
  (let [off (* row 16)
        length (ffi/read ptr :uint32 off)]
    [length (if (<= length 12)
              (+ ptr off 4)
              (ffi/read ptr :pointer (+ off 8)))]))

(defn- decode-varchar [ptr row]
  (let [[length addr] (string-t-length+addr ptr row)]
    (ffi/read-bytes addr length)))

(defn- decode-blob [ptr row]
  (let [[length addr] (string-t-length+addr ptr row)]
    (ffi/read-array addr length)))

(defn- destroy-logical-type! [logical-type]
  (when-not (ffi/null? logical-type)
    (ffi/with-out [p :pointer]
      (ffi/write p :pointer logical-type 0)
      (duckdb-destroy-logical-type p))))

(defn- decimal-string [unscaled scale]
  (if (zero? scale)
    (str unscaled)
    (let [negative? (neg? unscaled)
          digits (str (if negative? (- unscaled) unscaled))
          padded (str (apply str (repeat (max 0 (- (inc scale) (count digits))) "0"))
                      digits)
          split (- (count padded) scale)]
      (str (when negative? "-")
           (subs padded 0 split) "." (subs padded split)))))

(defn- decimal-decoder [result-ptr column]
  (let [logical-type (duckdb-column-logical-type result-ptr column)]
    (when (ffi/null? logical-type)
      (throw (sql-ex "duckdb_column_logical_type returned null for DECIMAL"
                     {:column column})))
    (try
      (let [scale (duckdb-decimal-scale logical-type)
            internal-type (duckdb-decimal-internal-type logical-type)
            read-unscaled
            (case internal-type
              3 (fn [ptr row] (ffi/read ptr :int16 (* row 2)))
              4 (fn [ptr row] (ffi/read ptr :int32 (* row 4)))
              5 (fn [ptr row] (ffi/read ptr :int64 (* row 8)))
              16 (fn [ptr row]
                   (let [offset (* row 16)
                         lower (ffi/read ptr :uint64 offset)
                         upper (ffi/read ptr :int64 (+ offset 8))]
                     (+ (*' upper 18446744073709551616N) lower)))
              (throw (sql-ex (str "unsupported DuckDB DECIMAL physical type: " internal-type)
                             {:type TY-DECIMAL :internal-type internal-type
                              :column column})))]
        (fn [ptr row]
          (bigdec (decimal-string (read-unscaled ptr row) scale))))
      (finally
        (destroy-logical-type! logical-type)))))

(defn- decoder-for [result-ptr column type]
  (case type
    1  decode-bool
    2  decode-tinyint
    3  decode-smallint
    4  decode-integer
    5  decode-bigint
    6  decode-utinyint
    7  decode-usmallint
    8  decode-uinteger
    9  decode-ubigint
    16 decode-hugeint
    32 decode-uhugeint
    10 decode-float
    11 decode-double
    12 decode-timestamp
    13 decode-date
    14 decode-time
    20 decode-timestamp-s
    21 decode-timestamp-ms
    22 decode-timestamp-ns
    27 decode-uuid
    31 decode-timestamp-tz
    39 decode-time-ns
    17 decode-varchar
    18 decode-blob
    19 (decimal-decoder result-ptr column)
    (throw (sql-ex (str "unsupported DuckDB result column type " type
                        " at column " column)
                   {:type type :column column}))))

;; A validity word is an unsigned 64-bit mask, so it can carry the high bit
;; set and read back as a BigInt rather than a fixnum/long; bit-and/
;; bit-shift-left reject a BigInt argument (same as real Clojure), so the bit
;; test below is arithmetic (quot/odd?) instead of bitwise.
(defn- row-valid? [validity-ptr row]
  (or (ffi/null? validity-ptr)
      (let [entry (quot row 64)
            bit (rem row 64)
            word (ffi/read validity-ptr :uint64 (* entry 8))
            divisor (reduce *' 1 (repeat bit 2))]
        (odd? (quot word divisor)))))

(defn- destroy-data-chunk! [chunk]
  (when-not (ffi/null? chunk)
    (ffi/with-out [p :pointer]
      (ffi/write p :pointer chunk 0)
      (duckdb-destroy-data-chunk p))))

;; duckdb_result_return_type values (duckdb.h): 1 = CHANGED_ROWS (INSERT/
;; UPDATE/DELETE — the result carries a single "Count" column DuckDB itself
;; synthesizes, which the db.driver SPI has no room for), 2 = NOTHING (DDL),
;; 3 = QUERY_RESULT (a real result set, including a 0-row SELECT).
(def ^:private RETURN-TYPE-CHANGED-ROWS 1)
(def ^:private RETURN-TYPE-QUERY-RESULT 3)

(defn- decode-chunk! [rows chunk decoders]
  (try
    (let [size (duckdb-data-chunk-get-size chunk)
          columns (mapv (fn [c decoder]
                          (let [v (duckdb-data-chunk-get-vector chunk c)]
                            {:data (duckdb-vector-get-data v)
                             :validity (duckdb-vector-get-validity v)
                             :decoder decoder}))
                        (range (count decoders)) decoders)]
      (reduce (fn [acc r]
                (conj! acc
                       (mapv (fn [{:keys [data validity decoder]}]
                               (when (row-valid? validity r) (decoder data r)))
                             columns)))
              rows (range size)))
    (finally (destroy-data-chunk! chunk))))

(defn- decode-result [result-ptr]
  (if (= RETURN-TYPE-QUERY-RESULT (duckdb-result-return-type result-ptr))
    (let [ncol (duckdb-column-count result-ptr)
          labels (mapv #(duckdb-column-name result-ptr %) (range ncol))
          decoders (mapv #(decoder-for result-ptr % (duckdb-column-type result-ptr %))
                         (range ncol))]
      (loop [rows (transient [])]
        (let [chunk (duckdb-fetch-chunk result-ptr)]
          (if (ffi/null? chunk)
            {:labels labels :rows (persistent! rows) :count 0}
            (recur (decode-chunk! rows chunk decoders))))))
    ;; CHANGED_ROWS or NOTHING: no result set to hand back, only a count.
    {:labels [] :rows [] :count (duckdb-rows-changed result-ptr)}))

(defn- execute-and-decode! [stmt]
  (let [result-ptr (ffi/alloc (ffi/layout-size result-layout))]
    (try
      (let [rc (duckdb-execute-prepared stmt result-ptr)]
        (if (= DUCKDB-SUCCESS rc)
          (decode-result result-ptr)
          (throw (sql-ex (str "duckdb execute failed: "
                              (or (duckdb-result-error result-ptr) "unknown error"))
                         {}))))
      (finally
        (duckdb-destroy-result result-ptr)
        (ffi/free result-ptr)))))

(defn- query-raw-locked [handle sql params]
  (let [conn (live-conn! handle)
        stmt (prepare! conn sql)]
    (try
      (bind-params! stmt params)
      (execute-and-decode! stmt)
      (finally (destroy-prepare! stmt)))))

(defn query-raw
  "Run `sql` once with `params` (a seq); return {:labels [...] :rows [[...]]
  :count n}, where :count is duckdb_rows_changed for a statement with no
  result columns and 0 otherwise."
  [handle sql params]
  (locking (:lock handle)
    (query-raw-locked handle sql params)))

;; --- bounded Parquet export -------------------------------------------------

(defn- validate-encoded-sql! [sql]
  (when-not (string? sql)
    (throw (sql-ex "DuckDB encoded query must be SQL text"
                   {:type ::invalid-export-query})))
  (let [trimmed (str/trim sql)
        n (count sql)]
    (when-not (re-find #"(?i)^(select|with)\b" trimmed)
      (throw (sql-ex "DuckDB encoded query must begin with SELECT or WITH"
                     {:type ::invalid-export-query})))
    ;; The trusted query is nested in a generated FROM subquery. Keeping its
    ;; lexical structure balanced prevents it from closing that subquery,
    ;; commenting out the generated LIMIT, or beginning another statement.
    (loop [i 0 mode :code block-depth 0 paren-depth 0]
      (if (= i n)
        (do
          (when-not (or (= mode :code) (= mode :line))
            (throw (sql-ex "DuckDB encoded query has an unterminated quoted form or comment"
                           {:type ::invalid-export-query :mode mode})))
          (when-not (zero? paren-depth)
            (throw (sql-ex "DuckDB encoded query has unbalanced parentheses"
                           {:type ::invalid-export-query :depth paren-depth})))
          sql)
        (let [c (nth sql i)
              next-c (when (< (inc i) n) (nth sql (inc i)))]
          (case mode
            :code
            (cond
              (= c \;)
              (throw (sql-ex "DuckDB encoded query may not contain a statement separator"
                             {:type ::invalid-export-query :index i}))
              (= c \() (recur (inc i) :code 0 (inc paren-depth))
              (= c \))
              (if (zero? paren-depth)
                (throw (sql-ex "DuckDB encoded query may not close its generated subquery"
                               {:type ::invalid-export-query :index i}))
                (recur (inc i) :code 0 (dec paren-depth)))
              (= c \') (recur (inc i) :single 0 paren-depth)
              (= c \u0022) (recur (inc i) :double 0 paren-depth)
              (= c \`) (recur (inc i) :backtick 0 paren-depth)
              (and (= c \-) (= next-c \-))
              (recur (+ i 2) :line 0 paren-depth)
              (and (= c \/) (= next-c \*))
              (recur (+ i 2) :block 1 paren-depth)
              :else (recur (inc i) :code 0 paren-depth))

            :line
            (recur (inc i) (if (= c \newline) :code :line) 0 paren-depth)

            :block
            (cond
              (and (= c \/) (= next-c \*))
              (recur (+ i 2) :block (inc block-depth) paren-depth)
              (and (= c \*) (= next-c \/))
              (let [depth (dec block-depth)]
                (recur (+ i 2) (if (zero? depth) :code :block)
                       depth paren-depth))
              :else (recur (inc i) :block block-depth paren-depth))

            (let [quote (case mode :single \' :double \u0022 :backtick \`)]
              (cond
                (and (= c quote) (= next-c quote))
                (recur (+ i 2) mode block-depth paren-depth)
                (= c quote)
                (recur (inc i) :code 0 paren-depth)
                :else (recur (inc i) mode block-depth paren-depth)))))))))

(defn- sql-string-literal [value]
  (str "'" (str/replace (str value) "'" "''") "'"))

(defn- create-export-staging! []
  ;; libc mkdtemp creates the directory and its 0700 mode atomically. Jolt
  ;; v0.7.27's Files shim performs mkdir then chmod, leaving a permission window
  ;; that is not sufficient for a :private-temp-file capability.
  (let [directory (posix/atomic-private-directory)]
    (try
      {:directory directory :file (.resolve directory "result.parquet")}
      (catch Throwable error
        (let [cleanup-error
              (try (java.nio.file.Files/deleteIfExists directory) nil
                   (catch Throwable cleanup-error cleanup-error))]
          (throw
           (sql-ex "DuckDB Parquet export staging initialization failed"
                   (cond-> {:type ::export-staging-init-failed
                            :error-class (str (class error))}
                     cleanup-error
                     (assoc :cleanup-error-class
                            (str (class cleanup-error)))))))))))

(defn- delete-staged-path! [path]
  (java.nio.file.Files/deleteIfExists path))

(defn- cleanup-staging-errors [{:keys [file directory]}]
  (reduce
   (fn [errors [target path]]
     (try
       (delete-staged-path! path)
       errors
       (catch Throwable error
         ;; Deletion exceptions commonly contain their pathname. Retain only
         ;; logical target and structured type information at the public edge.
         (conj errors {:target target
                       :error-class (str (class error))
                       :error-type (:type (ex-data error))}))))
   [] [[:file file] [:directory directory]]))

(defn- safe-staging-error [error]
  (if (:jdbc/sql-error (ex-data error))
    error
    (sql-ex "DuckDB Parquet export staging failed"
            {:type ::export-staging-failed
             :error-class (str (class error))})))

(defn- with-export-staging [operation]
  (let [staging (create-export-staging!)
        outcome (try {:value (operation staging)}
                     (catch Throwable error
                       {:error (safe-staging-error error)}))
        cleanup-errors (cleanup-staging-errors staging)
        primary (:error outcome)]
    (cond
      (seq cleanup-errors)
      (throw
       (sql-ex "DuckDB Parquet export staging cleanup failed"
               {:type ::export-cleanup-failed
                :primary-type (some-> primary ex-data :type)
                :primary-message (some-> primary ex-message)
                :cleanup-errors cleanup-errors}))

      primary (throw primary)
      :else (:value outcome))))

(defn- bounded-copy-sql [sql output-path]
  (str "COPY (SELECT * FROM (\n" sql
       "\n) AS jolt_duckdb_encoded_result LIMIT ?) TO "
       (sql-string-literal output-path) " (FORMAT PARQUET)"))

(defn- execute-export-copy! [handle sql params]
  (try
    (query-raw-locked handle sql params)
    (catch Exception error
      ;; DuckDB may echo the generated COPY SQL, including its private path.
      ;; Preserve only path-free structured identity at the public boundary.
      (throw (sql-ex "DuckDB Parquet export COPY failed"
                     {:type ::export-copy-failed
                      :duckdb-error-type (:type (ex-data error))
                      :error-class (str (class error))})))))

(defn query-parquet-bytes
  "Run one validated SELECT under the handle lock and return owned Parquet bytes.

  The generated output path lives in a unique private directory, is quoted only
  by this implementation. Deletion of the file and directory is attempted on
  every outcome, and cleanup failure fails the operation."
  [handle sql params {:keys [format max-rows max-bytes]}]
  (when-not (instance? DuckdbHandle handle)
    (throw (sql-ex "DuckDB encoded query requires an owned DuckdbHandle"
                   {:type ::invalid-export-handle})))
  (when-not (= :parquet format)
    (throw (sql-ex "DuckDB encoded query supports only Parquet"
                   {:type ::invalid-export-format :format format})))
  (when-not (and (integer? max-rows) (pos? max-rows)
                 (integer? max-bytes) (pos? max-bytes))
    (throw (sql-ex "DuckDB encoded query requires positive result caps"
                   {:type ::invalid-export-limits})))
  (when-not (or (nil? params) (sequential? params))
    (throw (sql-ex "DuckDB encoded query parameters must be sequential"
                   {:type ::invalid-export-params})))
  (let [sql (validate-encoded-sql! sql)]
    (locking (:lock handle)
      (live-conn! handle)
      (with-export-staging
       (fn [{:keys [file]}]
         (execute-export-copy!
          handle (bounded-copy-sql sql (str file)) (conj (vec params) max-rows))
         ;; Open without following links, fstat that descriptor before any
         ;; allocation, read exactly its bounded size, prove EOF, and fstat it
         ;; again. No path-based stat/read race remains.
         (let [bytes (posix/read-regular-file-bounded file max-bytes)]
           {:byte-count (alength bytes) :bytes bytes}))))))

;; --- high-throughput row appender -------------------------------------------

(def ^:private identifier-pattern #"[A-Za-z_][A-Za-z0-9_]*")
(def ^:private appender-supported-types
  #{TY-BOOLEAN TY-TINYINT TY-SMALLINT TY-INTEGER TY-BIGINT
    TY-UTINYINT TY-USMALLINT TY-UINTEGER TY-UBIGINT
    TY-HUGEINT TY-UHUGEINT TY-DOUBLE TY-DATE TY-TIME TY-TIME-NS
    TY-TIMESTAMP TY-TIMESTAMP-S TY-TIMESTAMP-MS TY-TIMESTAMP-NS
    TY-TIMESTAMP-TZ TY-VARCHAR TY-BLOB TY-DECIMAL TY-UUID})

(defn- identifier! [kind value]
  (when-not (and (string? value) (re-matches identifier-pattern value))
    (throw (sql-ex (str "invalid DuckDB " (name kind) " identifier")
                   {:type ::invalid-identifier :kind kind :value value})))
  value)

(defn- appender-message [appender fallback]
  (or (and (not (ffi/null? appender)) (duckdb-appender-error appender)) fallback))

(defn- destroy-appender! [appender]
  (when-not (ffi/null? appender)
    (ffi/with-out [p :pointer]
      (ffi/write p :pointer appender 0)
      ;; This is the sole ownership handoff. Callers never close/free the same
      ;; pointer elsewhere; close only flushes and does not destroy.
      (let [rc (duckdb-appender-destroy p)]
        (when-not (= DUCKDB-SUCCESS rc)
          (throw (sql-ex "duckdb_appender_destroy failed"
                         {:type ::appender-destroy-failed :rc rc})))))))

(defn- create-appender! [conn schema table]
  (ffi/with-out [out :pointer]
    (ffi/write out :pointer ffi/null 0)
    (let [rc (duckdb-appender-create conn schema table out)
          appender (ffi/read out :pointer)]
      (if (and (= DUCKDB-SUCCESS rc) (not (ffi/null? appender)))
        appender
        (let [message (appender-message appender "duckdb_appender_create failed")]
          (destroy-appender! appender)
          (throw (sql-ex message {:type ::appender-create-failed
                                  :schema schema :table table :rc rc})))))))

(defn- configure-appender-columns! [appender columns]
  (doseq [column columns]
    (let [rc (duckdb-appender-add-column appender column)]
      (when-not (= DUCKDB-SUCCESS rc)
        (throw (sql-ex (appender-message appender "duckdb_appender_add_column failed")
                       {:type ::appender-column-failed :column column :rc rc})))))
  (let [actual (duckdb-appender-column-count appender)]
    (when-not (= (count columns) actual)
      (throw (sql-ex "DuckDB appender column count does not match explicit order"
                     {:type ::appender-column-count
                      :expected (count columns) :actual actual}))))
  (mapv
   (fn [column]
     (let [logical (duckdb-appender-column-type appender column)]
       (when (ffi/null? logical)
         (throw (sql-ex "duckdb_appender_column_type returned null"
                        {:type ::appender-column-type :column column})))
       (try
         (let [type (duckdb-get-type-id logical)]
           (when-not (contains? appender-supported-types type)
             (throw (sql-ex "DuckDB appender target type is not supported losslessly"
                            {:type ::unsupported-appender-type
                             :column column :duckdb-type type})))
           (cond-> {:type type}
             (= type TY-DECIMAL)
             (assoc :width (duckdb-decimal-width logical)
                    :scale (duckdb-decimal-scale logical))))
         (finally
           (destroy-logical-type! logical)))))
   (range (count columns))))

(defn- range! [value minimum maximum type row column]
  (when-not (and (integer? value) (<= minimum value maximum))
    (throw (sql-ex "DuckDB appender integer value is outside its target column range"
                   {:type ::appender-value-range :duckdb-type type
                    :row row :column column :value value
                    :minimum minimum :maximum maximum})))
  value)

(defn- integer-words [value unsigned?]
  (let [lower (mod value TWO-TO-64)
        upper (quot (- value lower) TWO-TO-64)]
    {:lower lower :upper (if unsigned? (mod upper TWO-TO-64) upper)}))

(defn- append-huge! [appender value unsigned?]
  (let [{:keys [lower upper]} (integer-words value unsigned?)
        layout (if unsigned? uhugeint-layout hugeint-layout)]
    (ffi/with-layout [p layout]
      (ffi/write-field p layout :lower lower)
      (ffi/write-field p layout :upper upper)
      (if unsigned?
        (duckdb-append-uhugeint appender p)
        (duckdb-append-hugeint appender p)))))

(defn- append-owned-value! [appender value]
  (when (ffi/null? value)
    (throw (sql-ex "DuckDB appender value construction failed"
                   {:type ::appender-value-construction})))
  (try
    (duckdb-append-value appender value)
    (finally
      (destroy-value! value))))

(defn- power-of-ten [n]
  (loop [n n value 1]
    (if (zero? n) value (recur (dec n) (*' value 10)))))

(defn- decimal-for-target! [value width scale row column]
  (let [{source-scale :scale source-unscaled :unscaled} (raw-decimal-parts value)
        delta (- scale source-scale)
        target-unscaled
        (if (neg? delta)
          (let [divisor (power-of-ten (- delta))]
            (when-not (zero? (rem source-unscaled divisor))
              (throw (sql-ex "BigDecimal requires rounding for DuckDB DECIMAL target"
                             {:type ::appender-precision :row row :column column
                              :width width :scale scale :value (str value)})))
            (quot source-unscaled divisor))
          (*' source-unscaled (power-of-ten delta)))
        digits (count (str (if (neg? target-unscaled)
                             (- target-unscaled) target-unscaled)))]
    (when (> digits width)
      (throw (sql-ex "BigDecimal exceeds DuckDB DECIMAL target width"
                     {:type ::appender-precision :row row :column column
                      :width width :scale scale :value (str value)})))
    target-unscaled))

(defn- create-decimal-value [value width scale row column]
  (let [unscaled (decimal-for-target! value width scale row column)
        {:keys [lower upper]} (integer-words unscaled false)]
    (ffi/with-layout [decimal decimal-layout]
      (ffi/write decimal :uint8 width 0)
      (ffi/write decimal :uint8 scale 1)
      (ffi/write decimal :uint64 lower 8)
      (ffi/write decimal :int64 upper 16)
      (duckdb-create-decimal decimal))))

(defn- timestamp-units! [value type row column]
  (when-not (instance? java.time.LocalDateTime value)
    (throw (sql-ex "DuckDB timestamp appender column requires LocalDateTime"
                   {:type ::appender-value-type :duckdb-type type
                    :row row :column column :value-class (str (class value))})))
  (let [seconds (.toEpochSecond value java.time.ZoneOffset/UTC)
        nanos (.getNano value)
        [units divisor]
        (case type
          20 [seconds 1000000000]
          21 [(+' (*' seconds 1000) (quot nanos 1000000)) 1000000]
          22 [(+' (*' seconds 1000000000) nanos) 1]
          ;; ordinary TIMESTAMP is microsecond precision
          [(+' (*' seconds 1000000) (quot nanos 1000)) 1000])]
    (when-not (zero? (rem nanos divisor))
      (throw (sql-ex "LocalDateTime precision exceeds DuckDB target column precision"
                     {:type ::appender-precision :duckdb-type type
                      :row row :column column :nanoseconds nanos})))
    (when (or (<= units MIN-I64) (>= units MAX-I64))
      (throw (sql-ex "LocalDateTime is outside DuckDB's finite timestamp range"
                     {:type ::appender-value-range :duckdb-type type
                      :row row :column column :value (str value)})))
    units))

(defn- append-created-timestamp! [appender type units]
  (ffi/with-layout [p timestamp-layout]
    (ffi/write p :int64 units 0)
    (append-owned-value!
     appender
     (case type
       20 (duckdb-create-timestamp-s p)
       21 (duckdb-create-timestamp-ms p)
       22 (duckdb-create-timestamp-ns p)))))

(defn- append-cell! [appender {:keys [type width scale]} value row column]
  (if (nil? value)
    (duckdb-append-null appender)
    (case type
      1 (if (boolean? value)
          (duckdb-append-bool appender (if value 1 0))
          (throw (sql-ex "BOOLEAN appender column requires boolean"
                         {:type ::appender-value-type :row row :column column})))
      2 (duckdb-append-int8 appender (range! value -128 127 type row column))
      3 (duckdb-append-int16 appender (range! value -32768 32767 type row column))
      4 (duckdb-append-int32 appender (range! value -2147483648 2147483647 type row column))
      5 (duckdb-append-int64 appender (range! value MIN-I64 MAX-I64 type row column))
      6 (duckdb-append-uint8 appender (range! value 0 255 type row column))
      7 (duckdb-append-uint16 appender (range! value 0 65535 type row column))
      8 (duckdb-append-uint32 appender (range! value 0 4294967295 type row column))
      9 (duckdb-append-uint64 appender
                              (range! value 0 18446744073709551615N type row column))
      16 (do (range! value -170141183460469231731687303715884105728N
                     170141183460469231731687303715884105727N type row column)
             (append-huge! appender value false))
      32 (do (range! value 0 340282366920938463463374607431768211455N
                     type row column)
             (append-huge! appender value true))
      11 (if (float? value)
           (duckdb-append-double appender (double value))
           (throw (sql-ex "DOUBLE appender column requires a floating-point value"
                          {:type ::appender-value-type :row row :column column})))
      13 (if (instance? java.time.LocalDate value)
           (let [days (.toEpochDay value)]
             (range! days -2147483648 2147483647 type row column)
             (ffi/with-layout [p date-layout]
               (ffi/write-field p date-layout :days days)
               (duckdb-append-date appender p)))
           (throw (sql-ex "DATE appender column requires LocalDate"
                          {:type ::appender-value-type :row row :column column})))
      14 (if (instance? java.time.LocalTime value)
           (let [nanos (.toNanoOfDay value)]
             (when-not (zero? (rem nanos 1000))
               (throw (sql-ex "TIME appender column requires microsecond precision"
                              {:type ::appender-precision :row row :column column})))
             (ffi/with-layout [p timestamp-layout]
               (ffi/write p :int64 (quot nanos 1000) 0)
               (duckdb-append-time appender p)))
           (throw (sql-ex "TIME appender column requires LocalTime"
                          {:type ::appender-value-type :row row :column column})))
      39 (if (instance? java.time.LocalTime value)
           (ffi/with-layout [p time-ns-layout]
             (ffi/write-field p time-ns-layout :nanos (.toNanoOfDay value))
             (append-owned-value! appender (duckdb-create-time-ns p)))
           (throw (sql-ex "TIME_NS appender column requires LocalTime"
                          {:type ::appender-value-type :row row :column column})))
      12 (let [micros (timestamp-units! value type row column)]
           (ffi/with-layout [p timestamp-layout]
             (ffi/write-field p timestamp-layout :micros micros)
             (duckdb-append-timestamp appender p)))
      20 (append-created-timestamp! appender type
                                    (timestamp-units! value type row column))
      21 (append-created-timestamp! appender type
                                    (timestamp-units! value type row column))
      22 (append-created-timestamp! appender type
                                    (timestamp-units! value type row column))
      31 (if (instance? java.time.Instant value)
           (let [nanos (.getNano value)]
             (when-not (zero? (rem nanos 1000))
               (throw (sql-ex "TIMESTAMP_TZ appender column requires microsecond precision"
                              {:type ::appender-precision :row row :column column})))
             (let [micros (+' (*' (.getEpochSecond value) 1000000) (quot nanos 1000))]
               (when (or (<= micros MIN-I64) (>= micros MAX-I64))
                 (throw (sql-ex "Instant is outside DuckDB's finite TIMESTAMP_TZ range"
                                {:type ::appender-value-range :row row :column column})))
               (ffi/with-layout [p timestamp-layout]
                 (ffi/write-field p timestamp-layout :micros micros)
                 (append-owned-value! appender (duckdb-create-timestamp-tz p)))))
           (throw (sql-ex "TIMESTAMP_TZ appender column requires Instant"
                          {:type ::appender-value-type :row row :column column})))
      17 (if (string? value)
           (let [bytes (.getBytes value "UTF-8")
                 length (alength bytes)
                 pointer (ffi/alloc (max 1 length))]
             (try
               (when (pos? length) (ffi/write-array pointer bytes))
               (duckdb-append-varchar-length appender pointer length)
               (finally (ffi/free pointer))))
           (throw (sql-ex "VARCHAR appender column requires string"
                          {:type ::appender-value-type :row row :column column})))
      18 (if (bytes? value)
           (let [n (alength value)]
             (if (zero? n)
               (duckdb-append-blob appender ffi/null 0)
               (let [p (ffi/alloc n)]
                 (try
                   (ffi/write-array p value)
                   (duckdb-append-blob appender p n)
                   (finally (ffi/free p))))))
           (throw (sql-ex "BLOB appender column requires byte array"
                          {:type ::appender-value-type :row row :column column})))
      19 (if (decimal? value)
           (append-owned-value!
            appender (create-decimal-value value width scale row column))
           (throw (sql-ex "DECIMAL appender column requires BigDecimal"
                          {:type ::appender-value-type :row row :column column})))
      27 (if (instance? java.util.UUID value)
           (ffi/with-layout [p uhugeint-layout]
             (ffi/write-field p uhugeint-layout :lower
                              (unsigned-word (.getLeastSignificantBits value)))
             (ffi/write-field p uhugeint-layout :upper
                              (unsigned-word (.getMostSignificantBits value)))
             (append-owned-value! appender (duckdb-create-uuid p)))
           (throw (sql-ex "UUID appender column requires java.util.UUID"
                          {:type ::appender-value-type :row row :column column}))))))

(defn append-rows!
  "Append bounded positional row vectors to an existing owned DuckDB handle.

  Required opts: `:table` and non-empty vector `:columns`. Optional `:schema`
  defaults to `main`; `:max-rows` defaults to 10000. Identifiers use the strict
  portable `[A-Za-z_][A-Za-z0-9_]*` subset. Returns the appended row count.

  This operation owns no transaction. A mid-operation engine flush can make
  earlier complete rows visible even if a later row fails; callers needing
  all-or-nothing behavior must start a transaction on this same handle first."
  [handle {:keys [schema table columns max-rows]
           :or {schema "main" max-rows 10000}}
   rows]
  (when-not (instance? DuckdbHandle handle)
    (throw (sql-ex "append-rows! requires an owned DuckdbHandle"
                   {:type ::invalid-appender-handle})))
  (identifier! :schema schema)
  (identifier! :table table)
  (when-not (and (vector? columns) (seq columns))
    (throw (sql-ex "append-rows! requires a non-empty :columns vector"
                   {:type ::invalid-appender-columns})))
  (doseq [column columns] (identifier! :column column))
  (when-not (= (count columns) (count (distinct columns)))
    (throw (sql-ex "append-rows! column identifiers must be unique"
                   {:type ::invalid-appender-columns :columns columns})))
  (when-not (and (integer? max-rows) (pos? max-rows))
    (throw (sql-ex "append-rows! :max-rows must be positive"
                   {:type ::invalid-appender-limit :max-rows max-rows})))
  (when-not (or (nil? rows) (sequential? rows))
    (throw (sql-ex "append-rows! rows must be a sequential collection"
                   {:type ::invalid-appender-rows})))
  (locking (:lock handle)
    (let [conn (live-conn! handle)
          appender (create-appender! conn schema table)]
      (try
        (let [types (configure-appender-columns! appender columns)
              appended
              (try
                (loop [index 0 xs (seq rows)]
                  (cond
                    (nil? xs) index
                    (>= index max-rows)
                    (throw (sql-ex "append-rows! row limit exceeded"
                                   {:type ::appender-row-limit
                                    :max-rows max-rows :row index}))
                    :else
                    (let [row (first xs)]
                      (when-not (vector? row)
                        (throw (sql-ex "append-rows! rows must be vectors"
                                       {:type ::invalid-appender-row :row index})))
                      (when-not (= (count columns) (count row))
                        (throw (sql-ex "append-rows! row width does not match :columns"
                                       {:type ::appender-row-width :row index
                                        :expected (count columns)
                                        :actual (count row)})))
                      (doseq [column (range (count columns))]
                        (let [rc (append-cell! appender (nth types column)
                                               (nth row column) index column)]
                          (when-not (= DUCKDB-SUCCESS rc)
                            (throw (sql-ex
                                    (appender-message appender "duckdb_append failed")
                                    {:type ::appender-value-failed :row index
                                     :column column :rc rc})))))
                      (let [rc (duckdb-appender-end-row appender)]
                        (when-not (= DUCKDB-SUCCESS rc)
                          (throw (sql-ex
                                  (appender-message appender "duckdb_appender_end_row failed")
                                  {:type ::appender-row-failed :row index :rc rc}))))
                      (recur (inc index) (next xs)))))
                (catch Throwable t
                  ;; Discard buffered rows and any partial current row before
                  ;; the one and only destroy. Already engine-flushed chunks
                  ;; are outside this function's transaction ownership.
                  (let [clear-rc (try (duckdb-appender-clear appender)
                                      (catch Throwable cleanup
                                        (throw (sql-ex "duckdb_appender_clear threw during failure cleanup"
                                                       {:type ::appender-clear-failed
                                                        :primary-message (ex-message t)
                                                        :cleanup-message (ex-message cleanup)}))))]
                    (when-not (= DUCKDB-SUCCESS clear-rc)
                      (throw (sql-ex "duckdb_appender_clear failed during failure cleanup"
                                     {:type ::appender-clear-failed :rc clear-rc
                                      :primary-message (ex-message t)})))
                    (throw t))))
              close-rc (duckdb-appender-close appender)]
          (when-not (= DUCKDB-SUCCESS close-rc)
            (throw (sql-ex (appender-message appender "duckdb_appender_close failed")
                           {:type ::appender-close-failed :rc close-rc})))
          appended)
        (finally
          (destroy-appender! appender))))))
