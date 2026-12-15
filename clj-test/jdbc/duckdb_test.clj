(ns jdbc.duckdb-test
  (:require [db.jdbc]
            [db.export :as export]
            [db.driver :as driver]
            [db.jdbc-shim :as shim]
            [clojure.string :as str]
            [honey.sql :as sql]
            [jdbc.core :as jdbc]
            [jdbc.duckdb :as duckdb]
            [jdbc.duckdb.native :as native]
            [jdbc.duckdb.posix :as posix]
            [jdbc.duckdb-property-test :as property]
            [jdbc.proto :as proto]
            [jolt.ffi :as ffi]))

(def failures (atom 0))
(defn- check [label expected actual]
  (if (= expected actual) (println "  ok  " label)
      (do (swap! failures inc)
          (println "  FAIL" label "- expected" (pr-str expected) "got" (pr-str actual)))))
(defn- throws? [f] (try (f) false (catch Throwable _ true)))
(defn- thrown [f] (try (f) nil (catch Throwable t t)))
(defn- thrown-data [f]
  (try (f) nil (catch Throwable t (ex-data t))))

(defn- thrown-cause-data [f]
  (try (f) nil (catch Throwable t (some-> t ex-cause ex-data))))

(defn- private-native-var [symbol]
  (or (ns-resolve 'jdbc.duckdb.native symbol)
      (throw (ex-info (str "missing private DuckDB binding var: " symbol)
                      {:symbol symbol}))))

(defn- private-posix-var [symbol]
  (or (ns-resolve 'jdbc.duckdb.posix symbol)
      (throw (ex-info (str "missing private DuckDB POSIX var: " symbol)
                      {:symbol symbol}))))

(def expected-query-bytes-capability
  {:version 1
   :formats {:parquet {:content-type "application/vnd.apache.parquet"
                       :extension "parquet"}}
   :limits {:max-rows 100000 :max-bytes 67108864
            :default-max-rows 100000 :default-max-bytes 16777216}
   :staging :private-temp-file})

(defn- throwable-text [error]
  (loop [current error parts []]
    (if current
      (recur (ex-cause current)
             (conj parts (str (ex-message current) " " (pr-str (ex-data current)))))
      (str/join "\n" parts))))

(defn- bytes-prefix [bytes length]
  (apply str (map #(char (bit-and % 255)) (take length bytes))))

(defn- bytes-suffix [bytes length]
  (apply str (map #(char (bit-and % 255)) (take-last length bytes))))

(defn- path-exists? [path]
  (java.nio.file.Files/exists path (make-array java.nio.file.LinkOption 0)))

(defn- read-parquet-bytes [conn bytes sql]
  (let [directory (java.nio.file.Files/createTempDirectory
                   "jolt-duckdb-reader-"
                   (make-array java.nio.file.attribute.FileAttribute 0))
        file (.resolve directory "result.parquet")]
    (try
      (java.nio.file.Files/write file bytes
                                 (make-array java.nio.file.OpenOption 0))
      (jdbc/fetch conn [sql (str file)])
      (finally
        (java.nio.file.Files/deleteIfExists file)
        (java.nio.file.Files/deleteIfExists directory)))))

(defn- write-bytes! [path bytes]
  (java.nio.file.Files/write path bytes (make-array java.nio.file.OpenOption 0)))

(defn- append-bytes! [path bytes]
  (java.nio.file.Files/write
   path bytes
   (into-array java.nio.file.OpenOption
               [java.nio.file.StandardOpenOption/APPEND])))

(defn- run-posix-staging-checks! []
  (println "DuckDB secure POSIX staging")
  (check "published target flags and stat offsets are exact ABI facts"
         {[:linux "amd64"] {:fstat :linux :open-flags 657408
                             :mode-type :uint32 :mode-offset 24 :size-offset 48}
          [:linux "arm64"] {:fstat :linux :open-flags 657408
                             :mode-type :uint32 :mode-offset 16 :size-offset 48}
          [:darwin "amd64"] {:fstat :darwin-inode64 :open-flags 16777476
                              :mode-type :uint16 :mode-offset 4 :size-offset 96}
          [:darwin "arm64"] {:fstat :darwin-inode64 :open-flags 16777476
                              :mode-type :uint16 :mode-offset 4 :size-offset 96}}
         @(private-posix-var 'targets))
  (let [directories (atom [])
        errors (atom [])
        threads
        (mapv
         (fn [_]
           (Thread.
            #(try (swap! directories conj (posix/atomic-private-directory))
                  (catch Throwable error (swap! errors conj error)))))
         (range 12))]
    (try
      (doseq [thread threads] (.start thread))
      (doseq [thread threads] (.join thread))
      (check "concurrent mkdtemp calls all succeed" 0 (count @errors))
      (check "concurrent mkdtemp paths are unique" 12
             (count (distinct (map str @directories))))
      (when-let [directory (first @directories)]
        (check "mkdtemp directory has exact owner-only permissions"
               #{"OWNER_READ" "OWNER_WRITE" "OWNER_EXECUTE"}
               (set (map str
                         (java.nio.file.Files/getPosixFilePermissions
                          directory
                          (make-array java.nio.file.LinkOption 0))))))
      (finally
        (doseq [directory @directories]
          (java.nio.file.Files/deleteIfExists directory)))))

  (let [directory (posix/atomic-private-directory)
        file (.resolve directory "bounded.bin")
        read-var (private-posix-var 'read-exact-and-eof!)
        original-read @read-var
        allocated? (atom false)]
    (try
      (write-bytes! file (byte-array [1 2 3]))
      (check "descriptor reader accepts a file exactly at its cap"
             [1 2 3]
             (vec (posix/read-regular-file-bounded file 3)))
      (let [error
            (with-redefs-fn
              {read-var (fn [& args]
                          (reset! allocated? true)
                          (apply original-read args))}
              #(thrown (fn [] (posix/read-regular-file-bounded file 2))))]
        (check "descriptor fstat rejects cap-plus-one before output allocation"
               ::posix/byte-limit (:type (ex-data error)))
        (check "oversize descriptor never reaches the byte-array reader"
               false @allocated?))
      (finally
        (java.nio.file.Files/deleteIfExists file)
        (java.nio.file.Files/deleteIfExists directory))))

  (let [directory (posix/atomic-private-directory)
        external-directory (posix/atomic-private-directory)
        link (.resolve directory "result.parquet")
        target (.resolve external-directory "target.parquet")]
    (try
      (write-bytes! target (byte-array [80 65 82 49]))
      (java.nio.file.Files/createSymbolicLink
       link target (make-array java.nio.file.attribute.FileAttribute 0))
      (let [error (thrown #(posix/read-regular-file-bounded link 1024))]
        (check "O_NOFOLLOW rejects an actual staged symlink"
               :open (:operation (ex-data error)))
        (check "symlink rejection exposes no private pathname"
               false (or (str/includes? (throwable-text error) (str link))
                         (str/includes? (throwable-text error) (str target)))))
      (check "symlink rejection never changes its target" [80 65 82 49]
             (vec (java.nio.file.Files/readAllBytes target)))
      (finally
        (java.nio.file.Files/deleteIfExists link)
        (java.nio.file.Files/deleteIfExists target)
        (java.nio.file.Files/deleteIfExists directory)
        (java.nio.file.Files/deleteIfExists external-directory))))

  (let [directory (posix/atomic-private-directory)
        file (.resolve directory "growing.bin")
        read-var (private-posix-var 'read-exact-and-eof!)
        original-read @read-var]
    (try
      (write-bytes! file (byte-array [1 2 3]))
      (let [error
            (with-redefs-fn
              {read-var (fn [fd expected]
                          (append-bytes! file (byte-array [4]))
                          (original-read fd expected))}
              #(thrown (fn [] (posix/read-regular-file-bounded file 4))))]
        (check "post-fstat growth is detected by the bounded EOF proof"
               ::posix/file-changed (:type (ex-data error))))
      (finally
        (java.nio.file.Files/deleteIfExists file)
        (java.nio.file.Files/deleteIfExists directory))))

  (let [directory (posix/atomic-private-directory)
        file (.resolve directory "short-read.bin")
        read-var (private-posix-var 'c-read)
        original-read @read-var
        original-errno ffi/errno
        calls (atom 0)]
    (try
      (write-bytes! file (byte-array [5 6 7]))
      (let [bytes
            (with-redefs-fn
              {read-var (fn [fd buffer length]
                          (let [call (swap! calls inc)]
                            (if (= call 1)
                              -1
                              (original-read fd buffer (min 1 length)))))
               #'ffi/errno (fn [] (if (= 1 @calls) 4 (original-errno)))}
              #(posix/read-regular-file-bounded file 3))]
        (check "descriptor reader retries EINTR and tolerates short reads"
               [5 6 7] (vec bytes)))
      (finally
        (java.nio.file.Files/deleteIfExists file)
        (java.nio.file.Files/deleteIfExists directory))))

  (let [directory (posix/atomic-private-directory)
        file (.resolve directory "close.bin")
        close-var (private-posix-var 'c-close)
        original-close @close-var
        original-errno ffi/errno
        closes (atom 0)]
    (try
      (write-bytes! file (byte-array [9]))
      (let [error
            (with-redefs-fn
              {close-var (fn [fd]
                           (swap! closes inc)
                           (original-close fd)
                           -1)
               #'ffi/errno (fn [] 4)}
              #(thrown (fn [] (posix/read-regular-file-bounded file 1))))]
        (check "descriptor close failure is surfaced" ::posix/close-failed
               (:type (ex-data error)))
        (check "descriptor close is never retried after EINTR" 1 @closes))
      (finally
        ;; The injected close wrapper called the real close before reporting its
        ;; synthetic EINTR, so only filesystem cleanup remains.
        (java.nio.file.Files/deleteIfExists file)
        (java.nio.file.Files/deleteIfExists directory)))))

(defn- run-query-bytes-checks! []
  (println "DuckDB bounded Parquet queries")
  (check "public capability has exact format, staging, defaults, and limits"
         expected-query-bytes-capability duckdb/query-bytes-capability)
  (check "descriptor advertises the exact neutral query-bytes capability"
         expected-query-bytes-capability
         (export/query-bytes-capability duckdb/duckdb-driver))
  (check "advertising driver implements QueryBytesDriver" true
         (satisfies? export/QueryBytesDriver duckdb/duckdb-driver))
  (with-open [conn (jdbc/connection "duckdb::memory:")]
    (let [result (export/query-bytes
                  conn
                  ["select ?::BIGINT AS id, ?::VARCHAR AS label union all select 2, 'two' order by id"
                   1 "one"]
                  {:format :parquet :max-rows 10 :max-bytes 1048576})]
      (check "Parquet result has exact neutral keys"
             #{:format :content-type :extension :byte-count :bytes}
             (set (keys result)))
      (check "Parquet metadata is descriptor-owned"
             {:format :parquet :content-type "application/vnd.apache.parquet"
              :extension "parquet"}
             (select-keys result [:format :content-type :extension]))
      (check "Parquet bytes have file framing" ["PAR1" "PAR1"]
             [(bytes-prefix (:bytes result) 4)
              (bytes-suffix (:bytes result) 4)])
      (check "DuckDB independently reads exported positional parameters"
             [{:id 1 :label "one"} {:id 2 :label "two"}]
             (read-parquet-bytes
              conn (:bytes result)
              "select id, label from read_parquet(?) order by id")))

    (let [compat (duckdb/query-bytes conn "select 3 AS n" {:format :parquet})]
      (check "compatibility wrapper returns the same exact neutral envelope"
             #{:format :content-type :extension :byte-count :bytes}
             (set (keys compat))))

    (let [error (thrown #(export/query-bytes
                          conn "select 1" {:format :parquet :unknown true}))]
      (check "neutral option rejection is a SQLException" true
             (instance? java.sql.SQLException error))
      (check "neutral option rejection preserves SPI cause data" true
             (:db.export/query-bytes (some-> error ex-cause ex-data))))

    (check "over-hard row cap rejects before driver execution" true
           (throws? #(export/query-bytes
                      conn "select 1"
                      {:format :parquet
                       :max-rows (inc duckdb/max-encoded-result-rows)})))
    (check "over-hard byte cap rejects before driver execution" true
           (throws? #(export/query-bytes
                      conn "select 1"
                      {:format :parquet
                       :max-bytes (inc duckdb/max-encoded-result-bytes)})))

    (let [bounded (duckdb/query-bytes
                   conn ["select i, ?::VARCHAR AS marker from range(5) t(i) order by i"
                         "bound"]
                   {:format :parquet :max-rows 2 :max-bytes 1048576})]
      (check "generated outer LIMIT bounds physical rows"
             [{:i 0 :marker "bound"} {:i 1 :marker "bound"}]
             (read-parquet-bytes
              conn (:bytes bounded)
              "select i, marker from read_parquet(?) order by i")))

    (check "WITH SELECT is accepted" "PAR1"
           (bytes-prefix
            (:bytes (duckdb/query-bytes
                     conn "with answer as (select 42 n) select n from answer"
                     {:format :parquet})) 4))
    (check "HoneySQL formatted SELECT exports unchanged" "PAR1"
           (bytes-prefix
            (:bytes (duckdb/query-bytes
                     conn (sql/format {:select [[1 :one]]})
                     {:format :parquet})) 4))
    (check "public export options cannot contain a path" true
           (throws? #(duckdb/query-bytes conn "select 1"
                                         {:format :parquet
                                          :path "/tmp/not-accepted"})))
    (check "semicolon inside a quoted value is accepted" "PAR1"
           (bytes-prefix
            (:bytes (duckdb/query-bytes conn "select ';' AS marker"
                                        {:format :parquet})) 4))
    (check "DDL cannot occupy the bounded SELECT subquery" true
           (throws? #(duckdb/query-bytes conn "create table escaped (n bigint)"
                                         {:format :parquet})))
    (check "unbalanced SQL cannot escape the generated subquery" true
           (throws? #(duckdb/query-bytes
                      conn "select 1) escaped; create table escaped(n bigint); select * from ("
                      {:format :parquet})))
    (check "rejected SQL created no table" 0
           (:n (jdbc/fetch-one
                conn
                "select count(*) n from information_schema.tables where table_name='escaped'")))

    (jdbc/execute! conn "create table export_tx (id bigint)")
    (let [encoded (atom nil)]
      (try
        (jdbc/atomic conn
          (jdbc/execute! conn "insert into export_tx values (7)")
          (reset! encoded
                  (duckdb/query-bytes conn "select id from export_tx"
                                      {:format :parquet}))
          (throw (ex-info "rollback export transaction" {})))
        (catch Throwable _ nil))
      (check "export observes the ordinary connection transaction"
             [{:id 7}]
             (read-parquet-bytes conn (:bytes @encoded)
                                 "select id from read_parquet(?)"))
      (check "export does not interfere with caller rollback" 0
             (:n (jdbc/fetch-one conn "select count(*) n from export_tx"))))

    (let [handle (:handle (shim/driver-context (proto/connection conn) :duckdb))
          create-var (private-native-var 'create-export-staging!)
          original-create @create-var
          staging (atom nil)
          error-data
          (with-redefs-fn
            {create-var (fn [] (let [value (original-create)]
                                 (reset! staging value) value))}
            #(thrown-data
              (fn [] (native/query-parquet-bytes
                      handle "select error('injected COPY failure') AS n" []
                      {:format :parquet :max-rows 1 :max-bytes 1048576}))))]
      (check "real DuckDB COPY failure remains structured"
             :jdbc.duckdb.native/export-copy-failed (:type error-data))
      (check "COPY failure deletes its private output path" false
             (path-exists? (:file @staging)))
      (check "COPY failure deletes its private directory" false
             (path-exists? (:directory @staging)))
      (check "connection remains usable after COPY failure" 9
             (:n (jdbc/fetch-one conn "select 9 n"))))

    (let [directory (java.nio.file.Files/createTempDirectory
                     "jolt-duckdb-'quote-"
                     (make-array java.nio.file.attribute.FileAttribute 0))
          file (.resolve directory "result.parquet")
          create-var (private-native-var 'create-export-staging!)]
      (try
        (let [result
              (with-redefs-fn
                {create-var (fn [] {:directory directory :file file})}
                #(duckdb/query-bytes conn "select 11 AS n" {:format :parquet}))]
          (check "generated apostrophe-bearing path is quoted safely" "PAR1"
                 (bytes-prefix (:bytes result) 4))
          (check "quoted-path export cleans its generated file" false
                 (path-exists? file))
          (check "quoted-path export cleans its generated directory" false
                 (path-exists? directory)))
        (finally
          (java.nio.file.Files/deleteIfExists file)
          (java.nio.file.Files/deleteIfExists directory))))

    (let [create-var (private-native-var 'create-export-staging!)
          original-create @create-var
          staging (atom nil)
          error
          (with-redefs-fn
            {create-var (fn [] (let [value (original-create)]
                                 (reset! staging value) value))}
            #(thrown
              (fn [] (duckdb/query-bytes
                      conn "select error('redacted COPY failure') AS n"
                      {:format :parquet}))))
          text (throwable-text error)]
      (check "public COPY error is a SQLException" true
             (instance? java.sql.SQLException error))
      (check "COPY diagnostics redact the generated directory" false
             (str/includes? text (str (:directory @staging))))
      (check "COPY diagnostics redact the generated file" false
             (str/includes? text (str (:file @staging)))))

    (let [create-var (private-native-var 'create-export-staging!)
          read-var #'posix/read-regular-file-bounded
          original-create @create-var
          staging (atom nil)
          read? (atom false)
          error
          (with-redefs-fn
            {create-var (fn [] (let [value (original-create)]
                                 (reset! staging value) value))
             read-var (fn [_ maximum]
                        (reset! read? true)
                        (throw (ex-info "injected bounded reader rejection"
                                        {:jdbc/sql-error true
                                         :type ::posix/byte-limit
                                         :actual-bytes (inc maximum)
                                         :maximum-bytes maximum})))}
            #(thrown-cause-data
              (fn [] (duckdb/query-bytes conn "select 1"
                                         {:format :parquet :max-bytes 1048576}))))]
      (check "descriptor byte rejection remains structured"
             ::posix/byte-limit (:type error))
      (check "staged export reaches the bounded descriptor reader" true @read?)
      (check "oversize failure deletes its private file" false
             (path-exists? (:file @staging)))
      (check "oversize failure deletes its private directory" false
             (path-exists? (:directory @staging))))

    (let [create-var (private-native-var 'create-export-staging!)
          read-var #'posix/read-regular-file-bounded
          original-create @create-var
          staging (atom nil)]
      (with-redefs-fn
        {create-var (fn [] (let [value (original-create)]
                             (reset! staging value) value))
         read-var (fn [& _] (throw (ex-info "injected read failure" {})))}
        #(check "read failure is surfaced" true
                (throws? (fn [] (duckdb/query-bytes
                                 conn "select 1" {:format :parquet})))))
      (check "read failure deletes its private file" false
             (path-exists? (:file @staging)))
      (check "read failure deletes its private directory" false
             (path-exists? (:directory @staging))))

    (let [create-var (private-native-var 'create-export-staging!)
          delete-var (private-native-var 'delete-staged-path!)
          read-var #'posix/read-regular-file-bounded
          original-create @create-var
          original-delete @delete-var
          staging (atom nil)
          deleted (atom [])
          error
          (with-redefs-fn
            {create-var (fn [] (let [value (original-create)]
                                 (reset! staging value) value))
             read-var (fn [& _]
                        (throw (ex-info "injected primary read failure"
                                        {:jdbc/sql-error true
                                         :type ::posix/io-failed
                                         :operation :read})))
             delete-var (fn [path]
                          (swap! deleted conj path)
                          (throw (ex-info (str "injected delete failure " path)
                                          {:path (str path)})))}
            #(thrown
              (fn [] (duckdb/query-bytes
                      conn "select 1" {:format :parquet}))))
          error-data (some-> error ex-cause ex-data)]
      (try
        (check "public primary plus dual cleanup failure is a SQLException"
               true (instance? java.sql.SQLException error))
        (check "primary plus dual cleanup failure is surfaced"
               :jdbc.duckdb.native/export-cleanup-failed (:type error-data))
        (check "dual cleanup failure retains the safe primary type"
               ::posix/io-failed (:primary-type error-data))
        (check "cleanup attempts file and directory after real delete failures"
               [:file :directory]
               (mapv :target (:cleanup-errors error-data)))
        (check "both non-deleting cleanup failures were actually attempted" 2
               (count @deleted))
        (let [diagnostic (throwable-text error)]
          (check "dual cleanup diagnostics redact the generated directory" false
                 (str/includes? diagnostic (str (:directory @staging))))
          (check "dual cleanup diagnostics redact the generated file" false
                 (str/includes? diagnostic (str (:file @staging)))))
        (finally
          (original-delete (:file @staging))
          (original-delete (:directory @staging)))))))

(defn- run-export-close-lock-check! []
  (let [conn (jdbc/connection "duckdb::memory:")
        execute-var (private-native-var 'execute-export-copy!)
        original-execute @execute-var
        entered (promise)
        release (promise)
        export-done (promise)
        close-done (promise)
        export-thread
        (Thread.
         #(deliver export-done
                   (try
                     (duckdb/query-bytes conn "select 42 n"
                                         {:format :parquet :max-bytes 1048576})
                     (catch Throwable error error))))
        close-thread (Thread. #(deliver close-done (do (.close conn) true)))]
    (try
      (with-redefs-fn
        {execute-var
         (fn [& args]
           (deliver entered true)
           @release
           (apply original-execute args))}
        (fn []
          (.start export-thread)
          (check "export reaches COPY while owning the handle lock"
                 true (deref entered 2000 ::timeout))
          (.start close-thread)
          (check "close cannot retire the handle during staged export"
                 ::timeout (deref close-done 100 ::timeout))
          (deliver release true)
          (check "staged export completes before close" true
                 (map? (deref export-done 2000 ::timeout)))
          (check "waiting close retires after export cleanup" true
                 (deref close-done 2000 ::timeout))))
      (finally
        (deliver release true)
        (.close conn)))))

(defn -main [& _]
  (reset! failures 0)
  (println "DuckDB driver conformance")
  ;; Jolt 0.8 changed the indistinguishable four-argument write order to
  ;; pointer/type/value/offset. Distinct non-zero values make a regression
  ;; observable before it can corrupt a DuckDB struct or out-parameter.
  (ffi/with-alloc [p 128]
    (ffi/write-array p (byte-array 128))
    (ffi/write p :uint8 73 19)
    (check "Jolt 0.8 FFI write places the value at the requested offset"
           73 (ffi/read p :uint8 19))
    (check "Jolt 0.8 FFI write does not transpose value and offset"
           0 (ffi/read p :uint8 73)))
  (check "unsupported result errors identify column and physical type"
         {:column 3 :type 999}
         (select-keys
          (thrown-data #(@(private-native-var 'decoder-for) nil 3 999))
          [:column :type]))
  (with-open [conn (jdbc/connection "duckdb::memory:")]
    (check "product metadata" "DuckDB"
           (.getDatabaseProductName (.getMetaData (proto/connection conn))))
    (check "descriptor publishes serialized handle access"
           :serialized
           (get-in (driver/driver-descriptor duckdb/duckdb-driver)
                   [:constraints :handle-concurrency]))
    (check "DDL count" 0 (jdbc/execute! conn "create table item (id bigint, name varchar, payload blob)"))
    (check "typed parameters and insert count" 1
           (jdbc/execute! conn ["insert into item values (?, ?, ?)" 1 "one" (byte-array [0 -1 2])]))
    (check "nil binding" 1 (jdbc/execute! conn ["insert into item values (?, ?, ?)" 2 nil (byte-array [])]))
    (check "scalar decoding" {:b true :i 42 :d 1.5 :s "hello" :n nil}
           (jdbc/fetch-one conn "select true b, 42::bigint i, 1.5::double d, 'hello' s, NULL::varchar n"))
    (let [destroy-var (private-native-var 'destroy-data-chunk!)
          destroy @destroy-var
          releases (atom 0)]
      (with-redefs-fn
        {(private-native-var 'duckdb-data-chunk-get-vector)
         (fn [_ _] (throw (ex-info "injected vector failure" {})))
         destroy-var (fn [chunk] (swap! releases inc) (destroy chunk))}
        #(check "column setup failure escapes the decoder" true
                (throws? (fn [] (jdbc/fetch-one conn "select 1")))))
      (check "column setup failure releases the fetched chunk once" 1 @releases))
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
    (check "TIMESTAMP preserves microseconds beyond signed 32-bit epochs"
           ["1970-01-01T00:35:48" "1969-12-31T23:24:12"]
           (mapv (comp str :ts)
                 (jdbc/fetch conn (str "select make_timestamp(us) as ts from "
                                       "(values (2148000000), (-2148000000)) t(us) order by us desc"))))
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
    (let [error (thrown #(export/query-bytes
                          conn "select 1" {:format :parquet}))]
      (check "encoded query rejects an ordinary closed connection as SQLException"
             true (instance? java.sql.SQLException error))
      (check "closed encoded query reports the direct shim diagnostic"
             "connection is closed" (ex-message error))
      (check "direct closed-connection SQLException has no invented cause"
             nil (ex-cause error)))
    (check "Appender rejects an ordinary closed connection"
           true
           (throws? #(jdbc.duckdb/append-rows!
                      conn {:table "anything" :columns ["id"]} []))))
  (with-open [sqlite (jdbc/connection ":memory:")]
    (check "Appender rejects an ordinary connection owned by another driver"
           true
           (throws? #(jdbc.duckdb/append-rows!
                      sqlite {:table "anything" :columns ["id"]} [])))
    (let [error (thrown #(export/query-bytes
                          sqlite "select 1" {:format :parquet}))]
      (check "encoded query rejects another driver as SQLException" true
             (instance? java.sql.SQLFeatureNotSupportedException error))
      (check "wrong-driver query reports the direct capability diagnostic" true
             (boolean (re-find #"does not support query-bytes"
                               (ex-message error))))
      (check "direct unsupported-capability SQLException has no invented cause"
             nil (ex-cause error))))
  (run-posix-staging-checks!)
  (run-query-bytes-checks!)
  (run-export-close-lock-check!)
  (property/run-properties!)
  (if (zero? @failures) (println "all checks passed")
      (throw (ex-info (str @failures " checks failed") {:failures @failures}))))
