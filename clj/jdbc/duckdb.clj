(ns jdbc.duckdb
  "Explicit DuckDB driver registration. Requiring this namespace registers the
  `duckdb` alias and `duckdb:` URI prefix with db.driver; it never loads the
  native library or touches the network by itself (jdbc.duckdb.native defers
  that to the first connection open)."
  (:require [clojure.string :as str]
            [db.export :as export]
            [db.jdbc-shim :as shim]
            [db.driver :as driver]
            [jdbc.proto :as proto]
            [jdbc.duckdb.native :as native]))

(def max-encoded-result-rows 100000)
(def max-encoded-result-bytes 67108864)
(def default-encoded-result-rows 100000)
(def default-encoded-result-bytes 16777216)

(def query-bytes-capability
  "Neutral db.export capability advertised by the DuckDB driver."
  {:version 1
   :formats {:parquet {:content-type "application/vnd.apache.parquet"
                       :extension "parquet"}}
   :limits {:max-rows max-encoded-result-rows
            :max-bytes max-encoded-result-bytes
            :default-max-rows default-encoded-result-rows
            :default-max-bytes default-encoded-result-bytes}
   :staging :private-temp-file})

(defn- spec-path [spec]
  (let [raw (if (string? spec)
              (subs spec (count "duckdb:"))
              (or (:subname spec) (:name spec) (:dbname spec) ":memory:"))
        raw (str raw)
        raw (if (str/starts-with? raw "//") (subs raw 2) raw)]
    (if (or (str/blank? raw) (= raw ":memory:")) ":memory:" raw)))

(def duckdb-driver
  (reify
    driver/Driver
    (descriptor [_]
      {:id :duckdb
       :aliases #{"duckdb"}
       :uri-prefixes ["duckdb:"]
       :product-name "DuckDB"
       :capabilities {:transactions :flat :generated-keys :none
                      :query-bytes query-bytes-capability}
       :constraints {:active-storage-paths :multiple
                     :handle-concurrency :serialized}
       :schema-sql nil})
    (open-handle [_ spec] (native/open! (spec-path spec)))
    (close-handle [_ handle] (native/close! handle))
    (execute-handle [_ handle sql params] (native/query-raw handle sql params))

    export/QueryBytesDriver
    (query-bytes-handle [_ handle sql params options]
      (native/query-parquet-bytes handle sql params options))))

(driver/register! duckdb-driver)

(defn query-bytes
  "Execute one trusted, result-bounded SELECT and return owned Parquet bytes.

  `query` is a SQL string or `[sql & params]`, including HoneySQL JDBC vectors.
  The only supported format is `:parquet`. Staging is private and internal; no
  filesystem path is accepted or returned."
  [conn query options]
  (export/query-bytes conn query options))

(defn append-rows!
  "Append bounded positional rows through DuckDB's native Appender API.

  `conn` is an ordinary clojure.jdbc/next.jdbc connection. `opts` requires
  `:table` and `:columns`; optional keys are `:schema` (default `main`) and
  `:max-rows` (default 10000).
  See the README for supported scalar types and failure/transaction semantics."
  [conn opts rows]
  (let [shim-conn (proto/connection conn)
        {:keys [handle]} (shim/driver-context shim-conn :duckdb)]
    (native/append-rows! handle opts rows)))
