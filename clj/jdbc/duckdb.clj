(ns jdbc.duckdb
  "Explicit DuckDB driver registration. Requiring this namespace registers the
  `duckdb` alias and `duckdb:` URI prefix with db.driver; it never loads the
  native library or touches the network by itself (jdbc.duckdb.native defers
  that to the first connection open)."
  (:require [clojure.string :as str]
            [db.driver :as driver]
            [jdbc.duckdb.native :as native]))

(defn- spec-path [spec]
  (let [raw (if (string? spec)
              (subs spec (count "duckdb:"))
              (or (:subname spec) (:name spec) (:dbname spec) ":memory:"))
        raw (str raw)
        raw (if (str/starts-with? raw "//") (subs raw 2) raw)]
    (if (or (str/blank? raw) (= raw ":memory:")) ":memory:" raw)))

(def duckdb-driver
  (reify driver/Driver
    (descriptor [_]
      {:id :duckdb
       :aliases #{"duckdb"}
       :uri-prefixes ["duckdb:"]
       :product-name "DuckDB"
       :capabilities {:transactions :flat :generated-keys :none}
       :constraints {:active-storage-paths :multiple}
       :schema-sql nil})
    (open-handle [_ spec] (native/open! (spec-path spec)))
    (close-handle [_ handle] (native/close! handle))
    (execute-handle [_ handle sql params] (native/query-raw handle sql params))))

(driver/register! duckdb-driver)
