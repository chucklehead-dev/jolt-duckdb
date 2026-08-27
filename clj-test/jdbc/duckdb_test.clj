(ns jdbc.duckdb-test
  (:require [db.jdbc]
            [honey.sql :as sql]
            [jdbc.core :as jdbc]
            [jdbc.duckdb]
            [jdbc.duckdb-property-test :as property]
            [jdbc.proto :as proto]))

(def failures (atom 0))
(defn- check [label expected actual]
  (if (= expected actual) (println "  ok  " label)
      (do (swap! failures inc)
          (println "  FAIL" label "- expected" (pr-str expected) "got" (pr-str actual)))))
(defn- throws? [f] (try (f) false (catch Throwable _ true)))

(defn -main [& _]
  (reset! failures 0)
  (println "DuckDB driver conformance")
  (with-open [conn (jdbc/connection "duckdb::memory:")]
    (check "product metadata" "DuckDB"
           (.getDatabaseProductName (.getMetaData (proto/connection conn))))
    (check "DDL count" 0 (jdbc/execute! conn "create table item (id bigint, name varchar, payload blob)"))
    (check "typed parameters and insert count" 1
           (jdbc/execute! conn ["insert into item values (?, ?, ?)" 1 "one" (byte-array [0 -1 2])]))
    (check "nil binding" 1 (jdbc/execute! conn ["insert into item values (?, ?, ?)" 2 nil (byte-array [])]))
    (check "scalar decoding" {:b true :i 42 :d 1.5 :s "hello" :n nil}
           (jdbc/fetch-one conn "select true b, 42::bigint i, 1.5::double d, 'hello' s, NULL::varchar n"))
    (let [row (jdbc/fetch-one
               conn
               "select date '1969-12-31' d, timestamp '1969-12-31 23:59:59.999999' ts")]
      (check "DATE decoding uses LocalDate" java.time.LocalDate (class (:d row)))
      (check "DATE decoding preserves pre-epoch values" "1969-12-31" (str (:d row)))
      (check "TIMESTAMP decoding uses LocalDateTime" java.time.LocalDateTime (class (:ts row)))
      (check "TIMESTAMP decoding preserves negative subsecond values"
             "1969-12-31T23:59:59.999999" (str (:ts row))))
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
    (check "LocalDateTime binding rejects sub-microsecond precision"
           true
           (throws? #(jdbc/fetch-one
                      conn
                      ["select ? ts"
                       (java.time.LocalDateTime/ofEpochSecond
                        0 1 java.time.ZoneOffset/UTC)])))
    (check "LocalDate binding rejects values outside DuckDB's day range"
           true
           (throws? #(jdbc/fetch-one
                      conn
                      ["select ? d" (java.time.LocalDate/of 999999999 12 31)])))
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
    (jdbc/atomic conn (jdbc/execute! conn ["insert into item values (?, ?, ?)" 3 "tx" nil]))
    (check "flat transaction commits" 1
           (:n (jdbc/fetch-one conn "select count() n from item where id=3")))
    (check "flat nested transaction rejects" true
           (throws? #(jdbc/atomic conn (jdbc/atomic conn nil))))
    (check "generated keys reject before SQL" true
           (throws? #(jdbc/insert! conn :item {:id 4 :name "four"} {:returning true}))))
  (let [conn (jdbc/connection "duckdb::memory:")]
    (.close conn) (.close conn)
    (check "idempotent close and use-after-close" true
           (throws? #(jdbc/fetch conn "select 1"))))
  (property/run-properties!)
  (if (zero? @failures) (println "all checks passed")
      (throw (ex-info (str @failures " checks failed") {:failures @failures}))))
