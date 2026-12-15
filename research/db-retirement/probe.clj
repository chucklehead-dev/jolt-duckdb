(ns probe
  (:require [db.jdbc-shim :as shim]
            [jdbc.core :as jdbc]
            [jdbc.proto :as proto]
            [jdbc.duckdb.native :as native]
            [next.jdbc :as next]))

(def calls (atom []))

(defn execute [h sql params]
  (swap! calls conj sql)
  (native/query-raw h sql params))

(defn register! []
  (shim/register-driver!
   :duckdb
   {:uri-prefixes ["duckdb:"] :vendor-names #{"duckdb"}
    :product-name "DuckDB" :isolation 4 :returning? false
    :transactions :flat :generated-keys :none
    :connect (fn [spec]
               (when-not (or (= spec "duckdb::memory:")
                             (= spec {:vendor "duckdb"}))
                 (throw (ex-info "Memory only" {:spec spec})))
               (native/open! ":memory:"))
    :close native/close!
    :query-raw execute
    :update (fn [h sql params] (:count (execute h sql params)))
    :execute-any execute
    :execute-batch (fn [h sql groups] (mapv #(execute h sql %) groups))
    :max-params (constantly 1024)
    :operations
    {:append (fn [h rows]
               (native/append-rows! h {:table "items" :columns ["id"]} rows))
     :parquet (fn [h limit]
                (native/query-parquet-bytes
                 h "select id from items where id > ?" [0]
                 {:format :parquet :max-rows 5 :max-bytes limit}))}}))

(defn check [label expected actual]
  (when-not (= expected actual)
    (throw (ex-info (str label " expected " expected " got " actual) {})))
  (println "PASS" label))

(defn rejected? [f]
  (try (f) false (catch java.sql.SQLException _ true)))

(defn -main [& [mode]]
  (register!)
  (with-open [db (jdbc/connection {:vendor "duckdb"})]
    (check "vendor and binding" [{:n 42}] (jdbc/fetch db ["select cast(? as integer) as n" 42])))
  (let [db (jdbc/connection "jdbc:duckdb::memory:")
        c (proto/connection db)
        op #(shim/driver-operation c :duckdb %1 %2)
        ids #(jdbc/fetch db "select id from items order by id")]
    (try
      (next/execute! c ["create table items(id integer)"])
      (reset! calls [])
      (check "generated keys" "0A000"
             (try (next/execute! c ["insert into items values (99)"] {:return-keys true})
                  (catch java.sql.SQLException e (.getSQLState e))))
      (check "named keys" "0A000"
             (try (.prepareStatement c "insert into items values (99)" ["id"])
                  (catch java.sql.SQLException e (.getSQLState e))))
      (check "no SQL for keys" [] @calls)
      (check "batch counts" [1 1]
             (mapv :count (shim/execute-batch c "insert into items values (?)" [[1] [2]])))
      (.setAutoCommit c false)
      (check "append" 1 (op :append [[3]]))
      (check "visible in transaction" [{:id 1} {:id 2} {:id 3}] (ids))
      (.rollback c)
      (check "same handle rollback" [{:id 1} {:id 2}] (ids))
      (.setAutoCommit c true)
      (let [lease (shim/lease c (fn [_] nil))]
        (try
          (check "lease append" 1 (shim/driver-operation lease :duckdb :append [[4]]))
          (finally (.close lease)))
        (check "returned lease" true
               (rejected? #(shim/driver-operation lease :duckdb :append [[5]]))))
      (check "wrong vendor" true (rejected? #(shim/driver-operation c :other :append [[4]])))
      (check "unknown operation" true (rejected? #(op :missing nil)))
      (check "byte cap" "DuckDB Parquet export exceeds its byte cap"
             (try (op :parquet 1) (catch java.sql.SQLException e (.getMessage e))))
      (let [{:keys [bytes byte-count]} (op :parquet 1048576)]
        (check "owned size" byte-count (alength bytes))
        (check "Parquet framing" ["PAR1" "PAR1"]
               (mapv #(apply str (map char (take 4 (drop % bytes)))) [0 (- byte-count 4)])))
      (check "only lease write persisted" [{:id 1} {:id 2} {:id 4}] (ids))
      (.setAutoCommit c false)
      (reset! calls [])
      (check "savepoint rejected" true (rejected? #(.setSavepoint c)))
      (if (= mode "review")
        (do
          (doseq [[label f] [["named savepoint" #(.setSavepoint c "s")]
                             ["rollback to savepoint" #(.rollback c :sp)]
                             ["release savepoint" #(.releaseSavepoint c :sp)]]]
            (check label "0A000" (try (f) (catch java.sql.SQLException e (.getSQLState e)))))
          (check "no savepoint SQL" [] @calls))
        (check "control dispatched savepoint" ["SAVEPOINT jdbc_sp_0"] @calls))
      (.rollback c)
      (finally (.close db)))
    (check "closed" true (rejected? #(op :append [[5]])))))
