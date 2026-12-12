(ns node-smoke
  (:require [konserve.memory :as mem]
            [org.replikativ.spindel.core :as sp]
            [org.replikativ.spindel.streams :as log]))

(defn main []
  (let [store (mem/new-mem-store (atom {}) {:sync? true})
        writer (log/open! store)
        head (log/append-batch! writer (range 120))
        _ (log/append-batch! writer [nil false :last])
        reader (log/replica store)
        w (sp/world)
        timeout (js/setTimeout #(js/process.exit 1) 10000)]
    (sp/with-world w
      (let [frozen (log/position reader head {:from 83 :limit 7})
            tail (log/position reader (log/snapshot reader) {:from 120})]
        (sp/value-async
         (sp/into [] (sp/concat frozen tail))
         (fn [v err?]
           (js/clearTimeout timeout)
           (sp/release-world! w)
           (when (or err? (not= v (into (vec (range 83 120)) [nil false :last])))
             (js/console.error "Invalid log" v)
             (js/process.exit 1))
           (println "Node snapshot and resume passed")))))))
