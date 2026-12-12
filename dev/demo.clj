(ns demo
  "Run twice with the same new directory to resume a room projection."
  (:require [konserve.core :as k]
            [konserve.filestore :as fs]
            [org.replikativ.spindel.core :as sp]
            [org.replikativ.spindel.streams :as log]))

(defn project
  "One owner per checkpoint. Save the next offset and pure accumulator
   together. The reducer may run again after interruption."
  [source head store projection rf init]
  (sp/task-with {:fork-local? true}
    (let [owner {:stream (:stream head) :projection projection}
          saved (sp/offload #(k/get store projection (assoc owner :offset 0 :value init) {:sync? true}))]
      (when-not (= owner (select-keys saved [:stream :projection]))
        (throw (ex-info "Checkpoint belongs to another stream or projection" owner)))
      (loop [p (log/records source head (:offset saved) 32) state saved]
        (if-let [[[offset x] tail] (sp/await p)]
          (let [updated (assoc state :offset (inc offset) :value (rf (:value state) x))]
            (sp/offload #(k/assoc store projection updated {:sync? true}))
            (recur tail updated))
          state)))))

(defn -main [& [path]]
  (let [dir (or path (str "target/room-" (random-uuid)))
        _ (.mkdirs (java.io.File. dir))
        store #(fs/connect-fs-store (str dir "/" %) :opts {:sync? true})
        source (log/open! (store "timeline"))
        checkpoints (store "checkpoints")
        head (log/append-batch! source [{:author :alice} {:author :bob} {:author :alice}])
        w (sp/world)]
    (try
      (sp/with-world w
        (println dir (sp/value (project source head checkpoints :counts
                                        (fn [counts event] (update counts (:author event) (fnil inc 0))) {}))))
      (finally (sp/release-world! w) (shutdown-agents)))))
