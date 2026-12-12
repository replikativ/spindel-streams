(ns demo
  "Run twice with the same new directory to resume a room projection."
  (:require [konserve.filestore :as fs]
            [org.replikativ.spindel.core :as sp]
            [org.replikativ.spindel.streams :as log]))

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
        (println dir (sp/value (log/project source head checkpoints :counts
                                            (fn [counts event] (update counts (:author event) (fnil inc 0))) {}))))
      (finally (sp/release-world! w) (shutdown-agents)))))
