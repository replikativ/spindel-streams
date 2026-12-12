(ns demo
  "Run twice with the same new directory to resume a room projection."
  (:require [konserve.core :as k]
            [org.replikativ.spindel.core :as sp]
            [org.replikativ.spindel.streams :as log]))

(def opts {:sync? true})

(defn- with-store [config f]
  (let [store (if (k/store-exists? config opts)
                (k/connect-store config opts)
                (k/create-store config opts))]
    (try (f store)
         (finally (k/release-store config store opts)))))

(defn- count-events [events checkpoints]
  (let [source (log/open! events)
        head (log/append-batch! source [{:author :alice} {:author :bob} {:author :alice}])
        w (sp/world)]
    (try
      (sp/with-world w
        (sp/value (log/project source head checkpoints :counts
                               (fn [counts event] (update counts (:author event) (fnil inc 0))) {})))
      (finally (sp/release-world! w)))))

(defn -main [& [path]]
  (let [dir (or path (str "target/room-" (random-uuid)))
        config (fn [name]
                 (let [file (java.io.File. dir name)]
                   {:backend :file :path (.getPath file)
                    :id (java.util.UUID/nameUUIDFromBytes
                         (.getBytes (.getCanonicalPath file) "UTF-8"))}))]
    (.mkdirs (java.io.File. dir))
    (try
      (with-store (config "timeline")
        (fn [events]
          (with-store (config "checkpoints")
            (fn [checkpoints] (println dir (count-events events checkpoints))))))
      (finally (shutdown-agents)))))
