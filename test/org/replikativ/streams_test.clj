(ns org.replikativ.streams-test
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is run-tests]]
            [konserve.core :as k]
            [konserve.memory :as mem]
            [org.replikativ.spindel.core :as sp]
            [org.replikativ.spindel.streams :as s]))

(defn memory [] (mem/new-mem-store (atom {}) {:sync? true}))

(defmacro with-world [[w] & body]
  `(let [~w (sp/world)]
     (try (sp/with-world ~w ~@body)
          (finally
            (sp/release-world! ~w)
            (is (true? (sp/await-complete ~w 5000 false)))))))

(defn collect [xs] (sp/value (sp/into [] xs) 10000 ::timeout))

(deftest persistence
  (let [dir (.toFile (java.nio.file.Files/createTempDirectory "streams" (make-array java.nio.file.attribute.FileAttribute 0)))
        config {:backend :file :id (random-uuid) :path (.getPath (io/file dir "timeline"))}
        opts {:sync? true}]
    (try
      (let [store (k/create-store config opts)
            [frozen head] (try
                            (let [source (s/open! store)
                                  frozen (s/append-batch! source (range 80))]
                              (doseq [batch (partition-all 13 (range 80 1200))]
                                (s/append-batch! source batch))
                              [frozen (s/snapshot source)])
                            (finally (k/release-store config store opts)))
            connection (k/connect-store config opts)]
        (try
          (let [reopened (s/open! connection)]
            (is (= head (s/snapshot reopened)))
            (with-world [w]
              (is (= (vec (range 80)) (collect (s/position reopened frozen {:limit 17}))))
              (is (= (vec (range 27 1200)) (collect (s/position reopened head {:from 27 :limit 41}))))))
          (finally (k/release-store config connection opts))))
      (finally (doseq [f (reverse (file-seq dir))] (io/delete-file f))))))

(deftest follow-and-fork
  (let [log (s/open! (memory))
        old (s/append! log :before)]
    (with-world [parent]
      (let [xs (s/position log old)
            live (s/position log old {:follow? true :from 1})
            child (sp/fork! parent)]
        (try
          (is (= ::waiting (sp/value live 10 ::waiting)))
          (s/append! log :after)
          (sp/with-world child
            (is (= [:before] (collect (sp/in-world child xs))))
            (is (= [:after] (collect (sp/take 1 (sp/in-world child live))))))
          (is (= [:after] (collect (sp/take 1 live))))
          (finally (sp/release-world! child)))))))

(deftest fork-during-live-wait
  (let [log (s/open! (memory))
        published (:published log)
        readers #(count (.getWatches ^clojure.lang.IRef published))
        wait-for (fn [n]
                   (let [deadline (+ 3000 (System/currentTimeMillis))]
                     (loop []
                       (cond (= n (readers)) true
                             (> (System/currentTimeMillis) deadline) false
                             :else (do (Thread/sleep 5) (recur))))))]
    (with-world [parent]
      (let [xs (s/position log (s/snapshot log) {:follow? true})
            result (sp/task (first (sp/await xs)))]
        (is (wait-for 1))
        (let [child (sp/fork! parent)]
          (try
            ;; The child starts dormant. Demand the inherited task before publishing.
            (sp/with-world child
              (is (= ::waiting (sp/value (sp/in-world child result) 20 ::waiting))))
            (is (wait-for 2))
            (s/append! log :new)
            (is (= :new (sp/value result 3000 ::timeout)))
            (sp/with-world child
              (is (= :new (sp/value (sp/in-world child result) 3000 ::timeout))))
            (is (zero? (readers)))
            (finally (sp/release-world! child))))))
    (with-world [w]
      (let [xs (s/position log (s/snapshot log) {:follow? true :from 1})]
        (sp/task (sp/await xs))
        (is (wait-for 1))))
    (is (zero? (readers)))))

(deftest checkpoint-resume
  (let [source (s/open! (memory))
        store (memory)
        calls (atom [])
        rf (fn [total x] (swap! calls conj x) (+ total x))
        resume (fn [head] (sp/value (s/project source head store :sum rf 0)))]
    (with-world [w]
      (is (= 3 (:value (resume (s/append-batch! source [1 2]))))))
    (with-world [w]
      (let [head (s/append! source 3)]
        (is (= 6 (:value (resume head))))
        (is (= 3 (:offset (resume head))))
        (is (= [1 2 3] @calls))
        (is (thrown? Exception (resume (assoc head :stream (random-uuid)))))))))

(deftest lazy-pages
  (let [source (s/open! (memory))
        head (s/append-batch! source [nil false :a :b :c])
        offsets (atom [])
        request (fn [q] (swap! offsets conj (:offset q)) (s/read-page source q))]
    (with-world [w]
      (let [xs (s/position request head {:limit 2})]
        (is (empty? @offsets))
        (is (= [nil] (collect (sp/take 1 xs))))
        (is (= [0] @offsets))
        (is (= [nil false :a :b :c] (collect xs)))
        (is (= [0 2 4] @offsets))))))

(deftest invalid-pages
  (with-world [w]
    (let [head {:stream (random-uuid) :end 2}]
      (doseq [rows [[] [[1 :gap]] [[0 :a] [0 :duplicate]] [[0 :a] [1 :b] [2 :overflow]]]]
        (is (thrown? Exception (sp/value (s/records (constantly rows) head 0 2))))))))

(defn -main [& _]
  (let [{:keys [fail error]} (run-tests 'org.replikativ.streams-test)]
    (shutdown-agents)
    (when (pos? (+ fail error)) (System/exit 1))))
