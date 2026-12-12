(ns org.replikativ.streams-test
  (:require [clojure.core.async :as a]
            [clojure.java.io :as io]
            [demo :as demo]
            [clojure.test :refer [deftest is run-tests]]
            [kabel.middleware.transit :refer [transit]]
            [kabel.peer :as peer]
            [kabel.remote :as remote]
            [konserve.filestore :as fs]
            [konserve.memory :as mem]
            [konserve-sync.transport.kabel-pubsub :as kp]
            [org.replikativ.spindel.core :as sp]
            [org.replikativ.spindel.streams :as s]
            [org.replikativ.spindel.streams.kabel :as net]
            [superv.async :as sv]))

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
        open #(s/open! (fs/connect-fs-store (.getPath dir) :opts {:sync? true}))]
    (try
      (let [source (open)
            frozen (s/append-batch! source (range 80))]
        (doseq [batch (partition-all 13 (range 80 1200))] (s/append-batch! source batch))
        (let [reopened (open)]
          (is (= (s/snapshot source) (s/snapshot reopened)))
          (with-world [w]
            (is (= (vec (range 80)) (collect (s/position reopened frozen {:limit 17}))))
            (is (= (vec (range 27 1200)) (collect (s/position reopened (s/snapshot reopened) {:from 27 :limit 41})))))))
      (finally (doseq [f (reverse (file-seq dir))] (io/delete-file f))))))

(defn- peers [f]
  (let [sup (sv/dummy-supervisor)
        wire (comp remote/middleware (kp/server-middleware))
        client (peer/client-peer sup (random-uuid) wire)
        server (peer/client-peer sup (random-uuid) wire)
        up (a/chan 8)
        down (a/chan 8)
        op (symbol "test" (str (random-uuid)))
        service (remote/serve server {:authorize #(= op (:fn-name %))})]
    (try
      (peer/drain (wire (transit [sup server [up down]])))
      (peer/drain (wire (transit [sup client [down up]])))
      (f server client op)
      (finally
        ((:stop! service))
        (a/close! up)
        (a/close! down)
        (doseq [p [server client]]
          (a/close! (get-in @p [:volatile :chans 0]))
          (peer/unregister-peer! (:id @p)))
        (doseq [ch (:aborts sup)] (a/close! ch))))))

(defn- result [ch] (first (a/alts!! [ch (a/timeout 5000)])))

(deftest replication
  (peers
   (fn [server client _]
     (let [source (s/open! (memory))
           snap (s/append-batch! source (range 100))
           topic (random-uuid)
           stop (net/publish! server topic source)
           store (memory)
           local (s/replica store)
           seen (a/chan 10)
           subscribe #(net/replicate! client topic store (fn [h] (a/put! seen h)))]
       (try
         (is (:ok (result (subscribe))))
         (is (= snap (result seen)))
         (with-world [w]
           (is (= (vec (range 100)) (collect (s/position local))))
           (let [next-head (s/append! source 100)]
             (is (= next-head (result seen)))
             (is (= (vec (range 101)) (collect (s/position local)))))
           (is (thrown? Exception (s/append! local :refuse)))
           (result (net/stop-replication! client topic))
           (let [latest (s/append-batch! source (range 101 141))]
             (is (:ok (result (subscribe))))
             (is (= latest (result seen)))
             (is (= (vec (range 141)) (collect (s/position local))))))
         (finally (result (net/stop-replication! client topic)) (stop)))))))

(deftest range-rpc
  (peers
   (fn [server client op]
     (let [source (s/open! (memory))
           snap (s/append-batch! source [nil false :a :b :c])
           stop (net/register-reader! op source)
           fetch (net/reader client (:id @server) op)
           offsets (atom [])
           request (fn [q] (swap! offsets conj (:offset q)) (fetch q))]
       (try
         (with-world [w]
           (let [xs (s/position request snap {:limit 2})]
             (is (empty? @offsets))
             (is (= [nil] (collect (sp/take 1 xs))))
             (is (= [0] @offsets))
             (is (= [nil false :a :b :c] (collect xs)))
             (is (= [0 2 4] @offsets))))
         (finally (stop)))))))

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
        resume (fn [head] (sp/value (demo/project source head store :sum rf 0)))]
    (with-world [w]
      (is (= 3 (:value (resume (s/append-batch! source [1 2]))))))
    (with-world [w]
      (let [head (s/append! source 3)]
        (is (= 6 (:value (resume head))))
        (is (= 3 (:offset (resume head))))
        (is (= [1 2 3] @calls))
        (is (thrown? Exception (resume (assoc head :stream (random-uuid)))))))))

(deftest invalid-pages
  (with-world [w]
    (let [head {:stream (random-uuid) :end 2}]
      (doseq [rows [[] [[1 :gap]] [[0 :a] [0 :duplicate]] [[0 :a] [1 :b] [2 :overflow]]]]
        (is (thrown? Exception (sp/value (s/records (constantly rows) head 0 2))))))))

(defn -main [& _]
  (let [{:keys [fail error]} (run-tests 'org.replikativ.streams-test)]
    (shutdown-agents)
    (when (pos? (+ fail error)) (System/exit 1))))
