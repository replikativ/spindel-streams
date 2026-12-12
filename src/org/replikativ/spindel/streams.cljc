(ns org.replikativ.spindel.streams
  "One ordered partition per dedicated Konserve store. The writer owns the
   store exclusively. Storage calls require a synchronous backend, e.g. a
   file store on the JVM or a memory replica in the browser."
  (:require [hasch.core :as hash]
            [konserve.core :as k]
            [org.replikativ.persistent-sorted-set :as pss]
            [org.replikativ.persistent-sorted-set.impl.nodes :as nodes]
            #?(:cljs [org.replikativ.persistent-sorted-set.impl.storage :refer [IStorage]])
            [org.replikativ.spindel.core :as sp])
  #?(:clj (:import [org.replikativ.persistent_sorted_set IStorage])))

(defprotocol Source
  (snapshot [source] "Immutable stream identity and exclusive end offset.")
  (read-page [source query] "Read a contiguous page of [offset value] pairs."))

(defprotocol PageReader
  (page-op [reader query]
    "Return a cancellable sp/await-op operation for a page request."))

(def ^:private sync-opts {:sync? true})
(def ^:private options
  {:branching-factor 32 :diff-buf-size 16
   :comparator (fn [[a] [b]] (compare a b))})

(defn- storage [store]
  ;; Plain node blobs cross Transit and Konserve without custom handlers.
  ;; Preserve buffered slots as well as child addresses.
  (let [ctx (nodes/reader-context {})
        put-node (fn [node]
                   (let [blob (nodes/node->blob node)
                         id (hash/uuid blob)]
                     (k/assoc store id blob {:immutable? true} sync-opts)
                     id))
        get-node (fn [id]
                   (let [blob (k/get store id nil sync-opts)]
                     (when-not blob (throw (ex-info "Missing PSS node" {:address id})))
                     ((if (:level blob) nodes/blob->branch nodes/blob->leaf) ctx blob)))]
    (reify IStorage
      #?@(:clj [(store [_ node] (put-node node))
                (restore [_ id] (get-node id))]
          :cljs [(store [_ node _] (put-node node))
                 (restore [_ id _] (get-node id))
                 (delete [_ _])])
      (markFreed [_ _])
      (accessed [_ _])
      (isFreed [_ _] false)
      (freedInfo [_ _] nil))))

(def max-page 256)

(defn- tree [storage root]
  (if root
    #?(:clj (pss/restore-by (:comparator options) root storage options)
       :cljs (pss/restore root storage options))
    (pss/sorted-set* options)))

(defrecord Partition [store storage writer]
  Source
  (snapshot [_] (or (k/get store ::head nil sync-opts)
                    (throw (ex-info "Partition has no head" {}))))
  (read-page [this {:keys [stream offset end limit]}]
    (let [head (snapshot this)
          until (if (nil? end) (:end head) end)]
      (when-not (and (= stream (:stream head)) (pos-int? limit) (<= limit max-page)
                     (nat-int? offset) (nat-int? until) (<= offset until (:end head)))
        (throw (ex-info "Invalid stream range" {:stream stream :offset offset :end end :limit limit})))
      ;; A partition only grows. A newer head contains the same frozen prefix.
      (let [stop (min (+ offset limit) until)]
        (if (= offset stop) []
            (vec (pss/slice (tree storage (:root head)) [offset] [(dec stop)])))))))

(defn replica
  "A read-only source over a synchronized store. Never initializes a missing head."
  [store]
  (->Partition store (storage store) nil))

(defn open!
  "Open the single writer. Keep one writer per store and call from the host."
  [store]
  (let [s (replica store)]
    (when-not (k/get store ::head nil sync-opts)
      (k/assoc store ::branches [:main] sync-opts)
      (k/assoc store ::head {:stream (random-uuid) :end 0} sync-opts))
    (assoc s :writer (atom false) :published (atom (:end (snapshot s))))))

(defn append-batch!
  "Append finite, portable values and publish one head after all nodes.
   Concurrent writer calls are refused. Returns the new snapshot."
  [{:keys [writer store storage] :as log} values]
  (when-not (and writer (compare-and-set! writer false true))
    (throw (ex-info "Requires the exclusive writer" {})))
  (try
    (let [{:keys [end root] :as head} (snapshot log)
          rows (mapv vector (range end (+ end (count values))) values)]
      (if (empty? rows)
        head
        (let [t (into (tree storage root) rows)
              address (pss/store t storage)
              updated (assoc head :root address :end (+ end (count rows)))]
          (k/assoc store ::head updated sync-opts)
          (reset! (:published log) (:end updated))
          updated)))
    (finally (reset! writer false))))

(defn append! [log value] (append-batch! log [value]))

(defn- check-page [{:keys [offset end limit] :as query} rows]
  (when-not (and (vector? rows) (<= (count rows) limit)
                 (or (nil? end) (and (seq rows) (<= (+ offset (count rows)) end)))
                 (every? true? (map-indexed (fn [i row]
                                              (and (vector? row) (= 2 (count row))
                                                   (= (+ offset i) (first row))))
                                            rows)))
    (throw (ex-info "Gap or invalid page" query)))
  rows)

(defn- wait-for-append [published offset]
  (fn [complete!]
    (let [id (random-uuid)
          wake (fn [end]
                 (when (> end offset)
                   (remove-watch published id)
                   (complete! true)))]
      (add-watch published id (fn [_ _ _ end] (wake end)))
      ;; Close the race between the empty read and registering the watch.
      (wake @published)
      (fn [] (remove-watch published id) :joined))))

(defn records
  "Pull [offset value] pairs. A snapshot fixes the exclusive end. Passing
   just {:stream id} follows future appends, including after a world fork.
   The local writer wakes readers on publication. Other sources recheck
   after a 100 ms Spindel timer when empty. A remote request function may
   return a Promise in JavaScript. Persist the stream id and next offset,
   since position-id identifies the local pull sequence."
  [source {:keys [stream end]} start limit]
  (when-not (and (some? stream) (nat-int? start) (pos-int? limit) (<= limit max-page)
                 (or (nil? end) (and (nat-int? end) (<= start end))))
    (throw (ex-info "Invalid reader bounds" {:offset start :end end :limit limit})))
  (let [published (when (instance? Partition source) (:published source))
        request (if (satisfies? Source source) (partial read-page source) source)]
    (sp/aseq [state [start nil]]
             (let [[offset pending] state]
               (when (not= offset end)
                 (loop [rows pending]
                   (if (seq rows)
                     [(first rows) [(inc offset) (next rows)]]
                     (let [query {:stream stream :offset offset :end end :limit limit}
                           page (if (satisfies? PageReader source)
                                  (sp/await-op (page-op source query))
                                  (sp/offload #(request query)))]
                       (check-page query page)
                       (when (empty? page)
                         (if published
                           (sp/external (wait-for-append published offset))
                           (sp/sleep 100)))
                       (recur page)))))))))

(defn position
  "An ordinary Spindel position over a frozen range (default). Pass
   :follow? true for a live input. :from defaults to zero, :limit to 32."
  ([source] (position source (snapshot source) {}))
  ([source head] (position source head {}))
  ([source head {:keys [from limit follow?] :or {from 0 limit 32}}]
   (sp/map second (records source (if follow? (select-keys head [:stream]) head) from limit))))

(defn project
  "One owner per checkpoint. Save the next offset and pure accumulator
   together. The reducer may run again after interruption."
  [source head store projection rf init]
  (sp/task-with {:fork-local? true}
                (let [owner {:stream (:stream head) :projection projection}
                      saved (sp/offload #(k/get store projection (assoc owner :offset 0 :value init) {:sync? true}))]
                  (when-not (= owner (select-keys saved [:stream :projection]))
                    (throw (ex-info "Checkpoint belongs to another stream or projection" owner)))
                  (loop [p (records source head (:offset saved) 32) state saved]
                    (if-let [[[offset x] tail] (sp/await p)]
                      (let [updated (assoc state :offset (inc offset) :value (rf (:value state) x))]
                        (sp/offload #(k/assoc store projection updated {:sync? true}))
                        (recur tail updated))
                      state)))))
