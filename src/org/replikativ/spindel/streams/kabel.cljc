(ns org.replikativ.spindel.streams.kabel
  "Two independent paths over configured Kabel peers. The embedding host
   owns the peers, topics and authorization. Only publish dedicated stores."
  (:require [clojure.core.async :as a]
            [kabel.remote :as remote]
            [konserve-sync.transport.kabel-pubsub :as sync]
            [konserve-sync.walkers.pss :as walker]
            [org.replikativ.spindel.streams :as streams]))

(defn register-reader!
  "Expose bounded reads under a distinct RPC name on the serving process.
   Configure remote/serve separately with the application's authorization."
  [op source]
  (remote/register! op
                    (fn [query]
                      #?(:clj (a/thread (try (streams/read-page source query)
                                             (catch Throwable t t)))
                         :cljs (streams/read-page source query))))
  #(remote/unregister! op))

(defn reader
  "Create a request function for streams/records and streams/position."
  [peer server-id op]
  (fn [query]
    (let [reply (remote/invoke peer server-id op query {:timeout-ms 5000})]
      #?(:clj (let [v (a/<!! reply)] (if (instance? Throwable v) (throw v) v))
         :cljs (js/Promise. (fn [ok fail]
                              (a/take! reply #(if (instance? js/Error %) (fail %) (ok %)))))))))

(def ^:private sync-options
  (assoc (walker/make-pss-sync-opts ::streams/branches (constantly ::streams/head) true :addresses)
         :always-send-mutable? true))

(defn publish!
  "Expose a dedicated partition via Konserve Sync. Returns teardown."
  [peer topic log]
  (sync/register-store! peer topic (:store log) sync-options)
  #(sync/unregister-store! peer topic))

(defn replicate!
  "Subscribe a local Konserve store to an entire log. After handshake or
   live head updates call on-head with the new snapshot. Returns a channel."
  [peer topic store on-head]
  (sync/subscribe-store! peer topic store
                         (assoc sync-options :on-key-update
                                (fn [key value _]
                                  (when (= key ::streams/head) (on-head value))))))

(defn stop-replication! [peer topic] (sync/unsubscribe-store! peer topic))
