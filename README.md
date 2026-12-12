# Spindel Streams

[![Clojars Project](https://img.shields.io/clojars/v/org.replikativ/spindel-streams.svg)](https://clojars.org/org.replikativ/spindel-streams)
[![CircleCI](https://circleci.com/gh/replikativ/spindel-streams.svg?style=shield)](https://circleci.com/gh/replikativ/spindel-streams)
[![Slack](https://img.shields.io/badge/slack-join_chat-brightgreen.svg)](https://clojurians.slack.com/archives/CB7GJAN0L)

Read an append-only log as a [Spindel](https://github.com/replikativ/spindel)
sequence. Keep a snapshot to replay a fixed prefix or follow new appends
from a known offset. One writer owns one dedicated Konserve store.

## 📦 Try it

Add [Spindel Streams from Clojars](https://clojars.org/org.replikativ/spindel-streams)
to `deps.edn`, or use `org.replikativ/spindel-streams {:local/root "../spindel-streams"}`
for a sibling checkout. To try the example here, start a JVM REPL with
`clojure -M` in this repository.

```clojure
(require '[konserve.memory :as mem]
         '[org.replikativ.spindel.core :as sp]
         '[org.replikativ.spindel.streams :as log])

(def store (mem/new-mem-store (atom {}) {:sync? true}))
(def events (log/open! store))
(def head (log/append-batch! events [:opened :edited]))
(log/append! events :closed)

(def w (sp/world))
(sp/with-world w
  [(sp/value (sp/into [] (log/position events head)))
   (sp/value (sp/into [] (log/position events (log/snapshot events)
                                         {:from (:end head)})))])
;; => [[:opened :edited] [:closed]]
(sp/release-world! w)
```

A snapshot contains the stream ID, an exclusive end offset and a root
address once data exists. Later appends preserve that prefix. To resume
after a restart, save the stream ID and **next offset**. A Spindel position
belongs to its local sequence and world.

## 🌊 Follow a log

Use `(log/position events head {:follow? true :from (:end head)})` in
a world to read future values. Use `(log/records events head 0 32)` for
a finite sequence of `[offset value]` pairs. A head containing only
`:stream` follows the log. Pages are pulled on demand, with 32 records
by default and a maximum of 256. Local writers notify waiting readers.
Other sources use a 100 ms Spindel timer when caught up.

Page size limits read-ahead. A slow consumer never stalls a durable writer.
Use an in-memory Spindel stream with `:backpressure :subscribers` when
all registered consumers must keep pace. A fork inherits local read
progress. A live source still sees external appends in both worlds.

## 💾 Restart a projection

Run `clojure -M:demo target/room` twice. The file-backed example appends
three events per run and resumes per-author counts from a separate store.
`log/project` returns a fork-local task that saves the reducer state and
next offset together. Use one owner per checkpoint and a pure reducer.
A failed step can run again. External effects need their own idempotency.

The current implementation requires synchronous Konserve stores, including
JVM file stores and in-memory CLJS replicas. Run storage calls outside the
world gate or via `sp/offload`. Node blobs are content-addressed using a
diff-buffered persistent sorted set. The head is written last. Keep a
single writer across processes and handles. There is no writer election,
compaction or automatic deletion of old nodes.

For remote reads and full-store replication see
[Spindel Distributed](https://github.com/replikativ/spindel-distributed).

## Checks and releases

```sh
clojure -M:test
npm ci
clojure -M:cljs -m shadow.cljs.devtools.cli compile node
node target/test.js
clojure -T:build jar
```

CircleCI runs the checks on branches. Successful builds on
`main` deploy `org.replikativ/spindel-streams` to Clojars, then publish
the JAR on GitHub Releases. Version `0.1.N` uses the Git revision count for N.
Licensed under [Apache 2.0](LICENSE).
