(ns rustfs.jepsen.expansion
  "Release gate for the expansion regressions tracked in rustfs/backlog#3412.

  Enforces the RustFS pool expansion product contract:
    - Strict uniform stripe width W and effective EC parity M across all pools
    - Positive 1x1 + 1x1 expansion, multi-set variable-shape same-width pools
      (1x4 + 2x2, 4x4 [1x16] + 4x8 [2x16]), and 4x2 / 4x4 / 4x8 topologies
    - Negative rejection of mixed stripe widths (2x4 + 1x4, 1x1 + 1x4),
      parity-capacity violations, and per-node EC / stripe-width config drift
      even when all nodes share identical RUSTFS_VOLUMES
    - Both file-staged (:append) and direct API volumesSpec (:direct-append)
      hot expansion with pre-restart on-disk config persistence verification
    - Node-by-node rolling restart + simultaneous full restart booting solely
      from RUSTFS_CONFIG_FILE on each node
    - Cross-node cutover canaries across coordinator, retained peers, and
      joining nodes
    - Expansion-window fault injection (peer commit drop/partition, read-only
      config write failure, lost-response retry idempotency)
    - Rebalance (start/status/409 conflicts) and decommission safety checks."
  (:require [clojure.edn :as edn]
            [clojure.set :as set]
            [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [jepsen.util :as util]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as db]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(def profiles
  {:1x1 {:width 1 :parity 0 :nodes 1 :drives-per-node 1 :set-count 1}
   :1x2 {:width 2 :parity 1 :nodes 1 :drives-per-node 2 :set-count 1}
   :1x4 {:width 4 :parity 2 :nodes 1 :drives-per-node 4 :set-count 1}
   :2x2 {:width 4 :parity 2 :nodes 2 :drives-per-node 2 :set-count 1}
   :2x4 {:width 8 :parity 4 :nodes 2 :drives-per-node 4 :set-count 1}
   :3x2 {:width 6 :parity 3 :nodes 3 :drives-per-node 2 :set-count 1}
   :4x2 {:width 8 :parity 4 :nodes 4 :drives-per-node 2 :set-count 1}
   :4x4 {:width 16 :parity 4 :nodes 4 :drives-per-node 4 :set-count 1}
   :4x8 {:width 16 :parity 4 :nodes 4 :drives-per-node 8 :set-count 2}})

;; Pinned admission-policy revision. Hot and cold evidence must record the same value.
(def admission-policy-commit "7aac2a2c5b7c882e68c1ce017d8256be2feea27f")

(def startup-scenarios
  {:startup-1x2 :1x4
   :startup-1x3 :1x4
   :startup-2x1 :2x2
   :startup-3x1 :3x2
   :startup-low-parity :3x2
   :startup-zero-parity :3x2})

(def multi-shape-scenarios
  "Positive variable-shape same-width multi-pool scenarios."
  {:shape-1x4-2x2 {:baseline :1x4 :joining :2x2}
   :multiset-4x4-4x8 {:baseline :4x4 :joining :4x8}})

(def negative-scenario-specs
  "Negative scenarios expecting strict policy rejection in both hot and cold modes."
  {:mixed-width {:baseline :2x4 :joining :1x4}
   :snsd-mixed-width {:baseline :1x1 :joining :1x4}
   :parity-capacity {:baseline :2x4 :joining :1x4}
   :parity-drift {:baseline :3x2 :joining :3x2}
   :retained-ec-drift {:baseline :3x2 :joining :3x2}
   :stripe-width-drift {:baseline :2x4 :joining :2x4}})

(def fault-scenarios
  "Hot expansion-window fault injection scenarios."
  #{:fault-peer-commit-drop
    :fault-config-write-ro
    :fault-retry-idempotency})

(def ^:private append-topologies
  (set (keys profiles)))

(def ^:private fault-peer-topologies
  #{:2x2 :2x4 :3x2 :4x2 :4x4 :4x8})

(def ^:private fault-general-topologies
  #{:1x2 :1x4 :2x2 :2x4 :3x2 :4x2 :4x4 :4x8})

(def scenarios
  (-> #{}
      (into [:append :direct-append])
      (into (keys multi-shape-scenarios))
      (into (keys negative-scenario-specs))
      (into fault-scenarios)
      (into (keys startup-scenarios))))

(defn negative-scenario? [scenario]
  (boolean (contains? negative-scenario-specs scenario)))

(defn fault-scenario? [scenario]
  (boolean (contains? fault-scenarios scenario)))

(defn drift-scenario? [scenario]
  (boolean (#{:parity-drift :retained-ec-drift :stripe-width-drift} scenario)))

(defn positive-append-scenario? [scenario]
  (not (or (negative-scenario? scenario) (contains? startup-scenarios scenario))))

(defn scenario-joining-topology
  "Return the topology of Pool 1 (the joining pool) for `topology` and `scenario`."
  [topology scenario]
  (or (get-in multi-shape-scenarios [scenario :joining])
      (get-in negative-scenario-specs [scenario :joining])
      topology))

(defn required-nodes
  "Exact total number of cluster nodes required for `topology` and `scenario`."
  [topology scenario]
  (let [base-spec (or (profiles topology)
                      (throw (ex-info "Unsupported expansion-gate topology." {:topology topology})))]
    (if (contains? startup-scenarios scenario)
      (:nodes base-spec)
      (let [join-spec (profiles (scenario-joining-topology topology scenario))]
        (+ (:nodes base-spec) (:nodes join-spec))))))

(defn node-drives-map
  "Map each node name in `nodes` to the number of data drives it needs for
  `topology` and `scenario` (supporting variable-shape pools such as 4x4+4x8
  and 1x4+2x2)."
  [nodes topology scenario]
  (let [base-spec (profiles topology)
        join-spec (profiles (scenario-joining-topology topology scenario))
        base-count (:nodes base-spec)
        base-nodes (take base-count nodes)
        join-nodes (drop base-count nodes)]
    (merge (zipmap (map topo/node-name base-nodes) (repeat (:drives-per-node base-spec)))
           (zipmap (map topo/node-name join-nodes) (repeat (:drives-per-node join-spec))))))

(defn scenario-supported? [topology mode scenario]
  (cond
    (= :append scenario)
    (and (contains? append-topologies topology) (contains? #{:hot :cold} mode))

    (= :direct-append scenario)
    (and (contains? append-topologies topology) (= :hot mode))

    (contains? multi-shape-scenarios scenario)
    (and (= topology (get-in multi-shape-scenarios [scenario :baseline]))
         (contains? #{:hot :cold} mode))

    (contains? negative-scenario-specs scenario)
    (and (= topology (get-in negative-scenario-specs [scenario :baseline]))
         (contains? #{:hot :cold} mode))

    (contains? startup-scenarios scenario)
    (and (= topology (startup-scenarios scenario)) (= :cold mode))

    (= :fault-peer-commit-drop scenario)
    (and (contains? fault-peer-topologies topology) (= :hot mode))

    (contains? #{:fault-config-write-ro :fault-retry-idempotency} scenario)
    (and (contains? fault-general-topologies topology) (= :hot mode))

    :else false))

(defn policy
  "Fixture environment override. Otherwise exercise CLI topology and RustFS STANDARD parity."
  [topology scenario]
  (when-not (profiles topology)
    (throw (ex-info "Unsupported expansion-gate topology." {:topology topology})))
  (case scenario
    :mixed-width {:RUSTFS_STORAGE_CLASS_STANDARD "EC:2"}
    :parity-capacity {:RUSTFS_STORAGE_CLASS_STANDARD "EC:4"}
    :retained-ec-drift {:RUSTFS_STORAGE_CLASS_STANDARD "EC:3"}
    :stripe-width-drift {:RUSTFS_ERASURE_SET_DRIVE_COUNT "8"}
    :startup-low-parity {:RUSTFS_STORAGE_CLASS_STANDARD "EC:1"}
    :startup-zero-parity {:RUSTFS_STORAGE_CLASS_STANDARD "EC:0"}
    {}))

(defn node-loss-expectation [{:keys [width parity nodes]}]
  (let [data (- width parity)
        write-quorum (+ data (if (= data parity) 1 0))
        remaining (- width (quot width nodes))]
    {:remaining remaining :read-quorum data :write-quorum write-quorum
     :read-available? (>= remaining data) :write-available? (>= remaining write-quorum)}))

(defn- directed-quorum? [test]
  (and (#{:append :direct-append} (:expansion-scenario test))
       (#{:2x2 :3x2 :4x2 :4x4 :4x8} (:topology test))))

(defn- require! [condition message evidence]
  (when-not condition (throw (ex-info message evidence))))

(defn- json-escape [s]
  (-> (str s)
      (str/replace "\\" "\\\\")
      (str/replace "\"" "\\\"")))

(defn direct-volumes-payload
  "Build JSON request body carrying an inline `volumesSpec` for direct API submission."
  ([mode volumes-spec]
   (str "{\"mode\":\"" (json-escape mode) "\",\"volumesSpec\":\"" (json-escape volumes-spec) "\"}"))
  ([mode volumes-spec apply?]
   (str "{\"apply\":" (boolean apply?)
        ",\"mode\":\"" (json-escape mode)
        "\",\"volumesSpec\":\"" (json-escape volumes-spec) "\"}")))

(defn- node-endpoint [test node]
  (topo/endpoint-url node (:s3-port test)))

(defn- request! [test http node route & [body]]
  (admin/admin-request!
   (merge (select-keys test [:access-key :secret-key])
          {:http http :endpoint (node-endpoint test node) :path (admin/paths route)
           :method (if body "POST" "GET")
           :body body :headers (if body {"content-type" "application/json"} {})
           :timeout-ms (if (#{:pool-maintenance-exit :pool-reload} route) 180000 20000)})))

(defn- raw-post! [test http node path body]
  (admin/admin-request!
   (merge (select-keys test [:access-key :secret-key])
          {:http http :endpoint (node-endpoint test node) :path path
           :method "POST"
           :body body :headers (if (seq body) {"content-type" "application/json"} {})
           :timeout-ms 20000})))

(defn- record-response!
  [trace test http node route & [body]]
  (let [response (request! test http node route body)]
    (swap! trace conj {:node node :route route :status (:status response) :body (:body response)})
    response))

(defn- require-document! [response predicate message]
  (let [doc (admin/response-json response)]
    (require! (and (= 200 (:status response)) (map? doc) (predicate doc))
              message (select-keys response [:status :body]))
    doc))

(defn- pools [doc]
  (mapv #(select-keys % ["poolIndex" "cmdLine" "setCount" "drivesPerSet"
                        "parityDrives" "dataDrives" "endpointCount" "hosts"])
        (get doc "activePools")))

(defn- volumes-vector [volumes]
  (vec (str/split volumes #"\s+")))

(defn geometry-valid?
  "Validate effective multi-pool geometry, supporting both single-set (setCount=1)
  and multi-set (e.g. 4x8 with setCount=2, drivesPerSet=16, endpointCount=32) pools."
  [doc volumes geometry]
  (let [expected (volumes-vector volumes)
        entries (pools doc)]
    (and (= expected (get doc "activeVolumes"))
         (== (count expected) (get doc "activePoolCount" 0) (count entries) (count geometry))
         (every? true?
                 (map-indexed
                  (fn [index pool]
                    (let [{:keys [width parity set-count] :or {set-count 1}} (nth geometry index)
                          expected-endpoints (* set-count width)]
                      (and (== index (get pool "poolIndex" -1))
                           (= (nth expected index) (get pool "cmdLine"))
                           (== set-count (get pool "setCount" 0))
                           (== width (get pool "drivesPerSet" 0))
                           (== expected-endpoints (get pool "endpointCount" 0))
                           (== parity (get pool "parityDrives" -1))
                           (== (- width parity) (get pool "dataDrives" -1)))))
                  entries)))))

(defn- clean-topology? [doc]
  (and (false? (get doc "active"))
       (nil? (get doc "pendingCommit"))
       (seq (get doc "deploymentId"))))

(defn- snapshot!
  [trace test http nodes volumes geometry]
  (let [observations
        (into {} (for [node nodes]
                   [node (require-document!
                          (record-response! trace test http node :pool-maintenance-status)
                          #(and (clean-topology? %) (geometry-valid? % volumes geometry))
                          "Node has unexpected effective topology or maintenance status.")]))]
    (require! (and (seq observations)
                   (apply = (map #(get % "deploymentId") (vals observations)))
                   (apply = (map pools (vals observations))))
              "The cluster disagrees about the active topology." {:observations observations})
    observations))

(defn- process-snapshot! [test nodes]
  (c/on-nodes test nodes (fn [_ _] (c/su (db/node-process!)))))

(defn- config-snapshot!
  [test nodes volumes policy]
  (let [observations (c/on-nodes test nodes (fn [_ _] (c/su (db/expansion-config!))))
        expected (assoc policy :RUSTFS_VOLUMES volumes)]
    (require! (and (= (set nodes) (set (keys observations)))
                   (every? #(= expected %) (vals observations)))
              "The recorded startup configuration would open a different topology."
              {:nodes nodes :expected expected :observations observations})
    observations))

(defn node-format-expectations
  "Compute per-node expected drive count, stripe width, and set count from `nodes` and `geometry`."
  [nodes geometry]
  (zipmap nodes
          (mapcat (fn [{:keys [nodes width set-count drives-per-node] :or {set-count 1} :as pool}]
                    (let [per-node (or drives-per-node (quot (* set-count width) nodes))]
                      (repeat nodes (assoc pool :set-count set-count :drive-count per-node))))
                  geometry)))

(defn- format-snapshot! [test nodes by-node]
  (c/on-nodes
   test nodes
   (fn [_ node]
     (c/su
      (let [{:keys [drive-count]} (get by-node node)]
        (mapv (fn [i]
                (let [dir (topo/data-dir i)
                      doc (admin/response-json {:status 200
                                                :body (c/exec :cat (str dir "/.rustfs.sys/format.json"))})
                      xl (or (get doc "xl") (get doc "erasure"))
                      disk (get xl "this")
                      sets (get xl "sets")]
                  (require! (and (seq (get doc "id")) (seq disk) (seq sets)
                                 (= 1 (count (filter #{disk} (mapcat identity sets)))))
                            "Invalid on-disk format identity."
                            {:dir dir :id (get doc "id") :disk disk :sets sets})
                  {:id (get doc "id") :disk disk :sets sets}))
              (range 1 (inc drive-count))))))))

(defn formats-valid?
  "Pure validator verifying on-disk format.json membership, deployment ID, and
  multi-set erasure stripe dimensions (supporting setCount >= 1)."
  [formats by-node deployment]
  (let [all-disks (mapcat val formats)]
    (and (= (set (keys formats)) (set (keys by-node)))
         (= (count all-disks) (count (set (map :disk all-disks))))
         (every? (fn [[node disks]]
                   (let [{:keys [width drive-count set-count] :or {set-count 1}} (get by-node node)
                         expected-sets (vec (repeat set-count width))]
                     (and (= drive-count (count disks))
                          (every? #(and (= deployment (:id %))
                                        (= expected-sets (mapv count (:sets %))))
                                  disks))))
                 formats))))

(defn- require-formats! [formats by-node deployment]
  (require! (formats-valid? formats by-node deployment)
            "The retained or added disk format differs from deployed geometry."
            {:formats formats :expected by-node :deployment deployment}))

(defn- boot!
  [test nodes]
  (c/on-nodes test nodes (fn [t n] (c/su (db/start-node! t n)))))

(defn- stop!
  [test nodes]
  (c/on-nodes test nodes (fn [t n] (c/su (db/stop-node! t n)))))

(defn- ready!
  [test nodes]
  (c/on-nodes test nodes (fn [t n] (db/wait-ready! t n))))

(defn- begin! [trace test http coordinator mode]
  (require-document!
   (record-response! trace test http coordinator :pool-maintenance-enter
                     (str "{\"mode\":\"" mode "\"}"))
   #(and (true? (get % "active")) (true? (get % "configLocked")))
   "Failed to enter RustFS pool maintenance."))

(defn- await-preflight! [trace test http coordinator body]
  (let [deadline (+ (System/nanoTime) (* 75 1000000000))]
    (loop []
      (let [response (record-response! trace test http coordinator :pool-preflight body)]
        (if (or (true? (get (admin/response-json response) "readyForHotReload"))
                (>= (System/nanoTime) deadline))
          (require-document! response
                             #(and (true? (get % "readyForHotReload"))
                                   (true? (get % "maintenanceActive")))
                             "Hot-expansion preflight did not converge.")
          (do (Thread/sleep 1000) (recur)))))))

(defn successful-reload?
  "Reject partial commit even if the coordinator replies HTTP 200/reloaded=true."
  [doc old-count new-count transition]
  (and (map? doc)
       (true? (get doc "reloaded"))
       (true? (get doc "zeroDowntime"))
       (true? (get doc "maintenanceExited"))
       (false? (get doc "aborted"))
       (= transition (get doc "transitionKind"))
       (== old-count (get doc "previousPoolCount" -1))
       (== new-count (get doc "newPoolCount" -1))
       (number? (get doc "previousGeneration"))
       (number? (get doc "newGeneration"))
       (> (get doc "newGeneration") (get doc "previousGeneration"))
       (seq (get doc "peerResults"))
       (every? #(true? (get % "success")) (get doc "peerResults"))))

(defn- reload! [trace test http coordinator body old-count new-count transition]
  (require-document!
   (record-response! trace test http coordinator :pool-maintenance-exit body)
   #(successful-reload? % old-count new-count transition)
   "RustFS did not complete a zero-downtime fleet cutover."))

(defn- start-client [test node]
  (s3/make-client (merge (select-keys test [:access-key :secret-key])
                         {:endpoint (node-endpoint test node)
                          :timeout-ms (:request-timeout-ms test 10000)})))

(defn canary-target-node
  "Deterministically spread canary traffic round-robin across every active node
  (coordinator, non-coordinator retained peers, and joining nodes)."
  [nodes index]
  (when (seq nodes)
    (nth nodes (mod (long (or index 0)) (count nodes)))))

(defn node-role
  "Classify `node` as `:coordinator`, `:retained`, or `:joining`."
  [retained node]
  (cond
    (= node (first retained)) :coordinator
    (some #{node} retained) :retained
    :else :joining))

(defn- cross-node-canary-sweep!
  "Write one versioned canary object to EVERY active node (coordinator, every
  non-coordinator retained node, and every joining node) and read it back both
  from the target node and from the coordinator to detect any cross-node
  generation skew."
  [test nodes coordinator state]
  (let [bucket (:bucket test)
        retained (or (:retained @state) [coordinator])
        coord-conn (start-client test coordinator)]
    (try
      (mapv (fn [target]
              (let [role (node-role retained target)
                    key (str "cutover-sweep-" (topo/node-name target))
                    body (str "cross-node-sweep:" (topo/node-name target))
                    target-conn (start-client test target)]
                (try
                  (let [{:keys [version-id sha256]} (s3/put-object! target-conn bucket key body)
                        local-read (s3/get-object! target-conn bucket key :version-id version-id)
                        coord-read (s3/get-object! coord-conn bucket key :version-id version-id)
                        record {:key key :version-id version-id :sha256 sha256
                                :target-node target :role role}]
                    (require! (and (seq version-id)
                                   (= sha256 (:sha256 local-read))
                                   (= sha256 (:sha256 coord-read)))
                              "Post-cutover cross-node canary diverged between target node and coordinator."
                              {:target target :role role :key key :expected sha256
                               :local (:sha256 local-read) :coordinator (:sha256 coord-read)})
                    (swap! state update :canaries (fnil conj []) record)
                    record)
                  (finally (s3/close-client! target-conn)))))
            nodes)
      (finally (s3/close-client! coord-conn)))))

(defn- assert-maintenance-blocks-movements!
  "Verify that while cluster maintenance is active, rebalance and decommission
  are rejected (409 Conflict on multi-pool; never 2xx)."
  [trace test http coordinator multi-pool?]
  (let [reb (raw-post! test http coordinator (:rebalance-start admin/paths) "")
        decomm (raw-post! test http coordinator
                          (str (:pool-decommission-start admin/paths) "?pool=0&by-id=true") "")]
    (swap! trace conj {:node coordinator :route :rebalance-start-during-maintenance
                       :status (:status reb) :body (:body reb)})
    (swap! trace conj {:node coordinator :route :decommission-start-during-maintenance
                       :status (:status decomm) :body (:body decomm)})
    (if multi-pool?
      (require! (and (= 409 (:status reb)) (= 409 (:status decomm)))
                "Active maintenance did not block rebalance/decommission with HTTP 409 Conflict."
                {:rebalance reb :decommission decomm})
      (require! (and (not (<= 200 (:status reb) 299))
                     (not (<= 200 (:status decomm) 299)))
                "Active maintenance allowed rebalance or decommission to start."
                {:rebalance reb :decommission decomm}))
    {:rebalance-status (:status reb) :decommission-status (:status decomm)}))

(def ^:private commit-fault-chain "JEPSEN_EXP_COMMIT")

(defn- isolate-commit-peer!
  "Block S3/RPC traffic on `peer` via a dedicated iptables chain so peer commit
  times out or fails cleanly."
  [test peer]
  (let [port (str (:s3-port test))]
    (c/on-nodes test [peer]
                (fn [_ _]
                  (c/su
                   (c/exec :iptables :-N commit-fault-chain (c/lit "2>/dev/null || true"))
                   (c/exec :iptables :-F commit-fault-chain)
                   (c/exec :iptables :-A commit-fault-chain :-p :tcp :--dport port :-j :DROP)
                   (c/exec :iptables :-A commit-fault-chain :-p :tcp :--sport port :-j :DROP)
                   (c/exec :iptables :-C :INPUT :-j commit-fault-chain (c/lit "2>/dev/null ||")
                           :iptables :-I :INPUT :1 :-j commit-fault-chain)
                   (c/exec :iptables :-C :OUTPUT :-j commit-fault-chain (c/lit "2>/dev/null ||")
                           :iptables :-I :OUTPUT :1 :-j commit-fault-chain))))))

(defn- heal-commit-peer!
  [test peer]
  (c/on-nodes test [peer]
              (fn [_ _]
                (c/su
                 (try (c/exec :iptables :-D :INPUT :-j commit-fault-chain) (catch Throwable _))
                 (try (c/exec :iptables :-D :OUTPUT :-j commit-fault-chain) (catch Throwable _))
                 (try (c/exec :iptables :-F commit-fault-chain) (catch Throwable _))
                 (try (c/exec :iptables :-X commit-fault-chain) (catch Throwable _))))))

(defn- set-config-readonly!
  [test node]
  (c/on-nodes test [node]
              (fn [_ _]
                (c/su
                 (c/exec :chmod "0444" db/expansion-config-file)
                 (c/exec :chmod "0555" "/var/lib/rustfs")))))

(defn- restore-config-writable!
  [test node]
  (c/on-nodes test [node]
              (fn [_ _]
                (c/su
                 (try (c/exec :chmod "0755" "/var/lib/rustfs") (catch Throwable _))
                 (try (c/exec :chmod "0644" db/expansion-config-file) (catch Throwable _))))))

(defn- hot-expand!
  [trace test http old-nodes new-nodes before after policy state]
  (let [coordinator (first old-nodes)
        target-nodes (into old-nodes new-nodes)
        scenario (:expansion-scenario test)
        direct? (contains? #{:direct-append :fault-config-write-ro :fault-retry-idempotency} scenario)
        check-body (if direct? (direct-volumes-payload "expand" after) "{}")
        exit-body (if direct? (direct-volumes-payload "expand" after true) "{\"apply\":true}")
        old-count (count (volumes-vector before))
        new-count (count (volumes-vector after))]
    (swap! state assoc :retained old-nodes :canary-nodes old-nodes)
    (begin! trace test http coordinator "expand")
    (assert-maintenance-blocks-movements! trace test http coordinator (> old-count 1))
    (if direct?
      ;; Direct API submit path: retained nodes keep OLD jepsen-expansion.env on disk;
      ;; only newly joining nodes receive the target config before boot.
      (do
        (db/stage-expansion-config! test new-nodes after policy)
        (config-snapshot! test old-nodes before policy))
      (db/stage-expansion-config! test target-nodes after policy))
    (require-document!
     (record-response! trace test http coordinator :pool-config-check check-body)
     #(true? (get % "valid")) "Hot expansion configuration check failed.")
    (boot! test new-nodes)
    (await-preflight! trace test http coordinator check-body)
    (when direct?
      ;; Confirm retained nodes still hold OLD on-disk config immediately prior to cutover.
      (config-snapshot! test old-nodes before policy))
    ;; Spread live cutover canaries across coordinator, retained peers, AND joining nodes.
    (swap! state assoc :canary-nodes target-nodes)
    (let [fault-evidence
          (case scenario
            :fault-peer-commit-drop
            (let [victim (or (second old-nodes) (first new-nodes))]
              (try
                (isolate-commit-peer! test victim)
                (let [failed-resp (record-response! trace test http coordinator :pool-maintenance-exit exit-body)
                      failed-doc (admin/response-json failed-resp)]
                  (require! (not (successful-reload? failed-doc old-count new-count "expand"))
                            "Partitioned peer commit falsely reported a clean full-fleet cutover."
                            {:victim victim :response failed-resp})
                  {:fault :peer-commit-drop :victim victim :initial-status (:status failed-resp)})
                (finally
                  (heal-commit-peer! test victim))))

            :fault-config-write-ro
            (let [victim coordinator]
              (try
                (set-config-readonly! test victim)
                (let [failed-resp (record-response! trace test http coordinator :pool-maintenance-exit exit-body)
                      failed-doc (admin/response-json failed-resp)]
                  (require! (not (successful-reload? failed-doc old-count new-count "expand"))
                            "Read-only startup config failure falsely reported a persisted cutover."
                            {:victim victim :response failed-resp})
                  {:fault :config-write-ro :victim victim :initial-status (:status failed-resp)})
                (finally
                  (restore-config-writable! test victim))))

            nil)
          ;; If config-write-ro aborted maintenance, re-enter before final commit.
          _ (when (= :fault-config-write-ro scenario)
              (let [st (admin/response-json (record-response! trace test http coordinator :pool-maintenance-status))]
                (when-not (true? (get st "active"))
                  (begin! trace test http coordinator "expand")
                  (await-preflight! trace test http coordinator check-body))))
          cutover-start (util/relative-time-nanos)
          result (reload! trace test http coordinator exit-body old-count new-count "expand")
          cutover-end (util/relative-time-nanos)]
      (reset! (:active-pools-atom test) new-count)
      (reset! (:active-expansion-nodes test) target-nodes)
      (ready! test target-nodes)
      (let [idempotency
            (when (= :fault-retry-idempotency scenario)
              ;; Simulate a lost HTTP response: replay the exact exit/reload request
              ;; and prove no duplicate pool is appended.
              (let [replay-exit (record-response! trace test http coordinator :pool-maintenance-exit exit-body)
                    replay-reload (record-response! trace test http coordinator :pool-reload
                                                    (direct-volumes-payload "expand" after))
                    post-status (require-document!
                                 (record-response! trace test http coordinator :pool-maintenance-status)
                                 #(and (clean-topology? %)
                                       (== new-count (get % "activePoolCount" 0))
                                       (= (volumes-vector after) (get % "activeVolumes")))
                                 "Lost-response retry corrupted topology or appended a duplicate pool.")]
                {:replay-exit-status (:status replay-exit)
                 :replay-reload-status (:status replay-reload)
                 :post-pool-count (get post-status "activePoolCount")}))
            sweep (cross-node-canary-sweep! test target-nodes coordinator state)]
        (cond-> (assoc result
                       :cutover {:start cutover-start :end cutover-end}
                       :cross-node-sweep sweep)
          fault-evidence (assoc :fault-evidence fault-evidence)
          idempotency (assoc :idempotency-evidence idempotency))))))

(defn- cold-expand! [test old-nodes target-nodes after policy]
  (stop! test old-nodes)
  (db/stage-expansion-config! test target-nodes after policy)
  (reset! (:active-pools-atom test) (count (volumes-vector after)))
  (reset! (:active-expansion-nodes test) target-nodes)
  (boot! test target-nodes)
  (ready! test target-nodes))

(defn- seeds! [test]
  (let [conn (start-client test (first (:nodes test)))
        bucket (:bucket test)]
    (try
      (s3/ensure-bucket! conn bucket :versioned? true)
      (vec (for [[key body] [["versioned" "initial-object-version"]
                             ["versioned" "updated-object-version"]
                             ["external" (str/join (repeat (* 2 1024 1024) "a"))]
                             ["delete-me" "version-retained-behind-delete-marker"]]]
             (assoc (s3/put-object! conn bucket key body) :key key)))
      (finally (s3/close-client! conn)))))

(defn- versioned-evidence! [test nodes seeds marker]
  (let [bucket (:bucket test)
        expected (into {} (map (juxt (juxt :key :version-id) :sha256)) seeds)]
    (into {}
          (for [node nodes]
            [node
             (let [conn (start-client test node)]
               (try
                 (let [digests (into {} (for [[[key version] _] expected]
                                          [[key version] (:sha256 (s3/get-object! conn bucket key :version-id version))]))
                       listed (s3/list-objects! conn bucket :max-keys 2)
                       versions (s3/list-versions! conn bucket :max-keys 2)
                       listed-keys (mapv :key listed)]
                   (require! (and (= expected digests)
                                  (= (count listed-keys) (count (set listed-keys)))
                                  (every? (set listed-keys) ["versioned" "external"])
                                  (not (some #{"delete-me"} listed-keys))
                                  (some #(and (= "delete-me" (:key %))
                                              (= marker (:version-id %)))
                                        (:delete-markers versions))
                                  (set/subset? (set (keys expected))
                                               (set (map (juxt :key :version-id) (:versions versions)))))
                             "Node lost or corrupted seeded versions or listing state."
                             {:node node :expected expected :observed digests
                              :keys listed-keys :versions versions})
                   {:digests digests :marker marker :listed-count (count listed-keys)})
                 (finally (s3/close-client! conn))))]))))

(defn- delete-seed! [test node]
  (let [conn (start-client test node)]
    (try
      (let [result (s3/delete-object! conn (:bucket test) "delete-me")]
        (require! (and (:delete-marker? result) (seq (:version-id result)))
                  "Versioned delete did not create a delete marker." result)
        (:version-id result))
      (finally (s3/close-client! conn)))))

(defn- different-processes? [before after]
  (every? (fn [[node identity]] (not= identity (get after node))) before))

(defn- evidence! [trace test http nodes volumes geometry config]
  (let [live (snapshot! trace test http nodes volumes geometry)
        deployment (get (first (vals live)) "deploymentId")
        by-node (node-format-expectations nodes geometry)
        formats (format-snapshot! test nodes by-node)]
    (require-formats! formats by-node deployment)
    {:deployment deployment
     :geometry (pools (first (vals live)))
     :topology-generations (into {} (map (fn [[n doc]] [n (get doc "topologyGeneration")]) live))
     :startup (config-snapshot! test nodes volumes config)
     :processes (process-snapshot! test nodes)
     :formats formats}))

(defn- compare-durable!
  [before after]
  (require! (and (= (:deployment before) (:deployment after))
                 (= (:formats before) (select-keys (:formats after) (keys (:formats before)))))
            "Retained disks lost their format or deployment identity."
            {:before before :after after}))

(defn- restart! [test nodes]
  (stop! test nodes)
  (boot! test nodes)
  (ready! test nodes))

(defn- rolling-restart!
  "Restart every active node one-by-one, proving each node reboots cleanly from
  its own on-disk RUSTFS_CONFIG_FILE while the cluster preserves topology
  agreement and seeded/canary data integrity."
  [trace test http nodes after target-geometry config seeds canaries marker]
  (let [before-procs (process-snapshot! test nodes)
        steps (mapv (fn [node]
                      (let [before-proc (get before-procs node)]
                        (stop! test [node])
                        (boot! test [node])
                        (ready! test [node])
                        (let [after-proc (get (process-snapshot! test [node]) node)
                              snap (snapshot! trace test http nodes after target-geometry)]
                          (require! (not= before-proc after-proc)
                                    "Rolling restart did not replace the target node process."
                                    {:node node :before before-proc :after after-proc})
                          {:node node
                           :before before-proc
                           :after after-proc
                           :generations (into {} (map (fn [[n doc]] [n (get doc "topologyGeneration")]) snap))})))
                    nodes)
        after-rolling (evidence! trace test http nodes after target-geometry config)
        objects (versioned-evidence! test nodes (into seeds canaries) marker)]
    (require! (different-processes? before-procs (:processes after-rolling))
              "Rolling restart did not replace every active process."
              {:before before-procs :after (:processes after-rolling)})
    {:steps steps :restarted after-rolling :objects objects}))

(defn- verify-rebalance!
  "Verify multi-pool rebalance and movement safety invariants on the expanded cluster:
    1. Entering maintenance on a 2-pool cluster blocks both rebalance and
       decommission with HTTP 409 Conflict, then aborts cleanly.
    2. Config check rejects removing an active undrained pool (decommission safety).
    3. Rebalance (`POST /rebalance/start` + `GET /rebalance/status`) completes
       cleanly without corrupting or losing any seeded or canary objects."
  [trace test http state]
  (require! (:expanded? @state) "Rebalance verification requires a verified expansion and restart." {})
  (let [{:keys [added]} (:target @state)
        nodes (db/active-cluster-nodes test)
        coordinator (first nodes)
        ;; 1. Verify maintenance-active 409 conflict on 2-pool cluster.
        _ (begin! trace test http coordinator "expand")
        conflict-checks (try
                          (assert-maintenance-blocks-movements! trace test http coordinator true)
                          (finally
                            (require-document!
                             (record-response! trace test http coordinator :pool-maintenance-exit "{\"apply\":false}")
                             #(and (true? (get % "aborted")) (true? (get % "maintenanceExited")))
                             "Failed to abort maintenance after 409 conflict verification.")))
        ;; 2. Decommission safety: removing undrained Pool 0 must be rejected by config check.
        undrained-check (record-response! trace test http coordinator :pool-config-check
                                          (direct-volumes-payload "decommission" added))
        undrained-doc (admin/response-json undrained-check)
        _ (require! (or (not= 200 (:status undrained-check))
                        (false? (get undrained-doc "valid")))
                    "Config check allowed removing an active undrained pool."
                    {:response undrained-check})
        ;; 3. Trigger rebalance and poll status until complete/settled.
        start-resp (admin/start-pool-rebalance!
                    (merge (select-keys test [:access-key :secret-key])
                           {:http http :endpoint (node-endpoint test coordinator) :budget-ms 45000}))
        _ (swap! trace conj {:node coordinator :route :rebalance-start
                             :status (:status start-resp) :body (:body start-resp)})
        start-doc (admin/response-json start-resp)
        rebalance-id (get start-doc "id")
        deadline (+ (System/nanoTime) (* 120 1000000000))
        final-status (loop []
                       (let [resp (record-response! trace test http coordinator :rebalance-status)
                             doc (admin/response-json resp)
                             movement (when (map? doc) (admin/movement-state :rebalance rebalance-id doc))
                             pool-statuses (mapv #(str/lower-case (str (get % "status" "")))
                                                 (or (admin/pool-entries doc) []))]
                         (cond
                           (= :failed movement)
                           (throw (ex-info "Pool rebalance failed." {:response resp}))

                           (or (= :completed movement)
                               (and (seq pool-statuses)
                                    (every? #{"completed" "complete" "none" ""} pool-statuses)
                                    (some #{"completed" "complete"} pool-statuses)))
                           doc

                           (>= (System/nanoTime) deadline)
                           (throw (ex-info "Pool rebalance did not settle before deadline."
                                           {:response resp :movement movement :id rebalance-id}))

                           :else
                           (do (Thread/sleep 1000) (recur)))))
        objects (versioned-evidence! test nodes (into (:seeds @state) (:canaries @state)) (:marker @state))]
    (swap! state assoc :rebalanced? true)
    {:conflict-checks conflict-checks
     :undrained-check-rejected? true
     :rebalance-id rebalance-id
     :rebalance-status final-status
     :objects objects}))

(defn- retirement!
  [trace test http nodes remaining after geometry config]
  (let [retired (filterv (complement (set remaining)) nodes)
        coordinator (first remaining)
        survivors-before (process-snapshot! test remaining)
        started (admin/start-pool-decommission!
                 (merge (select-keys test [:access-key :secret-key])
                        {:http http :endpoint (node-endpoint test coordinator)
                         :pool-id 0 :budget-ms 45000}))
        _ (swap! trace conj {:route :pool-decommission-start :status (:status started) :body (:body started)})
        ;; Probe rebalance conflict while decommission is active; never allow 2xx while draining.
        conflict-probe (let [reb (raw-post! test http coordinator (:rebalance-start admin/paths) "")
                             st-resp (record-response! trace test http coordinator :pool-decommission)
                             st-state (admin/movement-state :decommission 0 (admin/response-json st-resp))]
                         (swap! trace conj {:node coordinator :route :rebalance-start-during-decommission
                                            :status (:status reb) :body (:body reb) :decommission-state st-state})
                         (when (= :active st-state)
                           (require! (#{400 409} (:status reb))
                                     "Active decommission did not block rebalance with HTTP 400/409."
                                     {:rebalance reb :decommission st-resp}))
                         {:status (:status reb) :decommission-state st-state})
        deadline (+ (System/nanoTime) (* 180 1000000000))
        complete (loop []
                   (let [response (record-response! trace test http coordinator :pool-decommission)
                         doc (admin/response-json response)
                         movement (admin/movement-state :decommission 0 doc)]
                     (case movement
                       :completed doc
                       :failed (throw (ex-info "Pool decommission failed." {:response response}))
                       (if (>= (System/nanoTime) deadline)
                         (throw (ex-info "Pool decommission never proved completion." {:response response :state movement}))
                         (do (Thread/sleep 1500) (recur))))))
        entry (some #(when (== 0 (get % "id" -1)) %) (admin/pool-entries complete))
        detail (get entry "decommissionInfo")]
    (require! (and (empty? (get detail "unresolvedEntries"))
                   (zero? (get detail "objectsDecommissionFailed" 0))
                   (or (nil? (get detail "capacityReservation"))
                       (some? (get-in detail ["capacityReservation" "releasedAt"]))))
              "Pool completed with unresolved migration work." {:status complete})
    (if (= :hot (:expansion-mode test))
      (do
        (begin! trace test http coordinator "decommission")
        (db/stage-expansion-config! test remaining after config)
        (require-document!
         (record-response! trace test http coordinator :pool-config-check "{}")
         #(true? (get % "valid")) "Retirement configuration check failed.")
        (await-preflight! trace test http coordinator "{}")
        (reload! trace test http coordinator "{\"apply\":true}" 2 1 "decommission")
        (require! (= survivors-before (process-snapshot! test remaining))
                  "A survivor restarted during hot retirement." {:before survivors-before})
        (stop! test retired))
      (do
        (stop! test nodes)
        (db/stage-expansion-config! test remaining after config)
        (boot! test remaining)
        (ready! test remaining)))
    ;; Single-pool decommission safety: retiring the last surviving pool must be rejected.
    (let [last-pool-attempt (raw-post! test http coordinator
                                       (str (:pool-decommission-start admin/paths) "?pool=0&by-id=true") "")]
      (swap! trace conj {:node coordinator :route :decommission-last-pool-check
                         :status (:status last-pool-attempt) :body (:body last-pool-attempt)})
      (require! (not (<= 200 (:status last-pool-attempt) 299))
                "Cluster allowed decommissioning the last remaining pool."
                {:response last-pool-attempt}))
    {:drain complete
     :conflict-probe conflict-probe
     :retired retired
     :surviving (evidence! trace test http remaining after geometry config)}))

(defn target-config
  "Compute baseline and target topology geometry and RUSTFS_VOLUMES for `test`."
  [test]
  (let [scenario (:expansion-scenario test)
        topology (:topology test)
        port (:s3-port test)
        old (db/active-cluster-nodes test)
        new-topology (scenario-joining-topology topology scenario)
        joining (vec (take (:nodes (topo/topologies new-topology))
                           (remove (set old) (:nodes test))))
        before (topo/volumes-arg old topology port 1)
        added (topo/volumes-arg joining new-topology port 1)
        parity (case scenario
                 :mixed-width 2
                 :retained-ec-drift 3
                 (:parity (profiles topology)))
        baseline (assoc (profiles topology) :parity parity)
        new-pool (assoc (profiles new-topology) :parity (if (= :snsd-mixed-width scenario)
                                                          (:parity (profiles new-topology))
                                                          parity))]
    {:before before :retained old :joining joining :added added
     :baseline-geometry [baseline] :target-geometry [baseline new-pool]
     :after (str before " " added)}))

(defn- append!
  [trace test http state]
  (let [{:keys [before retained joining after baseline-geometry target-geometry] :as target} (target-config test)
        nodes (into retained joining)
        scenario (:expansion-scenario test)
        config (:expansion-policy test)
        baseline (evidence! trace test http retained before baseline-geometry config)
        seeds (:seeds @state)
        marker (:marker @state)
        mode (:expansion-mode test)
        reload (if (= :hot mode)
                 (hot-expand! trace test http retained joining before after config state)
                 (cold-expand! test retained nodes after config))
        ;; Pre-restart persistent config verification: `evidence!` validates
        ;; `config-snapshot!` on EVERY node (retained + joining) before any restart.
        expanded (evidence! trace test http nodes after target-geometry config)
        retained-processes (select-keys (:processes expanded) retained)]
    (compare-durable! baseline expanded)
    (if (= :hot mode)
      (require! (and (= (:processes baseline) retained-processes)
                     (every? #(== % (get reload "newGeneration")) (vals (:topology-generations expanded))))
                "Hot cutover restarted a retained process or left an old generation." {:expanded expanded})
      (require! (different-processes? (:processes baseline) retained-processes)
                "Cold expansion did not restart every retained process." {:expanded expanded}))
    (swap! state assoc :expanded expanded :target target)
    {:scenario scenario :mode mode :baseline baseline :expanded expanded
     :cutover (:cutover reload)
     :cross-node-sweep (:cross-node-sweep reload)
     :fault-evidence (:fault-evidence reload)
     :idempotency-evidence (:idempotency-evidence reload)
     :objects (versioned-evidence! test nodes (into seeds (:canaries @state)) marker)}))

(defn- verify-restart! [trace test http state]
  (let [{:keys [expanded target seeds marker canaries]} @state
        {:keys [after target-geometry]} target
        nodes (db/active-cluster-nodes test)
        config (:expansion-policy test)]
    (require! (and expanded after) "Restart requires a verified expansion." {})
    ;; 1. Node-by-node rolling restart (sourcing only RUSTFS_CONFIG_FILE on each node).
    (let [rolling (rolling-restart! trace test http nodes after target-geometry config seeds canaries marker)
          after-rolling (:restarted rolling)]
      (compare-durable! expanded after-rolling)
      ;; 2. Simultaneous full-cluster restart (sourcing only RUSTFS_CONFIG_FILE on each node).
      (restart! test nodes)
      (let [restarted (evidence! trace test http nodes after target-geometry config)
            objects (versioned-evidence! test nodes (into seeds canaries) marker)]
        (compare-durable! after-rolling restarted)
        (require! (and (= (:geometry expanded) (:geometry after-rolling) (:geometry restarted))
                       (different-processes? (:processes after-rolling) (:processes restarted)))
                  "Complete restart changed geometry or did not replace all RustFS processes."
                  {:expanded expanded :after-rolling after-rolling :restarted restarted})
        (swap! state assoc :expanded? true :expanded restarted)
        {:rolling rolling :restarted restarted :objects objects}))))

(defn- rejection-pattern [scenario]
  (case scenario
    :mixed-width
    #"(?is)(stripe|set|erasure).{0,100}(width|size|drive.count).{0,100}(mismatch|different|uniform|inconsistent|equal|must match)|(mismatch|different|inconsistent).{0,100}(stripe|set|erasure).{0,60}(width|size|drive.count)"

    :snsd-mixed-width
    #"(?is)(stripe|set|erasure).{0,100}(width|size|drive.count).{0,100}(mismatch|different|uniform|inconsistent|equal|must match)|(mismatch|different|inconsistent).{0,100}(stripe|set|erasure).{0,60}(width|size|drive.count)|single.drive.{0,100}(unsupported|cannot|not supported|not permitted|mismatch)"

    :parity-capacity
    #"(?is)parity.{0,120}(less than or equal to|exceeds|max(imum)?|greater than.{0,10}half)|(?:exceeds|max(imum)?).{0,80}parity|(stripe|set|erasure).{0,100}(width|size|drive.count).{0,100}(mismatch|different|uniform|inconsistent|must match)"

    (:parity-drift :retained-ec-drift)
    #"(?is)(different|mismatch|inconsistent|drift).{0,100}(parity|storage.class|ec)|(parity|storage.class).{0,100}(different|mismatch|inconsistent|drift)"

    :stripe-width-drift
    #"(?is)(different|mismatch|inconsistent|drift).{0,100}(erasure.set.drive.count|stripe.width|set.size|drive.count|config)|(erasure.set.drive.count|stripe.width|set.size|drive.count).{0,100}(different|mismatch|inconsistent|drift)"))

(defn rejected-by-policy? [scenario text]
  (boolean (and (string? text) (re-find (rejection-pattern scenario) text))))

(defn- hot-reject!
  [trace test http coordinator scenario]
  (let [drift? (drift-scenario? scenario)
        check (record-response! trace test http coordinator :pool-config-check "{}")
        deadline (+ (System/nanoTime) (* 45 1000000000))
        preflight (loop []
                    (let [reply (record-response! trace test http coordinator :pool-preflight "{}")
                          document (admin/response-json reply)]
                      (if (or (not drift?)
                              (true? (get document "readyForHotReload"))
                              (rejected-by-policy? scenario (:body reply))
                              (>= (System/nanoTime) deadline))
                        reply
                        (do (Thread/sleep 750) (recur)))))
        apply-response (record-response! trace test http coordinator :pool-maintenance-exit "{\"apply\":true}")
        check-doc (admin/response-json check)
        preflight-doc (admin/response-json preflight)]
    (require! (and (if drift?
                     (rejected-by-policy? scenario (str/join "\n" (get preflight-doc "errors")))
                     (and (false? (get check-doc "valid"))
                          (rejected-by-policy? scenario (str/join "\n" (get check-doc "errors")))))
                   (false? (get preflight-doc "ready"))
                   (false? (get preflight-doc "readyForHotReload"))
                   (#{400 409 422} (:status apply-response))
                   (rejected-by-policy? scenario (:body apply-response)))
              "The invalid topology did not produce a concrete RustFS policy rejection."
              {:scenario scenario :check check :preflight preflight :apply apply-response})))

(defn- serves-s3? [test node]
  (let [conn (start-client test node)]
    (try
      (s3/list-buckets! conn)
      true
      (catch Exception _ false)
      (finally (s3/close-client! conn)))))

(defn- boot-expecting-rejection!
  [trace test nodes scenario]
  (let [offsets (c/on-nodes test nodes
                            (fn [_ _] (c/su (str/trim (c/exec :stat :-c "%s" db/log-file
                                                              (c/lit "2>/dev/null || echo 0"))))))
        deadline (+ (System/nanoTime) (* 50 1000000000))]
    (boot! test nodes)
    (loop []
      (let [logs (c/on-nodes test nodes
                             (fn [_ node]
                               (c/su (c/exec :tail :-c (str "+" (inc (parse-long (get offsets node))))
                                             db/log-file))))
            reachable? (some (partial serves-s3? test) nodes)
            diagnostics (update-vals logs #(filterv (partial rejected-by-policy? scenario) (str/split-lines %)))]
        (require! (not reachable?) "Cold startup admitted a forbidden topology." {:scenario scenario})
        (cond
          (some seq (vals diagnostics))
          (if (or (every? seq (vals diagnostics))
                  (and (drift-scenario? scenario) (>= (count (filter seq (vals diagnostics))) 1)))
            (swap! trace conj {:route :cold-startup-rejection :diagnostics diagnostics})
            (if (>= (System/nanoTime) deadline)
              (throw (ex-info "Cold startup never proved a topology policy rejection across nodes."
                              {:scenario scenario :logs (update-vals logs #(subs % 0 (min 2048 (count %))))}))
              (do (Thread/sleep 1000) (recur))))

          (>= (System/nanoTime) deadline)
          (throw (ex-info "Cold startup never proved a topology policy rejection."
                          {:scenario scenario :logs (update-vals logs #(subs % 0 (min 2048 (count %))))}))

          :else (do (Thread/sleep 1000) (recur)))))))

(defn- fresh-start! [trace test http]
  (let [scenario (:expansion-scenario test)
        topology (:topology test)
        {:keys [nodes]} (topo/topologies topology)
        nodes (subvec (:nodes test) 0 nodes)
        volumes (topo/volumes-arg nodes topology (:s3-port test) 1)
        config (:expansion-policy test)
        [volumes width] (case scenario
                          :startup-1x2 [(str/replace volumes "data{1...4}" "data{1...2}") 2]
                          :startup-1x3 [(str/replace volumes "data{1...4}" "data{1...3}") 3]
                          (:startup-2x1 :startup-3x1) [(str/replace volumes "data{1...2}" "data1") (count nodes)]
                          (:startup-low-parity :startup-zero-parity) [volumes 6])
        parity (if (= :startup-zero-parity scenario) 0 1)
        geometry [{:width width :parity parity :nodes (count nodes) :set-count 1}]]
    (db/stage-expansion-config! test nodes volumes config)
    (boot! test nodes)
    (ready! test nodes)
    (let [startup (evidence! trace test http nodes volumes geometry config)
          seeds (seeds! test)
          marker (delete-seed! test (first nodes))]
      (versioned-evidence! test nodes seeds marker)
      (restart! test nodes)
      (let [restarted (evidence! trace test http nodes volumes geometry config)]
        (compare-durable! startup restarted)
        (require! (different-processes? (:processes startup) (:processes restarted))
                  "Fresh-start restart did not replace each process." {:restarted restarted})
        {:baseline startup :restarted restarted
         :objects (versioned-evidence! test nodes seeds marker)}))))

(defn drift-node-configs
  "Return `{:retained-map {node policy} :joining-map {node policy}}` for a negative
  scenario. For drift scenarios, EVERY node receives identical `RUSTFS_VOLUMES`
  while differing specifically in `RUSTFS_STORAGE_CLASS_STANDARD` or
  `RUSTFS_ERASURE_SET_DRIVE_COUNT`."
  [scenario retained joining base-config]
  (case scenario
    :parity-drift
    {:retained-map (zipmap retained (repeat base-config))
     :joining-map (zipmap joining (repeat (assoc base-config :RUSTFS_STORAGE_CLASS_STANDARD "EC:2")))}

    :retained-ec-drift
    (let [drifted-peer (second retained)]
      {:retained-map (assoc (zipmap retained (repeat base-config))
                            drifted-peer (assoc base-config :RUSTFS_STORAGE_CLASS_STANDARD "EC:2"))
       :joining-map (zipmap joining (repeat base-config))})

    :stripe-width-drift
    {:retained-map (zipmap retained (repeat base-config))
     :joining-map (zipmap joining (repeat (assoc base-config :RUSTFS_ERASURE_SET_DRIVE_COUNT "4")))}

    {:retained-map (zipmap retained (repeat base-config))
     :joining-map (zipmap joining (repeat base-config))}))

(defn- stage-per-node-configs!
  [test node->config volumes]
  (doseq [[node cfg] node->config]
    (db/stage-expansion-config! test [node] volumes cfg)))

(defn- reject!
  [trace test http state]
  (let [{:keys [before retained joining after baseline-geometry]} (target-config test)
        nodes (into retained joining)
        coordinator (first retained)
        config (:expansion-policy test)
        scenario (:expansion-scenario test)
        drift? (drift-scenario? scenario)
        {:keys [retained-map joining-map]} (drift-node-configs scenario retained joining config)
        baseline (evidence! trace test http retained before baseline-geometry config)]
    (if (= :hot (:expansion-mode test))
      (do
        (begin! trace test http coordinator "expand")
        ;; Every node receives identical RUSTFS_VOLUMES (`after`); drift scenarios
        ;; inject per-node EC or stripe-width config divergence.
        (stage-per-node-configs! test retained-map after)
        (stage-per-node-configs! test joining-map after)
        (when drift? (boot! test joining))
        (try
          (hot-reject! trace test http coordinator scenario)
          (finally
            (when drift? (stop! test joining))
            (db/stage-expansion-config! test retained before config)
            (require-document!
             (record-response! trace test http coordinator :pool-maintenance-exit "{\"apply\":false}")
             #(and (true? (get % "aborted")) (true? (get % "maintenanceExited")))
             "Rejected hot expansion could not exit maintenance cleanly."))))
      (do
        (stop! test retained)
        (stage-per-node-configs! test retained-map after)
        (stage-per-node-configs! test joining-map after)
        (try
          (boot-expecting-rejection! trace test nodes scenario)
          (finally
            (stop! test nodes)
            (db/stage-expansion-config! test retained before config)
            (boot! test retained)
            (ready! test retained)))))
    (let [restored (evidence! trace test http retained before baseline-geometry config)]
      (compare-durable! baseline restored)
      (when (= :hot (:expansion-mode test))
        (require! (= (:processes baseline) (:processes restored))
                  "Rejected hot expansion restarted a retained process." {:restored restored}))
      (swap! state assoc :rejected? true)
      {:scenario scenario :mode (:expansion-mode test) :baseline baseline :restored restored
       :objects (versioned-evidence! test retained (:seeds @state) (:marker @state))})))

(defn- retire! [trace test http state]
  (require! (:expanded? @state) "Retirement requires a verified expansion and restart." {})
  (let [{:keys [joining added target-geometry]} (:target @state)
        nodes (db/active-cluster-nodes test)
        survivors joining
        volumes added
        config (:expansion-policy test)
        geometry [(last target-geometry)]
        retired (retirement! trace test http nodes survivors volumes geometry config)
        objects (into (:seeds @state) (:canaries @state))
        preserved (versioned-evidence! test survivors objects (:marker @state))]
    (compare-durable! (update (:expanded @state) :formats select-keys survivors) (:surviving retired))
    (restart! test survivors)
    (let [final (evidence! trace test http survivors volumes geometry config)]
      (compare-durable! (:surviving retired) final)
      {:retirement retired :final final :before-restart-objects preserved
       :objects (versioned-evidence! test survivors objects (:marker @state))})))

(defn- canary! [test state op]
  (let [index (:index (:value op))
        retained (or (:retained @state) (db/active-cluster-nodes test))
        canary-nodes (or (seq (:canary-nodes @state)) retained)
        target (canary-target-node canary-nodes index)
        coordinator (first retained)
        role (node-role retained target)
        key (str "canary-" index)
        body (str "canary-payload:" key)
        conn (start-client test target)]
    (try
      (let [{:keys [version-id sha256]} (s3/put-object! conn (:bucket test) key body)
            read-back (s3/get-object! conn (:bucket test) key :version-id version-id)]
        (require! (and (seq version-id) (= sha256 (:sha256 read-back)))
                  "Acknowledged live write was not readable by version."
                  {:key key :target-node target :role role})
        (when (and (not= target coordinator) (= :joining role))
          ;; Actively detect conflicting-generation writes on joining nodes:
          ;; any 200-acknowledged write MUST be visible with identical SHA-256 on coordinator.
          (let [coord-conn (start-client test coordinator)]
            (try
              (let [coord-read (s3/get-object! coord-conn (:bucket test) key :version-id version-id)]
                (require! (= sha256 (:sha256 coord-read))
                          "Joining node acknowledged a conflicting-generation write unreadable on coordinator."
                          {:key key :target-node target :coordinator coordinator :version-id version-id}))
              (finally (s3/close-client! coord-conn)))))
        {:ok? true
         :record {:key key :version-id version-id :sha256 sha256 :target-node target :role role}})
      (catch Exception error
        (let [classified (s3/classify-exception error)]
          (if (and (= :joining role) (= 503 (:status classified)))
            ;; Joining node cleanly rejected pre-commit traffic with 503.
            {:ok? false :pre-commit-503? true
             :record {:key key :target-node target :role role :classified classified}}
            (throw (ex-info (str "Live cutover canary failed on " target " (" (name role) "): " (.getMessage error))
                            {:key key :target-node target :role role :classified classified}
                            error)))))
      (finally (s3/close-client! conn)))))

(def ^:private quorum-rejection-codes
  #{"SlowDown" "XMinioWriteQuorum" "XMinioInsufficientWriteQuorum"})

(defn- structured-quorum-rejection? [{:keys [status code]}]
  (and (= 503 status) (contains? quorum-rejection-codes code)))

(defn quorum-write-proof
  "Prove a one-node-loss write from its classified attempt and the object state
   observed after the stopped node returns. An indeterminate response stays
   indeterminate until that read."
  [expected attempt recovered body-sha]
  (let [available? (:write-available? expected)
        class (:class attempt)
        acknowledged? (and (seq (:version-id attempt)) (= body-sha (:sha256 attempt)))
        present? (true? (:present? recovered))
        same? (and present? (= body-sha (:sha256 recovered)))
        write (merge (select-keys attempt [:class :status :code :version-id :sha256])
                     {:reconciled (cond
                                    acknowledged? :acknowledged
                                    present? :present
                                    (false? (:present? recovered)) :absent
                                    :else :unreadable)})
        failure (fn [message] {:proven? false :message message :write write})]
    (cond
      (:read-error recovered)
      (failure "Could not read one-node-down after recovery.")

      available?
      (cond
        acknowledged?
        {:proven? true :write write
         :canary {:key "one-node-down" :version-id (:version-id attempt) :sha256 body-sha}}

        (and (= :indeterminate class) same?)
        {:proven? true
         :write (assoc write :version-id (:version-id recovered) :sha256 body-sha)
         :canary {:key "one-node-down" :version-id (:version-id recovered) :sha256 body-sha}}

        (= :indeterminate class)
        (failure "Indeterminate quorum write was not durable after recovery.")

        :else
        (failure "One-node loss prevented a quorum-backed write."))

      acknowledged?
      (failure "Below-quorum write was acknowledged.")

      (and (= :indeterminate class) (false? (:present? recovered))
           (or (nil? (:status attempt)) (structured-quorum-rejection? attempt)))
      {:proven? true :write write}

      (and (= :indeterminate class) present?)
      (failure "Indeterminate below-quorum write became durable after recovery.")

      :else
      (failure "Below-quorum write did not receive a structured write rejection."))))

(defn- observe-recovered-write [conn bucket key]
  (let [listed (s3/list-versions! conn bucket :prefix key)
        versions (filterv #(= key (:key %)) (:versions listed))
        markers (filterv #(= key (:key %)) (:delete-markers listed))]
    (cond
      (seq versions)
      (let [latest (or (first (filter :latest? versions)) (first versions))
            object (s3/get-object! conn bucket key :version-id (:version-id latest))]
        {:present? true
         :version-id (:version-id latest)
         :sha256 (:sha256 object)
         :delete-markers markers})

      (seq markers)
      {:present? true
       :version-id (:version-id (first markers))
       :delete-markers markers}

      :else
      {:present? false :delete-markers []})))

(defn- verify-quorum! [test conn state]
  (let [nodes (db/active-cluster-nodes test)
        stopped (peek nodes)
        bucket (:bucket test)
        {:keys [key version-id sha256]} (first (:seeds @state))
        expected (node-loss-expectation (profiles (:topology test)))
        write-key "one-node-down"
        body "acknowledgment-under-one-node-loss"
        body-sha (s3/sha256-hex body)]
    (stop! test [stopped])
    (let [preliminary
          (try
            (let [observed (:sha256 (s3/get-object! conn bucket key :version-id version-id))
                  attempt (try
                            (let [put (s3/put-object! conn bucket write-key body)]
                              (when (:write-available? expected)
                                (let [read-back (s3/get-object! conn bucket write-key
                                                                :version-id (:version-id put))]
                                  (require! (= (:sha256 put) (:sha256 read-back))
                                            "Acknowledged quorum write was not readable by version."
                                            {:key write-key})))
                              (select-keys put [:version-id :sha256]))
                            (catch Exception error
                              (s3/classify-exception error)))]
              (require! (= sha256 observed)
                        "One-node loss changed or lost a readable object."
                        {:stopped stopped :expected expected})
              {:observed observed :attempt attempt})
            (finally
              (boot! test [stopped])
              (ready! test nodes)))
          attempt (:attempt preliminary)
          recovered (if (and (:write-available? expected) (seq (:version-id attempt)))
                      {:present? false}
                      (try (observe-recovered-write conn bucket write-key)
                           (catch Exception error
                             {:read-error (s3/classify-exception error)})))
          proof (quorum-write-proof expected attempt recovered body-sha)]
      (require! (:proven? proof) (:message proof)
                {:stopped stopped :expected expected :attempt attempt :recovered recovered})
      (when-let [canary (:canary proof)]
        (swap! state update :canaries (fnil conj []) canary))
      {:stopped stopped :quorum expected :read-hash (:observed preliminary) :write (:write proof)})))

(defrecord ExpansionClient [conn http node state]
  client/Client
  (open! [this test node]
    (assoc this :node node :conn (start-client test (first (:nodes test))) :http (admin/make-http-client 5000)))
  (setup! [_ test]
    (locking state
      (when-not (or (:seeds @state) (startup-scenarios (:expansion-scenario test)))
        (let [seeds (seeds! test)
              marker (delete-seed! test (first (:nodes test)))
              retained (db/active-cluster-nodes test)]
          (swap! state assoc :seeds seeds :marker marker :retained retained :canary-nodes retained)))))
  (invoke! [_ test op]
    (let [trace (atom [])]
      (try
        (case (:f op)
          :expansion-canary
          (let [{:keys [ok? record]} (canary! test state op)]
            (if ok?
              (do
                (swap! state update :canaries (fnil conj []) record)
                (assoc op :type :ok :value record))
              (assoc op :type :info :value record)))

          (let [value (case (:f op)
                        :verify-expansion-quorum (verify-quorum! test conn state)
                        :expand (cond
                                  (startup-scenarios (:expansion-scenario test)) (fresh-start! trace test http)
                                  (negative-scenario? (:expansion-scenario test)) (reject! trace test http state)
                                  :else (append! trace test http state))
                        :expansion-probe (let [probe (start-client test node)
                                               {:keys [key version-id sha256]} (first (:seeds @state))]
                                           (try
                                             (let [received (:sha256 (s3/get-object! probe (:bucket test) key :version-id version-id))]
                                               (require! (= sha256 received) "Seeded object was corrupted under chaos."
                                                         {:corrupt? true :expected sha256 :received received :node node})
                                               {:node node :sha256 received})
                                             (finally (s3/close-client! probe))))
                        :verify-expansion-restart (verify-restart! trace test http state)
                        :verify-rebalance (verify-rebalance! trace test http state)
                        :retire (retire! trace test http state))]
            (assoc op :type :ok :value (cond-> value (seq @trace) (assoc :admin-trace @trace)))))
        (catch Exception error
          (assoc op :type :fail
                 :error {:message (.getMessage error) :data (ex-data error) :admin-trace @trace})))))
  (teardown! [_ _])
  (close! [_ _]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn- canary-spans [history]
  (loop [open {}
         spans []
         [op & more] (filter #(= :expansion-canary (:f %)) history)]
    (if-not op
      spans
      (case (:type op)
        :invoke (recur (assoc open (:process op) op) spans more)
        (recur (dissoc open (:process op))
               (conj spans {:invoke (get open (:process op)) :complete op})
               more)))))

(defn- spans-cutover? [{:keys [invoke complete]} start end]
  (and invoke complete
       (number? start) (number? end) (<= start end)
       (= :ok (:type complete))
       (number? (:time invoke))
       (number? (:time complete))
       (<= (:time invoke) end)
       (>= (:time complete) start)))

(defn- canary-failure? [{:keys [complete]}]
  (let [t (:type complete)
        role (get-in complete [:value :role])]
    (or (= :fail t)
        (and (= :info t) (not= :joining role)))))

(defn expansion-checker
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [spans (canary-spans history)
            by-op (group-by :f (remove #(= :invoke (:type %)) history))
            expand (get by-op :expand)
            restart (get by-op :verify-expansion-restart)
            rebalance (get by-op :verify-rebalance)
            retire (get by-op :retire)
            canary (get by-op :expansion-canary)
            quorum (get by-op :verify-expansion-quorum)
            scenario (:expansion-scenario test)
            append? (positive-append-scenario? scenario)
            hot? (= :hot (:expansion-mode test))
            cutover (get-in (first expand) [:value :cutover])
            cutover-start (:start cutover)
            cutover-end (:end cutover)
            spanning (filter #(spans-cutover? % cutover-start cutover-end) spans)
            canary-nodes-hit (set (keep #(get-in % [:value :target-node]) canary))
            errors (cond-> []
                     (and (directed-quorum? test)
                          (not (and (= 1 (count quorum)) (= :ok (:type (first quorum)))
                                    (= (node-loss-expectation (profiles (:topology test)))
                                       (get-in (first quorum) [:value :quorum])))))
                     (conj {:type :one-node-loss-quorum-not-proven :operations (vec quorum)})

                     (not (and (= 1 (count expand)) (= :ok (:type (first expand)))
                               (seq (get-in (first expand) [:value :objects]))))
                     (conj {:type :missing-or-failed-expansion :operations (vec expand)})

                     (and append?
                          (not (and (= 1 (count restart)) (= :ok (:type (first restart)))
                                    (seq (get-in (first restart) [:value :objects])))))
                     (conj {:type :missing-or-failed-restart :operations (vec restart)})

                     (and append?
                          (not (and (= 1 (count rebalance)) (= :ok (:type (first rebalance)))
                                    (seq (get-in (first rebalance) [:value :objects])))))
                     (conj {:type :missing-or-failed-rebalance :operations (vec rebalance)})

                     (and append?
                          (not (and (= 1 (count retire)) (= :ok (:type (first retire)))
                                    (seq (get-in (first retire) [:value :objects])))))
                     (conj {:type :missing-or-failed-retirement :operations (vec retire)})

                     (some #(true? (get-in % [:error :data :corrupt?])) (get by-op :expansion-probe))
                     (conj {:type :corrupted-object-under-chaos})

                     (and hot? append?
                          (or (not (and (number? cutover-start) (number? cutover-end)
                                        (<= cutover-start cutover-end)))
                              (empty? spanning)
                              (some canary-failure? spans)))
                     (conj {:type :live-io-not-proven
                            :cutover cutover
                            :spanning (count spanning)
                            :failures (vec (keep (fn [span]
                                                   (when (canary-failure? span) (:complete span)))
                                                 spans))}))]
        {:valid? (empty? errors)
         :admission-policy-commit admission-policy-commit
         :candidate-sha256 (:candidate-sha256 test)
         :evidence-tier (if (:expansion-smoke? test) :smoke :independent-devices)
         :scenario (:expansion-scenario test)
         :mode (:expansion-mode test)
         :node-loss-quorum (get-in (first quorum) [:value :quorum])
         :canary-operations (count canary)
         :canary-target-nodes (vec (sort canary-nodes-hit))
         :concurrent-canary-operations (count spanning)
         :rolling-restart-steps (count (get-in (first restart) [:value :rolling :steps]))
         :logical-topologies {:baseline (get-in (first expand) [:value :baseline :geometry])
                              :expanded (get-in (first expand) [:value :expanded :geometry])
                              :restored (get-in (first expand) [:value :restored :geometry])
                              :restarted (or (get-in (first restart) [:value :restarted :geometry])
                                             (get-in (first expand) [:value :restarted :geometry]))
                              :survivors (get-in (first retire) [:value :final :geometry])}
         :fixture-digests (when-let [objects (get-in (first expand) [:value :objects])]
                            (let [seed-keys #{"versioned" "external" "delete-me"}]
                              (frequencies
                               (for [[[key _] sha] (:digests (first (vals objects)))
                                     :when (contains? seed-keys key)]
                                 [key sha]))))
         :errors errors}))))

(defn compare-gate-results!
  [candidate scenario hot cold]
  (let [h (:workload hot)
        c (:workload cold)
        negative? (negative-scenario? scenario)
        stages (if negative? [:baseline :restored] [:baseline :expanded :restarted :survivors])]
    (require! (and (every? :valid? [hot cold h c])
                   (every? #(true? (:valid? %)) [hot cold h c])
                   (= :hot (:mode h)) (= :cold (:mode c))
                   (#{:independent-devices :smoke} (:evidence-tier h))
                   (= (:evidence-tier h) (:evidence-tier c))
                   (= admission-policy-commit (:admission-policy-commit h) (:admission-policy-commit c))
                   (= scenario (:scenario h) (:scenario c))
                   (= (:node-loss-quorum h) (:node-loss-quorum c))
                   (= candidate (:candidate-sha256 h) (:candidate-sha256 c))
                   (every? #(seq (get-in h [:logical-topologies %])) stages)
                   (= (:logical-topologies h) (:logical-topologies c))
                   (= 4 (reduce + 0 (vals (:fixture-digests h))))
                   (= (:fixture-digests h) (:fixture-digests c)))
              "Hot and cold expansion did not prove the same logical result for the pinned candidate."
              {:candidate candidate :scenario scenario :hot h :cold c})
    {:valid? true :candidate-sha256 candidate :scenario scenario :admission-policy-commit admission-policy-commit
     :evidence-tier (:evidence-tier h) :logical-topologies (:logical-topologies h)}))

(defn -main [candidate scenario hot-results cold-results]
  (println (pr-str (compare-gate-results! candidate (keyword scenario)
                                          (edn/read-string (slurp hot-results))
                                          (edn/read-string (slurp cold-results))))))

(defn workload [opts]
  (let [state (atom {})
        counter (atom 0)
        scenario (:expansion-scenario opts)
        append? (positive-append-scenario? scenario)
        hot? (= :hot (:expansion-mode opts))]
    {:client (->ExpansionClient nil nil nil state)
     :checker (expansion-checker)
     :generator nil
     :phased-generator-fn
     (fn [test nemesis recovery]
       (let [expand (gen/once {:type :invoke :f :expand})
             canary (fn [_ _] {:type :invoke :f :expansion-canary :value {:index (swap! counter inc)}})
             probe (->> (gen/repeat {:type :invoke :f :expansion-probe})
                        (gen/stagger (/ 1.0 (:rate test)))
                        (gen/time-limit (:time-limit test)))
             chaos (when (and append? (:generator nemesis))
                     (gen/nemesis (gen/time-limit (:time-limit test) (:generator nemesis)) probe))
             ;; Preflight can run much longer than the reload. Canaries stay up
             ;; until :expand itself completes, which is the reload window.
             transition (if (and hot? append?)
                          (gen/until #(and (= :expand (:f %)) (not= :invoke (:type %)))
                                     (gen/reserve 1 expand
                                                  (->> canary (gen/stagger (/ 1.0 (:rate test))))))
                          expand)]
         (gen/phases (when (directed-quorum? test)
                       (gen/clients (gen/once {:type :invoke :f :verify-expansion-quorum})))
                     (gen/clients transition)
                     chaos
                     (when chaos recovery)
                     (when append?
                       (gen/synchronize
                        (gen/clients
                         (gen/phases (gen/once {:type :invoke :f :verify-expansion-restart})
                                     (gen/once {:type :invoke :f :verify-rebalance})
                                     (gen/once {:type :invoke :f :retire}))))))))}))
