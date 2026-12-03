(ns rustfs.jepsen.expansion
  "Release gate for the expansion regressions tracked in rustfs/backlog#3412."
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
  {:1x1 {:width 1 :parity 0 :nodes 1}
   :1x2 {:width 2 :parity 1 :nodes 1}
   :1x4 {:width 4 :parity 2 :nodes 1}
   :2x2 {:width 4 :parity 2 :nodes 2}
   :2x4 {:width 8 :parity 4 :nodes 2}
   :3x2 {:width 6 :parity 3 :nodes 3}})

;; Pinned admission-policy revision. Hot and cold evidence must record the same value.
(def admission-policy-commit "7aac2a2c5b7c882e68c1ce017d8256be2feea27f")

(def startup-scenarios
  {:startup-1x2 :1x4
   :startup-1x3 :1x4
   :startup-2x1 :2x2
   :startup-3x1 :3x2
   :startup-low-parity :3x2
   :startup-zero-parity :3x2})

(def ^:private scenario-topologies
  (merge startup-scenarios {:snsd-append :1x1 :mixed-width :2x4
                            :parity-capacity :2x4 :parity-drift :3x2}))

(def scenarios (conj (set (keys scenario-topologies)) :append))

(defn scenario-supported? [topology mode scenario]
  (if (= :append scenario)
    (#{:1x2 :1x4 :2x2 :3x2} topology)
    (and (= topology (scenario-topologies scenario))
         (or (not (startup-scenarios scenario)) (= :cold mode)))))

(defn- negative-scenario? [scenario]
  (#{:snsd-append :parity-capacity :parity-drift} scenario))

(defn policy
  "Fixture override. Otherwise exercise CLI topology and RustFS STANDARD parity."
  [topology scenario]
  (when-not (profiles topology)
    (throw (ex-info "Unsupported expansion-gate topology." {:topology topology})))
  (case scenario
    :mixed-width {:RUSTFS_STORAGE_CLASS_STANDARD "EC:2"}
    :parity-capacity {:RUSTFS_STORAGE_CLASS_STANDARD "EC:4"}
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
  (and (= :append (:expansion-scenario test)) (#{:2x2 :3x2} (:topology test))))

(defn- require! [condition message evidence]
  (when-not condition (throw (ex-info message evidence))))

(defn- node-endpoint [test node]
  (topo/endpoint-url node (:s3-port test)))

(defn- request! [test http node route & [body]]
  (admin/admin-request!
   (merge (select-keys test [:access-key :secret-key])
          {:http http :endpoint (node-endpoint test node) :path (admin/paths route)
           :method (if body "POST" "GET")
           :body body :headers (if body {"content-type" "application/json"} {})
           :timeout-ms (if (= route :pool-maintenance-exit) 180000 20000)})))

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

(defn- geometry-valid? [doc volumes geometry]
  (let [expected (volumes-vector volumes)
        entries (pools doc)]
    (and (= expected (get doc "activeVolumes"))
         (== (count expected) (get doc "activePoolCount" 0) (count entries) (count geometry))
         (every? true?
                 (map-indexed
                  (fn [index pool]
                    (let [{:keys [width parity]} (nth geometry index)]
                      (and (== index (get pool "poolIndex" -1))
                           (= (nth expected index) (get pool "cmdLine"))
                           (== 1 (get pool "setCount" 0))
                           (== width (get pool "endpointCount" 0) (get pool "drivesPerSet" 0))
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
                      disk (get-in doc ["erasure" "this"])
                      sets (get-in doc ["erasure" "sets"])]
                  (require! (and (seq (get doc "id")) (seq disk) (seq sets)
                                 (= 1 (count (filter #{disk} (mapcat identity sets)))))
                            "Invalid on-disk format identity."
                            {:dir dir :id (get doc "id") :disk disk :sets sets})
                  {:id (get doc "id") :disk disk :sets sets}))
                (range 1 (inc drive-count))))))))

(defn- require-formats! [formats by-node deployment]
  (let [all-disks (mapcat val formats)]
    (require! (and (= (set (keys formats)) (set (keys by-node)))
                   (= (count all-disks) (count (set (map :disk all-disks))))
                   (every? (fn [[node disks]]
                             (let [{:keys [width drive-count]} (get by-node node)]
                               (and (= drive-count (count disks))
                                    (every? #(and (= deployment (:id %))
                                                  (= [width] (mapv count (:sets %))))
                                            disks))))
                           formats))
              "The retained or added disk format differs from deployed geometry."
              {:formats formats :expected by-node :deployment deployment})))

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
  (and (true? (get doc "reloaded"))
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

(defn- hot-expand! [trace test http old-nodes new-nodes before after policy]
  (let [coordinator (first old-nodes)
        target-nodes (into old-nodes new-nodes)]
    (begin! trace test http coordinator "expand")
    (db/stage-expansion-config! test target-nodes after policy)
    (require-document!
     (record-response! trace test http coordinator :pool-config-check "{}")
     #(true? (get % "valid")) "Hot expansion configuration check failed.")
    (boot! test new-nodes)
    (await-preflight! trace test http coordinator "{}")
    (let [cutover-start (util/relative-time-nanos)
          result (reload! trace test http coordinator "{\"apply\":true}"
                          (count (volumes-vector before)) (count (volumes-vector after)) "expand")
          cutover-end (util/relative-time-nanos)]
      (reset! (:active-pools-atom test) (count (volumes-vector after)))
      (reset! (:active-expansion-nodes test) target-nodes)
      (ready! test target-nodes)
      (assoc result :cutover {:start cutover-start :end cutover-end}))))

(defn- cold-expand! [test old-nodes target-nodes after policy]
  (stop! test old-nodes)
  (db/stage-expansion-config! test target-nodes after policy)
  (reset! (:active-pools-atom test) (count (volumes-vector after)))
  (reset! (:active-expansion-nodes test) target-nodes)
  (boot! test target-nodes)
  (ready! test target-nodes))

(defn- start-client [test node]
  (s3/make-client (merge (select-keys test [:access-key :secret-key])
                        {:endpoint (node-endpoint test node)
                         :timeout-ms (:request-timeout-ms test 10000)})))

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
        by-node (zipmap nodes (mapcat (fn [{:keys [nodes width] :as pool}]
                                       (repeat nodes (assoc pool :drive-count (quot width nodes))))
                                     geometry))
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
    {:drain complete
     :retired retired
     :surviving (evidence! trace test http remaining after geometry config)}))

(defn- target-config [test]
  (let [scenario (:expansion-scenario test)
        topology (:topology test)
        port (:s3-port test)
        old (db/active-cluster-nodes test)
        new-topology (if (#{:mixed-width :parity-capacity} scenario) :1x4 topology)
        joining (vec (take (:nodes (topo/topologies new-topology))
                           (remove (set old) (:nodes test))))
        before (topo/volumes-arg old topology port 1)
        added (if (= :snsd-append scenario)
                (str (node-endpoint test (first joining)) "/var/lib/rustfs/data{1...1}")
                (topo/volumes-arg joining new-topology port 1))
        parity (if (= :mixed-width scenario) 2 (:parity (profiles topology)))
        baseline (assoc (profiles topology) :parity parity)
        new-pool (assoc (profiles new-topology) :parity parity)]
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
                 (hot-expand! trace test http retained joining before after config)
                 (cold-expand! test retained nodes after config))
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
     :objects (versioned-evidence! test nodes seeds marker)}))

(defn- verify-restart! [trace test http state]
  (let [{:keys [expanded target seeds marker canaries]} @state
        {:keys [after target-geometry]} target
        nodes (db/active-cluster-nodes test)
        config (:expansion-policy test)]
    (require! (and expanded after) "Restart requires a verified expansion." {})
    ;; Consume the file left by the selected control path on each node.
    (restart! test nodes)
    (let [restarted (evidence! trace test http nodes after target-geometry config)
          objects (versioned-evidence! test nodes (into seeds canaries) marker)]
      (compare-durable! expanded restarted)
      (require! (and (= (:geometry expanded) (:geometry restarted))
                     (different-processes? (:processes expanded) (:processes restarted)))
                "Complete restart changed geometry or did not replace all RustFS processes."
                {:expanded expanded :restarted restarted})
      (swap! state assoc :expanded? true :expanded restarted)
      {:restarted restarted :objects objects})))

(defn- rejection-pattern [scenario]
  (case scenario
    :snsd-append #"(?is)single.drive.{0,100}(unsupported|cannot|not supported|not permitted)|unsupported.{0,100}single.drive|not supported.{0,100}single.drive|all args must have ellipses.{0,50}pool expansion"
    :parity-capacity #"(?is)parity.{0,120}(less than or equal to|exceeds|max(imum)?|greater than.{0,10}half)|(?:exceeds|max(imum)?).{0,80}parity"
    :parity-drift #"(?is)(different|mismatch|inconsistent).{0,90}(parity|storage.class)|(parity|storage.class).{0,90}(different|mismatch|inconsistent)"))

(defn- rejected-by-policy? [scenario text]
  (boolean (and (string? text) (re-find (rejection-pattern scenario) text))))

(defn- hot-reject!
  [trace test http coordinator scenario]
  (let [check (record-response! trace test http coordinator :pool-config-check "{}")
        deadline (+ (System/nanoTime) (* 45 1000000000))
        preflight (loop []
                    (let [reply (record-response! trace test http coordinator :pool-preflight "{}")
                          document (admin/response-json reply)]
                      (if (or (not= :parity-drift scenario)
                              (true? (get document "readyForHotReload"))
                              (rejected-by-policy? scenario (:body reply))
                              (>= (System/nanoTime) deadline))
                        reply
                        (do (Thread/sleep 750) (recur)))))
        apply-response (record-response! trace test http coordinator :pool-maintenance-exit "{\"apply\":true}")
        check-doc (admin/response-json check)
        preflight-doc (admin/response-json preflight)]
    (require! (and (if (= :parity-drift scenario)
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
          (every? seq (vals diagnostics))
          (swap! trace conj {:route :cold-startup-rejection :diagnostics diagnostics})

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
        geometry [{:width width :parity parity :nodes (count nodes)}]]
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

(defn- reject!
  [trace test http state]
  (let [{:keys [before retained joining after baseline-geometry]} (target-config test)
        nodes (into retained joining)
        coordinator (first retained)
        config (:expansion-policy test)
        scenario (:expansion-scenario test)
        drift? (= scenario :parity-drift)
        joining-config (cond-> config drift? (assoc :RUSTFS_STORAGE_CLASS_STANDARD "EC:2"))
        baseline (evidence! trace test http retained before baseline-geometry config)]
    (if (= :hot (:expansion-mode test))
      (if (= :snsd-append scenario)
        (let [reply (record-response! trace test http coordinator :pool-maintenance-enter "{\"mode\":\"expand\"}")]
          (require! (and (#{400 409 422 501} (:status reply)) (rejected-by-policy? scenario (:body reply)))
                    "Singleton deployment did not reject hot expansion." {:response reply}))
        (do
          (begin! trace test http coordinator "expand")
          (db/stage-expansion-config! test retained after config)
          (db/stage-expansion-config! test joining after joining-config)
          (when drift? (boot! test joining))
          (hot-reject! trace test http coordinator scenario)
          (when drift? (stop! test joining))
          (db/stage-expansion-config! test retained before config)
          (require-document!
           (record-response! trace test http coordinator :pool-maintenance-exit "{\"apply\":false}")
           #(and (true? (get % "aborted")) (true? (get % "maintenanceExited")))
           "Rejected hot expansion could not exit maintenance cleanly.")))
      (do
        (stop! test retained)
        (db/stage-expansion-config! test retained after config)
        (db/stage-expansion-config! test joining after joining-config)
        (boot-expecting-rejection! trace test nodes scenario)
        (stop! test nodes)
        (db/stage-expansion-config! test retained before config)
        (boot! test retained)
        (ready! test retained)))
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

(defn- canary! [test conn op]
  (let [key (str "canary-" (:index (:value op)))
        body (str "canary-payload:" key)
        {:keys [version-id sha256]} (s3/put-object! conn (:bucket test) key body)
        read-back (s3/get-object! conn (:bucket test) key :version-id version-id)]
    (require! (and (seq version-id) (= sha256 (:sha256 read-back)))
              "Acknowledged live write was not readable by version." {:key key})
    {:key key :version-id version-id :sha256 sha256}))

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
              marker (delete-seed! test (first (:nodes test)))]
          (swap! state assoc :seeds seeds :marker marker)))))
  (invoke! [_ test op]
    (let [trace (atom [])]
      (try
        (let [value (case (:f op)
                      :verify-expansion-quorum (verify-quorum! test conn state)
                      :expansion-canary (let [result (canary! test conn op)]
                                          (swap! state update :canaries (fnil conj []) result)
                                          result)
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
                      :retire (retire! trace test http state))]
          (assoc op :type :ok :value (cond-> value (seq @trace) (assoc :admin-trace @trace))))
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

(defn expansion-checker
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [spans (canary-spans history)
            by-op (group-by :f (remove #(= :invoke (:type %)) history))
            expand (get by-op :expand)
            restart (get by-op :verify-expansion-restart)
            retire (get by-op :retire)
            canary (get by-op :expansion-canary)
            quorum (get by-op :verify-expansion-quorum)
            scenario (:expansion-scenario test)
            append? (not (or (negative-scenario? scenario) (startup-scenarios scenario)))
            hot? (= :hot (:expansion-mode test))
            cutover (get-in (first expand) [:value :cutover])
            cutover-start (:start cutover)
            cutover-end (:end cutover)
            spanning (filter #(spans-cutover? % cutover-start cutover-end) spans)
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
                          (not (and (= 1 (count retire)) (= :ok (:type (first retire)))
                                    (seq (get-in (first retire) [:value :objects])))))
                     (conj {:type :missing-or-failed-retirement :operations (vec retire)})
                     (some #(true? (get-in % [:error :data :corrupt?])) (get by-op :expansion-probe))
                     (conj {:type :corrupted-object-under-chaos})
                     (and hot? append?
                          (or (not (and (number? cutover-start) (number? cutover-end)
                                        (<= cutover-start cutover-end)))
                              (empty? spanning)
                              (some #(not= :ok (:type (:complete %))) spans)))
                     (conj {:type :live-io-not-proven
                            :cutover cutover
                            :spanning (count spanning)
                            :failures (vec (keep (fn [{:keys [complete]}]
                                                   (when (not= :ok (:type complete)) complete))
                                                 spans))}))]
        {:valid? (empty? errors)
         :admission-policy-commit admission-policy-commit
         :candidate-sha256 (:candidate-sha256 test)
         :evidence-tier (if (:expansion-smoke? test) :smoke :independent-devices)
         :scenario (:expansion-scenario test)
         :mode (:expansion-mode test)
         :node-loss-quorum (get-in (first quorum) [:value :quorum])
         :canary-operations (count canary)
         :concurrent-canary-operations (count spanning)
         :logical-topologies {:baseline (get-in (first expand) [:value :baseline :geometry])
                              :expanded (get-in (first expand) [:value :expanded :geometry])
                              :restored (get-in (first expand) [:value :restored :geometry])
                              :restarted (or (get-in (first restart) [:value :restarted :geometry])
                                             (get-in (first expand) [:value :restarted :geometry]))
                              :survivors (get-in (first retire) [:value :final :geometry])}
         :fixture-digests (when-let [objects (get-in (first expand) [:value :objects])]
                            (frequencies
                             (for [[[key _] sha] (:digests (first (vals objects)))] [key sha])))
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
        append? (not (or (negative-scenario? scenario) (startup-scenarios scenario)))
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
                                     (gen/once {:type :invoke :f :retire}))))))))}))
