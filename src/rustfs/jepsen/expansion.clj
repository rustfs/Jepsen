(ns rustfs.jepsen.expansion
  "Release gate for the expansion regressions tracked in rustfs/backlog#3412."
  (:require [clojure.edn :as edn]
            [clojure.set :as set]
            [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as db]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(def profiles
  {:1x1 {:width 1 :parity 0}
   :1x4 {:width 4 :parity 2}
   :2x2 {:width 4 :parity 2}
   :3x2 {:width 6 :parity 2}})

(def startup-scenarios
  {:startup-1x2 :1x4
   :startup-1x3 :1x4
   :startup-2x1 :2x2
   :startup-3x1 :3x2
   :startup-low-parity :3x2})

(def scenarios
  (into #{:append :inline :width-mismatch :parity-mismatch} (keys startup-scenarios)))

(defn- negative-scenario? [scenario]
  (or (startup-scenarios scenario) (#{:width-mismatch :parity-mismatch} scenario)))

(defn policy
  [topology scenario]
  (let [{:keys [width parity]} (profiles topology)]
    (when-not width
      (throw (ex-info "Unsupported expansion-gate topology." {:topology topology})))
    (cond-> {}
      (pos? parity) (assoc :RUSTFS_STORAGE_CLASS_STANDARD (str "EC:" parity))
      (and (pos? parity) (not= :width-mismatch scenario))
      (assoc :RUSTFS_ERASURE_SET_DRIVE_COUNT (str width)))))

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

(defn- geometry-valid? [doc volumes {:keys [width parity]}]
  (let [expected (volumes-vector volumes)
        entries (pools doc)]
    (and (= expected (get doc "activeVolumes"))
         (== (count expected) (get doc "activePoolCount" 0) (count entries))
         (every? true?
                 (map-indexed
                  (fn [index pool]
                    (and (== index (get pool "poolIndex" -1))
                         (= (nth expected index) (get pool "cmdLine"))
                         (== 1 (get pool "setCount" 0))
                         (== width (get pool "endpointCount" 0) (get pool "drivesPerSet" 0))
                         (== parity (get pool "parityDrives" -1))
                         (== (- width parity) (get pool "dataDrives" -1))))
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

(defn- format-snapshot! [test nodes]
  (let [drive-count (:drives-per-node (topo/topologies (:topology test)))]
    (c/on-nodes
     test nodes
     (fn [_ _]
       (c/su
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

(defn- require-formats! [formats nodes-per-pool width deployment]
  (let [all-disks (mapcat val formats)]
    (require! (and (= (count all-disks) (count (set (map :disk all-disks))))
                   (every? (fn [[_ disks]]
                             (and (= (quot width nodes-per-pool) (count disks))
                                  (every? #(and (= deployment (:id %))
                                                (= [width] (mapv count (:sets %))))
                                          disks)))
                           formats))
              "The retained or added disk format differs from deployed geometry."
              {:formats formats :width width :deployment deployment})))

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
        inline? (= :inline (:expansion-scenario test))
        body (if inline? (str "{\"volumesSpec\":" (pr-str after) "}") "{}")
        apply-body (if inline?
                     (str "{\"apply\":true,\"volumesSpec\":" (pr-str after) "}")
                     "{\"apply\":true}")]
    (begin! trace test http coordinator "expand")
    ;; Inline acceptance leaves all running nodes' baseline files untouched so
    ;; any restart survival has to come from the RustFS control path itself.
    (db/stage-expansion-config! test (if inline? new-nodes (:nodes test)) after policy)
    (require-document!
     (record-response! trace test http coordinator :pool-config-check body)
     #(true? (get % "valid")) "Hot expansion configuration check failed.")
    (boot! test new-nodes)
    (await-preflight! trace test http coordinator body)
    (let [result (reload! trace test http coordinator apply-body
                          (count (volumes-vector before)) (count (volumes-vector after)) "expand")]
      (reset! (:active-pools-atom test) (count (volumes-vector after)))
      (ready! test (:nodes test))
      result)))

(defn- cold-expand! [test old-nodes target-nodes after policy]
  (stop! test old-nodes)
  (db/stage-expansion-config! test target-nodes after policy)
  (reset! (:active-pools-atom test) (count (volumes-vector after)))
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
        formats (format-snapshot! test nodes)]
    (require-formats! formats (:nodes (topo/topologies (:topology test))) (:width geometry) deployment)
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
        joining (filterv (complement (set old)) (:nodes test))
        before (topo/volumes-arg old topology port 1)
        target (topo/volumes-arg (:nodes test) topology port 2)]
    (case scenario
      :width-mismatch (let [joining (subvec joining 0 2)]
                        {:before before :retained old :joining joining
                         :after (str before " " (topo/volumes-arg joining :2x2 port 1))})
      {:before before :retained old :joining joining :after target})))

(defn- append!
  [trace test http state]
  (let [{:keys [before retained joining after]} (target-config test)
        nodes (:nodes test)
        scenario (:expansion-scenario test)
        geometry (profiles (:topology test))
        config (:expansion-policy test)
        baseline (evidence! trace test http retained before geometry config)
        seeds (:seeds @state)
        marker (:marker @state)
        mode (:expansion-mode test)
        reload (if (= :hot mode)
                 (hot-expand! trace test http retained joining before after config)
                 (cold-expand! test retained nodes after config))
        expanded (evidence! trace test http nodes after geometry config)
        retained-processes (select-keys (:processes expanded) retained)]
    (compare-durable! baseline expanded)
    (if (= :hot mode)
      (require! (and (= (:processes baseline) retained-processes)
                     (every? #(== % (get reload "newGeneration")) (vals (:topology-generations expanded))))
                "Hot cutover restarted a retained process or left an old generation." {:expanded expanded})
      (require! (different-processes? (:processes baseline) retained-processes)
                "Cold expansion did not restart every retained process." {:expanded expanded}))
    (swap! state assoc :expanded expanded :target-volumes after)
    {:scenario scenario :mode mode :baseline baseline :expanded expanded
     :objects (versioned-evidence! test nodes seeds marker)}))

(defn- verify-restart! [trace test http state]
  (let [{:keys [expanded target-volumes seeds marker canaries]} @state
        geometry (profiles (:topology test))
        nodes (:nodes test)
        config (:expansion-policy test)]
    (require! (and expanded target-volumes) "Restart requires a verified expansion." {})
    ;; Consume the file left by the selected control path on each node.
    (restart! test nodes)
    (let [restarted (evidence! trace test http nodes target-volumes geometry config)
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
    :width-mismatch #"(?is)(different|mismatch|inconsistent|same|uniform).{0,70}(strip|set.width|drives.per.set|erasure.geometry)|(strip|set.width|drives.per.set|erasure.geometry).{0,70}(mismatch|different|inconsistent|same|uniform)"
    :parity-mismatch #"(?is)(different|mismatch|inconsistent|same|uniform).{0,70}(parity|storage.class)|(parity|storage.class).{0,70}(different|mismatch|inconsistent|same|uniform)"
    :startup-low-parity #"(?is)(parity|storage.class|EC).{0,60}(minimum|at least|>=|below)|(minimum|at least|>=|below).{0,60}(parity|storage.class)"
    #"(?is)(drives|endpoints|set.width|stripe).{0,80}(at least|minimum|too few|below)|(at least|minimum|too few|below).{0,80}(drives|endpoints|set.width|stripe)"))

(defn- rejected-by-policy? [scenario text]
  (boolean (and (string? text) (re-find (rejection-pattern scenario) text))))

(defn- hot-reject!
  [trace test http coordinator scenario]
  (let [check (record-response! trace test http coordinator :pool-config-check "{}")
        preflight (record-response! trace test http coordinator :pool-preflight "{}")
        apply-response (record-response! trace test http coordinator :pool-maintenance-exit "{\"apply\":true}")
        check-doc (admin/response-json check)
        preflight-doc (admin/response-json preflight)]
    (require! (and (false? (get check-doc "valid"))
                   (false? (get preflight-doc "ready"))
                   (false? (get preflight-doc "readyForHotReload"))
                   (rejected-by-policy? scenario (str/join "\n" (get check-doc "errors")))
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

(defn- fresh-start-reject! [trace test]
  (let [scenario (:expansion-scenario test)
        topology (:topology test)
        {:keys [nodes drives-per-node]} (topo/topologies topology)
        nodes (subvec (:nodes test) 0 nodes)
        volumes (topo/volumes-arg nodes topology (:s3-port test) 1)
        [volumes config] (case scenario
                           :startup-1x2 [(str/replace volumes "data{1...4}" "data{1...2}") {}]
                           :startup-1x3 [(str/replace volumes "data{1...4}" "data{1...3}") {}]
                           (:startup-2x1 :startup-3x1) [(str/replace volumes "data{1...2}" "data1") {}]
                           :startup-low-parity [volumes (assoc (:expansion-policy test) :RUSTFS_STORAGE_CLASS_STANDARD "EC:1")])]
    (db/stage-expansion-config! test nodes volumes config)
    (boot-expecting-rejection! trace test nodes scenario)
    (stop! test nodes)
    (let [formats (c/on-nodes test nodes
                              (fn [_ _]
                                (c/su (apply c/exec :find (concat (map topo/data-dir (range 1 (inc drives-per-node)))
                                                                  [:-name "format.json" :-print])))))]
      (require! (and (= (set nodes) (set (keys formats))) (every? str/blank? (vals formats)))
                "A rejected fresh topology left a formatted disk." {:formats formats})
      {:startup-rejection (last @trace) :volumes volumes :config config :formats formats})))

(defn- reject!
  [trace test http state]
  (let [{:keys [before retained joining after]} (target-config test)
        nodes (into retained joining)
        coordinator (first retained)
        config (:expansion-policy test)
        scenario (:expansion-scenario test)
        geometry (profiles (:topology test))
        bad-config (cond-> config
                     (= scenario :parity-mismatch) (assoc :RUSTFS_STORAGE_CLASS_STANDARD "EC:3"))
        baseline (evidence! trace test http retained before geometry config)]
    (if (= :hot (:expansion-mode test))
      (do
        (begin! trace test http coordinator "expand")
        (db/stage-expansion-config! test nodes after bad-config)
        (hot-reject! trace test http coordinator scenario)
        (db/stage-expansion-config! test retained before config)
        (require-document!
         (record-response! trace test http coordinator :pool-maintenance-exit "{\"apply\":false}")
         #(and (true? (get % "aborted")) (true? (get % "maintenanceExited")))
         "Rejected hot expansion could not exit maintenance cleanly."))
      (do
        (stop! test retained)
        (db/stage-expansion-config! test nodes after bad-config)
        (boot-expecting-rejection! trace test nodes scenario)
        (stop! test nodes)
        (db/stage-expansion-config! test retained before config)
        (boot! test retained)
        (ready! test retained)))
    (let [restored (evidence! trace test http retained before geometry config)]
      (compare-durable! baseline restored)
      (when (= :hot (:expansion-mode test))
        (require! (= (:processes baseline) (:processes restored))
                  "Rejected hot expansion restarted a retained process." {:restored restored}))
      (swap! state assoc :rejected? true)
      {:scenario scenario :mode (:expansion-mode test) :baseline baseline :restored restored
       :objects (versioned-evidence! test retained (:seeds @state) (:marker @state))})))

(defn- retire! [trace test http state]
  (require! (:expanded? @state) "Retirement requires a verified expansion and restart." {})
  (let [nodes (:nodes test)
        n (:nodes (topo/topologies (:topology test)))
        survivors (subvec nodes n)
        volumes (topo/volumes-arg survivors (:topology test) (:s3-port test) 1)
        config (:expansion-policy test)
        geometry (profiles (:topology test))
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
                      :expansion-canary (let [result (canary! test conn op)]
                                          (swap! state update :canaries (fnil conj []) result)
                                          result)
                      :expand (cond
                                (startup-scenarios (:expansion-scenario test)) (fresh-start-reject! trace test)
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

(defn expansion-checker
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [by-op (group-by :f (remove #(= :invoke (:type %)) history))
            expand (get by-op :expand)
            restart (get by-op :verify-expansion-restart)
            retire (get by-op :retire)
            canary (get by-op :expansion-canary)
            scenario (:expansion-scenario test)
            negative? (negative-scenario? scenario)
            hot? (= :hot (:expansion-mode test))
            transition-start (first (filter #(and (= :invoke (:type %)) (= :expand (:f %))) history))
            transition-end (first expand)
            concurrent (filter #(and (:time transition-start) (:time transition-end)
                                     (:time %) (<= (:time transition-start) (:time %) (:time transition-end)))
                               canary)
            errors (cond-> []
                     (not (and (= 1 (count expand)) (= :ok (:type (first expand)))
                               (if (startup-scenarios scenario)
                                 (seq (get-in (first expand) [:value :startup-rejection :diagnostics]))
                                 (seq (get-in (first expand) [:value :objects])))))
                     (conj {:type :missing-or-failed-expansion :operations (vec expand)})
                     (and (not negative?)
                          (not (and (= 1 (count restart)) (= :ok (:type (first restart)))
                                    (seq (get-in (first restart) [:value :objects])))))
                     (conj {:type :missing-or-failed-restart :operations (vec restart)})
                     (and (not negative?)
                          (not (and (= 1 (count retire)) (= :ok (:type (first retire)))
                                    (seq (get-in (first retire) [:value :objects])))))
                     (conj {:type :missing-or-failed-retirement :operations (vec retire)})
                     (some #(true? (get-in % [:error :data :corrupt?])) (get by-op :expansion-probe))
                     (conj {:type :corrupted-object-under-chaos})
                     (and hot? (not negative?)
                          (or (not-any? #(= :ok (:type %)) concurrent)
                              (some #(not= :ok (:type %)) canary)))
                     (conj {:type :live-io-not-proven :concurrent (count concurrent)
                            :failures (vec (remove #(= :ok (:type %)) canary))}))]
        {:valid? (empty? errors)
         :candidate-sha256 (:candidate-sha256 test)
         :evidence-tier (if (:expansion-smoke? test) :smoke :independent-devices)
         :scenario (:expansion-scenario test)
         :mode (:expansion-mode test)
         :canary-operations (count canary)
         :concurrent-canary-operations (count concurrent)
         :logical-topologies {:baseline (get-in (first expand) [:value :baseline :geometry])
                              :expanded (get-in (first expand) [:value :expanded :geometry])
                              :restored (get-in (first expand) [:value :restored :geometry])
                              :restarted (get-in (first restart) [:value :restarted :geometry])
                              :survivors (get-in (first retire) [:value :final :geometry])}
         :fixture-digests (when-let [objects (get-in (first expand) [:value :objects])]
                            (frequencies
                             (for [[[key _] sha] (:digests (first (vals objects)))] [key sha])))
         :errors errors}))))

(defn compare-gate-results!
  [candidate scenario hot cold]
  (let [h (:workload hot)
        c (:workload cold)
        negative? (#{:width-mismatch :parity-mismatch} scenario)
        stages (if negative? [:baseline :restored] [:baseline :expanded :restarted :survivors])]
    (require! (and (every? :valid? [hot cold h c])
                   (every? #(true? (:valid? %)) [hot cold h c])
                   (= :hot (:mode h)) (= :cold (:mode c))
                   (#{:independent-devices :smoke} (:evidence-tier h))
                   (= (:evidence-tier h) (:evidence-tier c))
                   (= scenario (:scenario h) (:scenario c))
                   (= candidate (:candidate-sha256 h) (:candidate-sha256 c))
                   (every? #(seq (get-in h [:logical-topologies %])) stages)
                   (= (:logical-topologies h) (:logical-topologies c))
                   (= 4 (reduce + 0 (vals (:fixture-digests h))))
                   (= (:fixture-digests h) (:fixture-digests c)))
              "Hot and cold expansion did not prove the same logical result for the pinned candidate."
              {:candidate candidate :scenario scenario :hot h :cold c})
    {:valid? true :candidate-sha256 candidate :scenario scenario
     :evidence-tier (:evidence-tier h) :logical-topologies (:logical-topologies h)}))

(defn -main [candidate scenario hot-results cold-results]
  (println (pr-str (compare-gate-results! candidate (keyword scenario)
                                          (edn/read-string (slurp hot-results))
                                          (edn/read-string (slurp cold-results))))))

(defn workload [opts]
  (let [state (atom {})
        counter (atom 0)
        negative? (negative-scenario? (:expansion-scenario opts))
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
             chaos (when (and (not negative?) (:generator nemesis))
                     (gen/nemesis (gen/time-limit (:time-limit test) (:generator nemesis)) probe))
             transition (if (and hot? (not negative?))
                          (gen/reserve 1 expand
                                       (->> canary (gen/stagger (/ 1.0 (:rate test)))
                                            (gen/time-limit (min (:time-limit test) 10))))
                          expand)]
         (gen/phases (gen/clients transition)
                     chaos
                     (when chaos recovery)
                     (when-not negative?
                       (gen/clients
                        (gen/phases (gen/once {:type :invoke :f :verify-expansion-restart})
                                    (gen/once {:type :invoke :f :retire})))))))}))
