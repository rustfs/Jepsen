(ns rustfs.jepsen.expansion-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.generator :as gen]
            [jepsen.generator.context :as ctx]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.db :as db]
            [rustfs.jepsen.expansion :as expansion]
            [rustfs.jepsen.topology :as topo])
  (:import [java.security MessageDigest]
           [java.util HexFormat]))

(deftest explicit-expansion-policy-and-product-contract
  (testing "Positive append matrix includes 1x1 + 1x1, 4x2, 4x4, 4x8, direct-append, and variable-shape same-width pools"
    (is (= {} (expansion/policy :1x1 :append)))
    (is (= {} (expansion/policy :2x2 :append) (expansion/policy :3x2 :append)))
    (is (= {} (expansion/policy :4x4 :append) (expansion/policy :4x8 :append)))
    (is (= 1 (get-in expansion/profiles [:1x2 :parity])))
    (is (= 3 (get-in expansion/profiles [:3x2 :parity])))
    (is (= 2 (get-in expansion/profiles [:4x8 :set-count])))
    (is (= 16 (get-in expansion/profiles [:4x8 :width])))
    ;; 1x1 + 1x1 is POSITIVE in both hot and cold modes
    (is (expansion/scenario-supported? :1x1 :hot :append))
    (is (expansion/scenario-supported? :1x1 :cold :append))
    (is (expansion/scenario-supported? :1x1 :hot :direct-append))
    (is (not (expansion/negative-scenario? :append)))
    ;; Large topologies and multi-set variable-shape positive scenarios
    (is (expansion/scenario-supported? :4x2 :hot :append))
    (is (expansion/scenario-supported? :4x4 :hot :append))
    (is (expansion/scenario-supported? :4x8 :hot :append))
    (is (expansion/scenario-supported? :4x8 :cold :append))
    (is (expansion/scenario-supported? :1x4 :hot :shape-1x4-2x2))
    (is (expansion/scenario-supported? :1x4 :cold :shape-1x4-2x2))
    (is (expansion/scenario-supported? :4x4 :hot :multiset-4x4-4x8))
    (is (expansion/scenario-supported? :4x4 :cold :multiset-4x4-4x8))
    (is (expansion/positive-append-scenario? :shape-1x4-2x2))
    (is (expansion/positive-append-scenario? :multiset-4x4-4x8))
    ;; Direct-append is hot-only
    (is (expansion/scenario-supported? :2x2 :hot :direct-append))
    (is (not (expansion/scenario-supported? :2x2 :cold :direct-append))))

  (testing "Negative matrix rejects mixed stripe widths, 1x1+1x4, parity capacity, and per-node EC/W drift"
    (is (expansion/negative-scenario? :mixed-width))
    (is (expansion/negative-scenario? :snsd-mixed-width))
    (is (expansion/negative-scenario? :parity-capacity))
    (is (expansion/negative-scenario? :parity-drift))
    (is (expansion/negative-scenario? :retained-ec-drift))
    (is (expansion/negative-scenario? :stripe-width-drift))
    (is (not (contains? expansion/scenarios :snsd-append)))
    (is (expansion/scenario-supported? :2x4 :hot :mixed-width))
    (is (expansion/scenario-supported? :2x4 :cold :mixed-width))
    (is (expansion/scenario-supported? :1x1 :hot :snsd-mixed-width))
    (is (expansion/scenario-supported? :1x1 :cold :snsd-mixed-width))
    (is (expansion/scenario-supported? :2x4 :hot :stripe-width-drift))
    (is (expansion/scenario-supported? :2x4 :cold :stripe-width-drift))
    (is (expansion/scenario-supported? :3x2 :hot :retained-ec-drift))
    (is (expansion/scenario-supported? :3x2 :cold :retained-ec-drift))
    (is (= {:RUSTFS_STORAGE_CLASS_STANDARD "EC:2"} (expansion/policy :2x4 :mixed-width)))
    (is (= {:RUSTFS_STORAGE_CLASS_STANDARD "EC:4"} (expansion/policy :2x4 :parity-capacity)))
    (is (= {:RUSTFS_STORAGE_CLASS_STANDARD "EC:3"} (expansion/policy :3x2 :retained-ec-drift)))
    (is (= {:RUSTFS_ERASURE_SET_DRIVE_COUNT "8"} (expansion/policy :2x4 :stripe-width-drift)))
    (is (= {:RUSTFS_STORAGE_CLASS_STANDARD "EC:0"} (expansion/policy :3x2 :startup-zero-parity))))

  (testing "1x1 and 1x4 volume strings form valid multi-node ellipsis expressions"
    (is (= "http://n1:9000/var/lib/rustfs/data{1...1}"
           (topo/volumes-arg ["n1"] :1x1 9000)))
    (is (= (str "http://n1:9000/var/lib/rustfs/data{1...4} "
                "http://n2:9000/var/lib/rustfs/data{1...4}")
           (topo/volumes-arg ["n1" "n2"] :1x4 9000 2)))))

(deftest multi-set-and-variable-shape-geometry-and-formats
  (testing "geometry-valid? accepts 4x4 (1x16) + 4x8 (2x16) and rejects setCount/endpointCount mismatches"
    (let [volumes "http://n{1...4}:9000/var/lib/rustfs/data{1...4} http://n{5...8}:9000/var/lib/rustfs/data{1...8}"
          geometry [(expansion/profiles :4x4) (expansion/profiles :4x8)]
          valid-doc {"activeVolumes" ["http://n{1...4}:9000/var/lib/rustfs/data{1...4}"
                                      "http://n{5...8}:9000/var/lib/rustfs/data{1...8}"]
                     "activePoolCount" 2
                     "activePools" [{"poolIndex" 0
                                     "cmdLine" "http://n{1...4}:9000/var/lib/rustfs/data{1...4}"
                                     "setCount" 1 "drivesPerSet" 16 "parityDrives" 4 "dataDrives" 12 "endpointCount" 16}
                                    {"poolIndex" 1
                                     "cmdLine" "http://n{5...8}:9000/var/lib/rustfs/data{1...8}"
                                     "setCount" 2 "drivesPerSet" 16 "parityDrives" 4 "dataDrives" 12 "endpointCount" 32}]}]
      (is (true? (expansion/geometry-valid? valid-doc volumes geometry)))
      ;; Wrong setCount or endpointCount must be rejected
      (is (false? (expansion/geometry-valid?
                   (assoc-in valid-doc ["activePools" 1 "setCount"] 1) volumes geometry)))
      (is (false? (expansion/geometry-valid?
                   (assoc-in valid-doc ["activePools" 1 "endpointCount"] 16) volumes geometry)))))

  (testing "formats-valid? validates multi-set 4x4 + 4x8 and variable-shape 1x4 + 2x2 disk layouts"
    (let [nodes ["n1" "n2" "n3" "n4" "n5" "n6" "n7" "n8"]
          geometry [(expansion/profiles :4x4) (expansion/profiles :4x8)]
          by-node (expansion/node-format-expectations nodes geometry)
          set-16 (vec (repeat 16 "d"))
          formats (merge
                   (into {} (for [n ["n1" "n2" "n3" "n4"]]
                              [n (mapv (fn [i] {:id "dep-1" :disk (str n "-" i) :sets [set-16]}) (range 4))]))
                   (into {} (for [n ["n5" "n6" "n7" "n8"]]
                              [n (mapv (fn [i] {:id "dep-1" :disk (str n "-" i) :sets [set-16 set-16]}) (range 8))])))]
      (is (= 4 (get-in by-node ["n1" :drive-count])))
      (is (= 1 (get-in by-node ["n1" :set-count])))
      (is (= 8 (get-in by-node ["n5" :drive-count])))
      (is (= 2 (get-in by-node ["n5" :set-count])))
      (is (true? (expansion/formats-valid? formats by-node "dep-1")))
      ;; Reject if a 4x8 node only has 1 set instead of 2
      (is (false? (expansion/formats-valid?
                   (assoc-in formats ["n5" 0 :sets] [set-16]) by-node "dep-1"))))

    (let [nodes ["n1" "n2" "n3"]
          geometry [(expansion/profiles :1x4) (expansion/profiles :2x2)]
          by-node (expansion/node-format-expectations nodes geometry)
          set-4 (vec (repeat 4 "d"))
          formats {"n1" (mapv (fn [i] {:id "dep-2" :disk (str "n1-" i) :sets [set-4]}) (range 4))
                   "n2" (mapv (fn [i] {:id "dep-2" :disk (str "n2-" i) :sets [set-4]}) (range 2))
                   "n3" (mapv (fn [i] {:id "dep-2" :disk (str "n3-" i) :sets [set-4]}) (range 2))}]
      (is (= 4 (get-in by-node ["n1" :drive-count])))
      (is (= 2 (get-in by-node ["n2" :drive-count])))
      (is (= 2 (get-in by-node ["n3" :drive-count])))
      (is (true? (expansion/formats-valid? formats by-node "dep-2"))))))

(deftest start-node-sources-only-config-file-on-node
  (testing "expansion-start-spec strips all topology env keys and boots by sourcing ONLY RUSTFS_CONFIG_FILE"
    (let [test-map {:expansion-gate? true
                    :topology :4x4
                    :s3-port 9000
                    :rpc-secret "jepsen-rpc-secret"
                    :workload-db-env {:RUSTFS_VOLUMES "stale-injected-volume"
                                      :RUSTFS_STORAGE_CLASS_STANDARD "EC:9"
                                      :RUSTFS_ERASURE_SET_DRIVE_COUNT "99"}
                    :rustfs-env {:RUSTFS_VOLUMES "cli-override-volume"}}
          {:keys [env bin args]} (db/expansion-start-spec test-map "n1" false)]
      (is (= db/expansion-config-file (:RUSTFS_CONFIG_FILE env)))
      (is (not (contains? env :RUSTFS_VOLUMES)))
      (is (not (contains? env :RUSTFS_STORAGE_CLASS_STANDARD)))
      (is (not (contains? env :RUSTFS_ERASURE_SET_DRIVE_COUNT)))
      (is (= "/bin/sh" bin))
      (is (= "-ec" (first args)))
      (is (re-find #"\. \"\$RUSTFS_CONFIG_FILE\"" (second args)))
      (is (re-find #"exec /usr/local/bin/rustfs server" (second args))))))

(deftest drift-and-rejection-patterns-and-node-configs
  (testing "drift scenarios preserve identical RUSTFS_VOLUMES while diverging only in EC or stripe width"
    (let [{:keys [retained-map joining-map]}
          (expansion/drift-node-configs :stripe-width-drift ["n1" "n2"] ["n3" "n4"] {:RUSTFS_ERASURE_SET_DRIVE_COUNT "8"})]
      (is (= {:RUSTFS_ERASURE_SET_DRIVE_COUNT "8"} (get retained-map "n1") (get retained-map "n2")))
      (is (= {:RUSTFS_ERASURE_SET_DRIVE_COUNT "4"} (get joining-map "n3") (get joining-map "n4"))))

    (let [{:keys [retained-map joining-map]}
          (expansion/drift-node-configs :retained-ec-drift ["n1" "n2" "n3"] ["n4" "n5" "n6"] {:RUSTFS_STORAGE_CLASS_STANDARD "EC:3"})]
      (is (= {:RUSTFS_STORAGE_CLASS_STANDARD "EC:3"} (get retained-map "n1") (get retained-map "n3")))
      (is (= {:RUSTFS_STORAGE_CLASS_STANDARD "EC:2"} (get retained-map "n2")))
      (is (= {:RUSTFS_STORAGE_CLASS_STANDARD "EC:3"} (get joining-map "n4")))))

  (testing "rejection patterns match concrete backend errors for mixed-width, 1x1+1x4, EC drift, and W drift"
    (is (expansion/rejected-by-policy? :mixed-width "erasure stripe width mismatch: existing pool W=8, added pool W=4"))
    (is (expansion/rejected-by-policy? :snsd-mixed-width "stripe width mismatch between W=1 and W=4"))
    (is (expansion/rejected-by-policy? :parity-drift "inconsistent storage class parity EC:3 vs EC:2"))
    (is (expansion/rejected-by-policy? :retained-ec-drift "peer node n2 has different storage class EC:2"))
    (is (expansion/rejected-by-policy? :stripe-width-drift "mismatch in RUSTFS_ERASURE_SET_DRIVE_COUNT (8 vs 4)"))))

(deftest cross-node-canaries-and-direct-payload
  (testing "canary-target-node spreads round-robin across coordinator, retained peers, and joining nodes"
    (let [nodes ["n1" "n2" "n3" "n4"]
          targets (mapv #(expansion/canary-target-node nodes %) (range 1 9))]
      (is (= #{"n1" "n2" "n3" "n4"} (set targets)))
      (is (= :coordinator (expansion/node-role ["n1" "n2"] "n1")))
      (is (= :retained (expansion/node-role ["n1" "n2"] "n2")))
      (is (= :joining (expansion/node-role ["n1" "n2"] "n3")))))

  (testing "direct-volumes-payload encodes inline volumesSpec cleanly"
    (is (= "{\"mode\":\"expand\",\"volumesSpec\":\"http://n1:9000/d1 http://n2:9000/d1\"}"
           (expansion/direct-volumes-payload "expand" "http://n1:9000/d1 http://n2:9000/d1")))
    (is (= "{\"apply\":true,\"mode\":\"expand\",\"volumesSpec\":\"http://n1:9000/d1 http://n2:9000/d1\"}"
           (expansion/direct-volumes-payload "expand" "http://n1:9000/d1 http://n2:9000/d1" true))))

  (testing "admin paths include pool-reload and rebalance routes"
    (is (= "/rustfs/admin/v3/pools/reload" (:pool-reload admin/paths)))
    (is (= "/rustfs/admin/v3/rebalance/start" (:rebalance-start admin/paths)))
    (is (= "/rustfs/admin/v3/rebalance/status" (:rebalance-status admin/paths)))))

(deftest one-node-loss-quorums
  (is (= {:remaining 2 :read-quorum 2 :write-quorum 3 :read-available? true :write-available? false}
         (expansion/node-loss-expectation (expansion/profiles :2x2))))
  (is (= {:remaining 4 :read-quorum 3 :write-quorum 4 :read-available? true :write-available? true}
         (expansion/node-loss-expectation (expansion/profiles :3x2))))
  (is (= {:remaining 6 :read-quorum 4 :write-quorum 5 :read-available? true :write-available? true}
         (expansion/node-loss-expectation (expansion/profiles :4x2))))
  (is (= {:remaining 12 :read-quorum 12 :write-quorum 12 :read-available? true :write-available? true}
         (expansion/node-loss-expectation (expansion/profiles :4x4))))
  (is (= {:remaining 12 :read-quorum 12 :write-quorum 12 :read-available? true :write-available? true}
         (expansion/node-loss-expectation (expansion/profiles :4x8))))
  (is (= {:remaining 0 :read-quorum 1 :write-quorum 2 :read-available? false :write-available? false}
         (expansion/node-loss-expectation (expansion/profiles :1x2)))))

(deftest daemon-startup-config-is-an-actual-file
  (is (= {:RUSTFS_VOLUMES "http://n1:9000/data{1...4} http://n2:9000/data{1...4}"
          :RUSTFS_ERASURE_SET_DRIVE_COUNT "4"
          :RUSTFS_STORAGE_CLASS_STANDARD "EC:2"}
         (db/parse-expansion-config
          (str "# Generated fixture\n"
               "export RUSTFS_VOLUMES=\"http://n1:9000/data{1...4} http://n2:9000/data{1...4}\"\n"
               "RUSTFS_ERASURE_SET_DRIVE_COUNT=4\nRUSTFS_STORAGE_CLASS_STANDARD=\"EC:2\"\n"))))
  (is (thrown? clojure.lang.ExceptionInfo (db/parse-expansion-config "RUSTFS_STORAGE_CLASS_STANDARD=EC:2")))
  (is (thrown? clojure.lang.ExceptionInfo
               (db/parse-expansion-config "RUSTFS_VOLUMES=a\nRUSTFS_VOLUMES=b"))))

(deftest partial-reload-does-not-pass
  (let [complete {"reloaded" true "zeroDowntime" true "maintenanceExited" true
                  "aborted" false "transitionKind" "expand" "previousPoolCount" 1M
                  "newPoolCount" 2M "previousGeneration" 0M "newGeneration" 1M
                  "peerResults" [{"success" true} {"success" true}]}]
    (is (expansion/successful-reload? complete 1 2 "expand"))
    (doseq [incomplete [nil
                        (assoc complete "maintenanceExited" false)
                        (assoc complete "zeroDowntime" false)
                        (assoc complete "newGeneration" 0M)
                        (assoc complete "peerResults" [])
                        (assoc-in complete ["peerResults" 1 "success"] false)]]
      (is (not (expansion/successful-reload? incomplete 1 2 "expand"))))))

(deftest missing-or-nonoverlapping-live-evidence-fails
  (let [run #(checker/check (expansion/expansion-checker)
                            {:expansion-mode :hot :expansion-scenario :append} % {})
        base [{:f :expand :type :invoke :time 10 :process 0}
              {:f :expand :type :ok :time 30 :process 0
               :value {:objects {:n1 {}} :cutover {:start 18 :end 22}}}
              {:f :verify-expansion-restart :type :ok :time 40 :process 0
               :value {:rolling {:steps [{:node "n1"} {:node "n2"}]} :objects {:n1 {}}}}
              {:f :verify-rebalance :type :ok :time 45 :process 0 :value {:objects {:n1 {}}}}
              {:f :retire :type :ok :time 50 :process 0 :value {:objects {:n2 {}}}}]
        span [{:f :expansion-canary :type :invoke :time 16 :process 1}
              {:f :expansion-canary :type :ok :time 24 :process 1
               :value {:target-node "n2" :role :retained}}]
        joining-precommit-503 [{:f :expansion-canary :type :invoke :time 19 :process 3}
                               {:f :expansion-canary :type :info :time 20 :process 3
                                :value {:target-node "n3" :role :joining :pre-commit-503? true}}]
        preflight [{:f :expansion-canary :type :invoke :time 11 :process 1}
                   {:f :expansion-canary :type :ok :time 14 :process 1}]
        after [{:f :expansion-canary :type :invoke :time 26 :process 1}
               {:f :expansion-canary :type :ok :time 28 :process 1}]
        failed [{:f :expansion-canary :type :invoke :time 16 :process 1}
                {:f :expansion-canary :type :fail :time 24 :process 1}]]
    (is (false? (:valid? (run []))))
    (is (false? (:valid? (run (concat base preflight)))))
    (is (false? (:valid? (run (concat base after)))))
    (is (false? (:valid? (run (concat base failed)))))
    ;; Missing retire or missing rebalance must fail
    (is (false? (:valid? (run (concat (pop base) span)))))
    (is (false? (:valid? (run (concat (remove #(= :verify-rebalance (:f %)) base) span)))))
    ;; Valid with spanning retained canary and optional pre-commit 503 info on joining node
    (is (true? (:valid? (run (concat base span)))))
    (is (true? (:valid? (run (concat base span joining-precommit-503)))))
    (is (= 2 (:rolling-restart-steps (run (concat base span)))))
    (is (true? (:valid? (run (concat base
                                     [{:f :expansion-canary :type :invoke :time 12 :process 2}
                                      {:f :expansion-canary :type :ok :time 17 :process 2
                                       :value {:target-node "n1" :role :coordinator}}]
                                     span)))))))

(deftest hot-canaries-continue-until-expand-completes
  (let [workload (expansion/workload {:expansion-scenario :append :expansion-mode :hot
                                      :rate 8 :time-limit 30})
        test {:concurrency 3 :rate 8 :time-limit 30
              :expansion-scenario :append :expansion-mode :hot :topology :1x4}
        generator ((:phased-generator-fn workload) test {} nil)]
    (loop [generator generator
           context (gen/context test)
           now 0
           seen-canaries 0
           expand-op nil
           expand-thread nil
           steps 0]
      (cond
        (> steps 40)
        (is false "Canaries did not stay active through expand.")

        (and expand-op (>= seen-canaries 2))
        (let [done (assoc expand-op :type :ok :time (+ now 1000000000))
              generator' (gen/update generator test context done)
              context' (ctx/free-thread context (+ now 1000000000) expand-thread)
              [next-op] (gen/op generator' test context')]
          (is (not= :expansion-canary (:f next-op)))
          (is (= :verify-expansion-restart (:f next-op))))

        :else
        (let [[op generator'] (gen/op generator test context)
              thread (ctx/process->thread context (:process op))
              busy (ctx/busy-thread context now thread)]
          (if (= :expand (:f op))
            (recur generator' busy now seen-canaries op thread (inc steps))
            (let [done (assoc op :type :ok :time (+ now 1000000000))]
              (recur (gen/update generator' test busy done)
                     (ctx/free-thread busy (+ now 1000000000) thread)
                     (+ now 1000000000)
                     (if (and expand-op (= :expansion-canary (:f op)))
                       (inc seen-canaries)
                       seen-canaries)
                     expand-op
                     expand-thread
                     (inc steps)))))))))

(deftest indeterminate-quorum-write-is-reconciled-after-recovery
  (let [unavailable {:write-available? false}
        available {:write-available? true}
        quorum {:class :indeterminate :status 503 :code "XMinioWriteQuorum"}
        insufficient {:class :indeterminate :status 503 :code "XMinioInsufficientWriteQuorum"}
        timeout {:class :indeterminate :status nil :code "SdkClientException"}
        absent {:present? false}
        present {:present? true :sha256 "abc" :version-id "v9"}
        proof #(expansion/quorum-write-proof %1 %2 %3 "abc")]
    (is (:proven? (proof unavailable quorum absent)))
    (is (:proven? (proof unavailable insufficient absent)))
    (is (= :indeterminate (:class (:write (proof unavailable quorum absent)))))
    (is (= :absent (:reconciled (:write (proof unavailable timeout absent)))))
    (is (:proven? (proof unavailable timeout absent)))
    (is (not (:proven? (proof unavailable quorum present))))
    (is (not (:proven? (proof unavailable timeout present))))
    (is (not (:proven? (proof unavailable {:class :indeterminate :status 503 :code "Other"} absent))))
    (is (not (:proven? (proof unavailable {:class :definite-fail :status 400 :code "InvalidRequest"} absent))))
    (is (not (:proven? (proof unavailable {:version-id "v1" :sha256 "abc"} absent))))
    (is (:proven? (proof available {:version-id "v1" :sha256 "abc"} absent)))
    (is (:proven? (proof available timeout present)))
    (is (= "v9" (:version-id (:canary (proof available timeout present)))))
    (is (not (:proven? (proof available timeout absent))))
    (is (not (:proven? (proof available timeout {:read-error {:class :indeterminate}}))))))

(defn- sha256-file [path]
  (let [digest (MessageDigest/getInstance "SHA-256")
        buffer (byte-array 65536)]
    (with-open [stream (java.io.FileInputStream. path)]
      (loop []
        (let [n (.read stream buffer)]
          (when (pos? n)
            (.update digest buffer 0 n)
            (recur)))))
    (.formatHex (HexFormat/of) (.digest digest))))

(deftest expansion-gate-rejects-binary-swaps-and-allocates-variable-shape-nodes
  (let [candidate (java.io.File/createTempFile "expansion-candidate" ".bin")
        _ (spit candidate "pinned-candidate")
        sha (sha256-file candidate)
        base {:workload :expansion-gate
              :topology :1x2
              :expansion-mode :hot
              :expansion-scenario :append
              :pools 2
              :concurrency 2
              :nodes topo/default-jepsen-nodes
              :host-template "n%d"
              :rate 1
              :time-limit 5
              :faults #{:partition}
              :local-binary (.getAbsolutePath candidate)
              :candidate-sha256 sha}]
    (try
      (doseq [swap [{:faults #{:rolling-upgrade}}
                    {:faults #{:partition :rolling-upgrade}}
                    {:upgrade-from-binary (.getAbsolutePath candidate)}
                    {:faults #{:rolling-upgrade}
                     :upgrade-from-binary (.getAbsolutePath candidate)}]]
        (is (thrown-with-msg?
             clojure.lang.ExceptionInfo
             #"pinned candidate"
             (core/rustfs-test (merge base swap)))))
      (let [built (core/rustfs-test base)]
        (is (:expansion-gate? built))
        (is (= sha (:candidate-sha256 built)))
        (is (= ["n1" "n2"] (:nodes built)))
        (is (not (core/binary-swap-requested? built))))

      ;; Variable-shape 1x4 + 2x2 allocates 3 nodes with per-node drives {n1: 4, n2: 2, n3: 2}
      (let [built-shape (core/rustfs-test (assoc base :topology :1x4 :expansion-scenario :shape-1x4-2x2))]
        (is (= ["n1" "n2" "n3"] (:nodes built-shape)))
        (is (= {"n1" 4 "n2" 2 "n3" 2} (:node-drives built-shape)))
        (is (= 4 (db/node-drives built-shape "n1")))
        (is (= 2 (db/node-drives built-shape "n2"))))

      ;; Multi-set 4x4 + 4x8 allocates 8 nodes with per-node drives {n1..n4: 4, n5..n8: 8}
      (let [built-multi (core/rustfs-test (assoc base :topology :4x4 :expansion-scenario :multiset-4x4-4x8))]
        (is (= 8 (count (:nodes built-multi))))
        (is (= 4 (db/node-drives built-multi "n1")))
        (is (= 8 (db/node-drives built-multi "n5"))))

      ;; Expansion-window fault scenarios construct cleanly
      (doseq [fault-scen [:fault-peer-commit-drop :fault-config-write-ro :fault-retry-idempotency]]
        (let [built-fault (core/rustfs-test (assoc base :topology :3x2 :expansion-scenario fault-scen))]
          (is (= 6 (count (:nodes built-fault))))
          (is (expansion/fault-scenario? fault-scen))))
      (finally (.delete candidate)))))

(deftest comparison-rejects-unknown-artifacts-and-drift
  (let [policy {"drivesPerSet" 6 "parityDrives" 2}
        result {:valid? true
                :workload {:valid? true :evidence-tier :independent-devices
                           :admission-policy-commit expansion/admission-policy-commit
                           :mode :hot :candidate-sha256 "candidate"
                           :scenario :append
                           :logical-topologies {:baseline [policy] :expanded [policy policy]
                                                :restarted [policy policy] :survivors [policy]}
                           :fixture-digests {["a" "one"] 2 ["b" "two"] 2}}}
        cold (assoc-in result [:workload :mode] :cold)
        compare #(expansion/compare-gate-results! "candidate" :append result %)]
    (is (true? (:valid? (compare cold))))
    (doseq [mismatch [(assoc cold :valid? :unknown)
                      (assoc-in cold [:workload :mode] :hot)
                      (assoc-in cold [:workload :evidence-tier] :smoke)
                      (assoc-in cold [:workload :candidate-sha256] "different")
                      (assoc-in cold [:workload :admission-policy-commit] "different")
                      (assoc-in cold [:workload :logical-topologies :restarted] [policy])
                      (assoc-in cold [:workload :fixture-digests ["b" "two"]] 0)]]
      (is (thrown? clojure.lang.ExceptionInfo (compare mismatch))))))
