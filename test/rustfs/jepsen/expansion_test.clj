(ns rustfs.jepsen.expansion-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.generator :as gen]
            [jepsen.generator.context :as ctx]
            [jepsen.generator.test :as gtest]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.db :as db]
            [rustfs.jepsen.expansion :as expansion]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.workloads :as workloads])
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

;; ---------------------------------------------------------------------------
;; RSI Campaign Regression Tests (Bugs #15 - #21)
;; ---------------------------------------------------------------------------

(deftest heterogeneous-three-pool-expansion-regression-bug-16
  (testing "4x4 (1x16) -> +8x8 (4x16) -> +12x4 (3x16) scenario planning, geometry tuples [(1,16,4),(4,16,4),(3,16,4)], and formats"
    (let [nodes (mapv #(str "n" %) (range 1 25))
          scenario :heterogeneous-3pool-4x4-8x8-12x4
          test-map {:topology :4x4
                    :expansion-scenario scenario
                    :expansion-mode :hot
                    :s3-port 9000
                    :nodes nodes}
          cfg (expansion/target-config test-map)
          volumes (:after cfg)
          geometry (:target-geometry cfg)
          valid-doc {"activeVolumes" ["http://n{1...4}:9000/var/lib/rustfs/data{1...4}"
                                      "http://n{5...12}:9000/var/lib/rustfs/data{1...8}"
                                      "http://n{13...24}:9000/var/lib/rustfs/data{1...4}"]
                     "activePoolCount" 3
                     "activePools" [{"poolIndex" 0
                                     "cmdLine" "http://n{1...4}:9000/var/lib/rustfs/data{1...4}"
                                     "setCount" 1 "drivesPerSet" 16 "parityDrives" 4 "dataDrives" 12 "endpointCount" 16}
                                    {"poolIndex" 1
                                     "cmdLine" "http://n{5...12}:9000/var/lib/rustfs/data{1...8}"
                                     "setCount" 4 "drivesPerSet" 16 "parityDrives" 4 "dataDrives" 12 "endpointCount" 64}
                                    {"poolIndex" 2
                                     "cmdLine" "http://n{13...24}:9000/var/lib/rustfs/data{1...4}"
                                     "setCount" 3 "drivesPerSet" 16 "parityDrives" 4 "dataDrives" 12 "endpointCount" 48}]}
          by-node (expansion/node-format-expectations nodes geometry)
          set-16 (vec (repeat 16 "d"))
          formats (merge
                   (into {} (for [n (subvec nodes 0 4)]
                              [n (mapv (fn [i] {:id "dep-3p" :disk (str n "-" i) :sets [set-16]}) (range 4))]))
                   (into {} (for [n (subvec nodes 4 12)]
                              [n (mapv (fn [i] {:id "dep-3p" :disk (str n "-" i) :sets (vec (repeat 4 set-16))}) (range 8))]))
                   (into {} (for [n (subvec nodes 12 24)]
                              [n (mapv (fn [i] {:id "dep-3p" :disk (str n "-" i) :sets (vec (repeat 3 set-16))}) (range 4))])))]
      (is (expansion/scenario-supported? :4x4 :hot scenario))
      (is (expansion/scenario-supported? :4x4 :cold scenario))
      (is (not (expansion/scenario-supported? :3x2 :hot scenario)))
      (is (expansion/positive-append-scenario? scenario))
      (is (= 3 (expansion/scenario-pool-count scenario)))
      (is (= 24 (expansion/required-nodes :4x4 scenario)))
      (is (= [[1 16 4] [4 16 4] [3 16 4]] (expansion/geometry-tuples geometry)))
      (is (= [[1 16 4] [4 16 4] [3 16 4]] (:target-geometry-tuples cfg)))
      (is (= 2 (count (:stages cfg))))
      (is (= [[1 16 4] [4 16 4]] (expansion/geometry-tuples (:target-geometry (first (:stages cfg))))))
      (is (= [[1 16 4] [4 16 4] [3 16 4]] (expansion/geometry-tuples (:target-geometry (second (:stages cfg))))))
      (is (true? (expansion/geometry-valid? valid-doc volumes geometry)))
      ;; Wrong setCount or endpointCount on Pool 1 (8x8) or Pool 2 (12x4) must fail
      (is (false? (expansion/geometry-valid?
                   (assoc-in valid-doc ["activePools" 1 "setCount"] 2) volumes geometry)))
      (is (false? (expansion/geometry-valid?
                   (assoc-in valid-doc ["activePools" 2 "setCount"] 4) volumes geometry)))
      (is (false? (expansion/geometry-valid?
                   (assoc-in valid-doc ["activePools" 2 "endpointCount"] 64) volumes geometry)))
      ;; Format validation across all 24 nodes and 128 drives
      (is (= 128 (reduce + 0 (map count (vals formats)))))
      (is (true? (expansion/formats-valid? formats by-node "dep-3p")))
      (is (false? (expansion/formats-valid?
                   (assoc-in formats ["n13" 0 :sets] [set-16 set-16]) by-node "dep-3p")))
      ;; One-node loss quorums for 8x8 and 12x4
      (is (= {:remaining 14 :read-quorum 12 :write-quorum 12 :read-available? true :write-available? true}
             (expansion/node-loss-expectation (expansion/profiles :8x8))))
      (is (= {:remaining 14 :read-quorum 12 :write-quorum 12 :read-available? true :write-available? true}
             (expansion/node-loss-expectation (expansion/profiles :12x4))))))

  (testing "core/rustfs-test constructs heterogeneous 3-pool expansion-gate with --pools 3 and rejects --pools 2"
    (let [candidate (java.io.File/createTempFile "expansion-3pool" ".bin")
          _ (spit candidate "pinned-3pool")
          sha (sha256-file candidate)
          base {:workload :expansion-gate
                :topology :4x4
                :expansion-mode :hot
                :expansion-scenario :heterogeneous-3pool-4x4-8x8-12x4
                :pools 3
                :concurrency 4
                :nodes topo/default-jepsen-nodes
                :host-template "n%d"
                :rate 1
                :time-limit 5
                :faults #{:partition}
                :local-binary (.getAbsolutePath candidate)
                :candidate-sha256 sha}]
      (try
        (let [built (core/rustfs-test base)]
          (is (= 24 (count (:nodes built))))
          (is (= 4 (db/node-drives built "n1")))
          (is (= 8 (db/node-drives built "n5")))
          (is (= 4 (db/node-drives built "n13")))
          (is (= 4 (db/node-drives built "n24"))))
        (is (thrown? clojure.lang.ExceptionInfo
                     (core/rustfs-test (assoc base :pools 2))))
        (finally (.delete candidate))))))

(deftest retryable-standby-preflight-classification-bug-17
  (testing "ready preflight converges cleanly"
    (let [resp {:status 200
                :body "{\"readyForHotReload\":true,\"maintenanceActive\":true,\"errors\":[]}"}
          cls (expansion/classify-preflight-response resp)]
      (is (= :ready (:state cls)))
      (is (false? (:retryable? cls)))))

  (testing "mid-init standby candidate pool format bootstrap errors classify as retryable"
    (doseq [resp [{:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":true,\"errors\":[\"standby candidate pool format.json not initialized yet\"]}"}
                  {:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":true,\"errors\":[\"candidate pool 1 disk /var/lib/rustfs/data1 unformatted during mid-init bootstrap\"]}"}
                  {:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":true,\"candidatePools\":[{\"poolIndex\":1,\"error\":\"waiting for standby peer n5:9000 format bootstrap\"}]}"}
                  {:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":true,\"errors\":[\"dial tcp 10.0.0.5:9000: connection refused\"]}"}
                  {:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":true,\"errors\":[]}"}
                  {:status 503
                   :body "{\"error\":\"standby peer temporarily unavailable\"}"}
                  {:status 425
                   :body "standby format bootstrap still starting"}]]
      (let [cls (expansion/classify-preflight-response resp)]
        (is (= :retryable-bootstrap (:state cls)) (str "Expected retryable for " resp))
        (is (true? (:retryable? cls)) (str "Expected :retryable? true for " resp)))))

  (testing "hard policy, stripe width, parity drift, foreign deployment, or maintenance-inactive errors fail fast"
    (doseq [resp [{:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":true,\"errors\":[\"erasure stripe width mismatch: existing W=16 vs candidate W=8\"]}"}
                  {:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":true,\"errors\":[\"inconsistent storage class parity EC:4 vs EC:2\"]}"}
                  {:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":true,\"errors\":[\"disk already formatted with different deployment ID\"]}"}
                  {:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":false,\"errors\":[\"maintenance mode not active\"]}"}
                  {:status 400
                   :body "{\"error\":\"invalid volume syntax\"}"}
                  ;; Mixed retryable + terminal error MUST fail fast (never mask terminal conflict!)
                  {:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":true,\"errors\":[\"standby format.json initializing\",\"stripe width mismatch: W=16 vs W=8\"]}"}]]
      (let [cls (expansion/classify-preflight-response resp)]
        (is (= :terminal-error (:state cls)) (str "Expected terminal error for " resp))
        (is (false? (:retryable? cls)) (str "Expected :retryable? false for " resp))))))

(deftest partitioned-delete-storm-and-delete-recovery-checker-bugs-15-and-18
  (testing "analyze-delete-recovery-logs catches BucketNotEmpty, blocked_delete_generation_conflict, and DeleteRecoveryLegacyAmbiguous"
    (let [clean (expansion/analyze-delete-recovery-logs
                 {"n1" "INFO server ready\nINFO delete recovery completed cleanly\n"
                  "n2" "INFO bucket deleted"})
          dirty (expansion/analyze-delete-recovery-logs
                 {"n1" "WARN delete_bucket failed: BucketNotEmpty on bucket jepsen-storm\n"
                  "n2" "ERROR scanner delete recovery hit blocked_delete_generation_conflict for key storm-k-1\n"
                  "n3" "WARN DeleteRecoveryLegacyAmbiguous detected on xl.meta during post-partition heal\n"})]
      (is (true? (:clean? clean)))
      (is (zero? (:anomaly-count clean)))
      (is (false? (:clean? dirty)))
      (is (= 3 (:anomaly-count dirty)))
      (is (= 1 (count (get-in dirty [:by-kind :bucket-not-empty]))))
      (is (= 1 (count (get-in dirty [:by-kind :blocked-delete-generation-conflict]))))
      (is (= 1 (count (get-in dirty [:by-kind :delete-recovery-legacy-ambiguous]))))))

  (testing "bucket-not-empty-error? recognizes S3 BucketNotEmpty errors"
    (is (true? (s3/bucket-not-empty-error? {:status 409 :code "BucketNotEmpty" :message "The bucket you tried to delete is not empty"})))
    (is (false? (s3/bucket-not-empty-error? {:status 404 :code "NoSuchBucket" :message "Not found"}))))

  (testing "partition-delete-storm-checker passes clean post-heal DeleteBucket and fails closed on Bug #15/#18 regressions"
    (let [chk (expansion/partition-delete-storm-checker)
          storm-ops [{:index 0 :time 1 :process 0 :type :invoke :f :storm-overwrite :value {:key "storm-k-1"}}
                     {:index 1 :time 2 :process 0 :type :ok     :f :storm-overwrite :value {:key "storm-k-1" :sha256 "s1"}}
                     {:index 2 :time 3 :process 1 :type :invoke :f :storm-overwrite :value {:key "storm-k-1"}}
                     {:index 3 :time 4 :process 1 :type :info   :f :storm-overwrite :value {:key "storm-k-1"}}
                     {:index 4 :time 5 :process 0 :type :invoke :f :storm-delete :value {:key "storm-k-1"}}
                     {:index 5 :time 6 :process 0 :type :ok     :f :storm-delete :value {:key "storm-k-1"}}]
          clean-verify {:index 6 :time 7 :process 0 :type :ok :f :storm-delete-bucket-verify
                        :value {:cleanliness {:bucket "jepsen-delete-storm"
                                              :purged-objects 0
                                              :remaining-objects 0
                                              :remaining-versions 0
                                              :delete-bucket-ok? true
                                              :bucket-not-empty? false
                                              :absent-after-delete? true}
                                :cross-node-absent? true
                                :node-logs {"n1" "INFO clean\n" "n2" "INFO clean\n"}}}]
      ;; Clean pass
      (is (true? (:valid? (checker/check chk nil (h/history (conj storm-ops clean-verify)) {}))))
      ;; Anti-vacuous: missing storm ops, missing cleanliness, or missing logs -> :unknown
      (is (= :unknown (:valid? (checker/check chk nil (h/history storm-ops) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (h/history [clean-verify]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (h/history (conj storm-ops (update clean-verify :value dissoc :node-logs))) {}))))
      ;; Bug #15 / #18 failure: DeleteBucket returned BucketNotEmpty
      (let [bne (assoc-in clean-verify [:value :cleanliness]
                          {:bucket "jepsen-delete-storm"
                           :remaining-objects 0
                           :remaining-versions 0
                           :delete-bucket-ok? false
                           :bucket-not-empty? true
                           :delete-error {:status 409 :code "BucketNotEmpty"}
                           :absent-after-delete? false})
            res (checker/check chk nil (h/history (conj storm-ops bne)) {})]
        (is (false? (:valid? res)))
        (is (= :delete-bucket-not-empty (:type (first (:errors res))))))
      ;; Bug #15 / #18 failure: blocked_delete_generation_conflict in server logs
      (let [gen-conflict (assoc-in clean-verify [:value :node-logs "n2"]
                                   "WARN blocked_delete_generation_conflict on bucket jepsen-delete-storm")
            res (checker/check chk nil (h/history (conj storm-ops gen-conflict)) {})]
        (is (false? (:valid? res)))
        (is (= :delete-recovery-log-anomaly (:type (first (:errors res))))))
      ;; Bug #18 failure: DeleteRecoveryLegacyAmbiguous in server logs
      (let [legacy-amb (assoc-in clean-verify [:value :node-logs "n1"]
                                 "ERROR DeleteRecoveryLegacyAmbiguous while reconciling storm-k-1")
            res (checker/check chk nil (h/history (conj storm-ops legacy-amb)) {})]
        (is (false? (:valid? res)))
        (is (= :delete-recovery-log-anomaly (:type (first (:errors res))))))
      ;; Bucket resurrection on a peer node
      (let [peer-ghost (assoc-in clean-verify [:value :cross-node-absent?] false)
            res (checker/check chk nil (h/history (conj storm-ops peer-ghost)) {})]
        (is (false? (:valid? res)))
        (is (= :bucket-resurrected-on-peer-node (:type (first (:errors res))))))
      ;; Workload is registered in explicitly-configured-workloads and constructible
      (is (contains? workloads/explicitly-configured-workloads :partition-delete-storm))
      (is (some? (:checker (expansion/partition-delete-storm-workload {:bucket "b"})))))))

(deftest post-hot-reload-scanner-leader-rebind-regression-bug-19
  (testing "expansion-transition-class distinguishes Local -> DistErasure from multi-pool expansion"
    (is (= :local-to-dist-erasure (expansion/expansion-transition-class ["n1"] ["n1" "n2"])))
    (is (= :local-to-dist-erasure (expansion/expansion-transition-class ["n1"] ["n1" "n2" "n3"])))
    (is (= :multi-pool-expansion (expansion/expansion-transition-class ["n1" "n2" "n3" "n4"] (mapv #(str "n" %) (range 1 13))))))

  (testing "evaluate-scanner-leader-rebind passes clean Local->DistErasure and multi-pool transitions and catches Bug #19"
    (let [local->dist-ok
          (expansion/evaluate-scanner-leader-rebind
           {:before-nodes ["n1"]
            :after-nodes ["n1" "n2" "n3"]
            :before-generation 0
            :after-generation 1
            :scanner-statuses {"n1" {:status 200 :body "{\"leader\":\"n1:9000\",\"active\":true}"}
                               "n2" {:status 200 :body "{\"leader\":\"n1:9000\",\"active\":true}"}
                               "n3" {:status 200 :body "{\"leader\":\"n1:9000\",\"active\":true}"}}
            :node-logs {"n1" "INFO scanner leader rebound to distributed lock pool\n"
                        "n2" "INFO scanner follower synced\n"
                        "n3" "INFO scanner follower synced\n"}
            :require-leader-field? true})
          multi-pool-ok
          (expansion/evaluate-scanner-leader-rebind
           {:before-nodes ["n1" "n2" "n3" "n4"]
            :after-nodes ["n1" "n2" "n3" "n4" "n5" "n6" "n7" "n8"]
            :before-generation 1
            :after-generation 2
            :scanner-statuses (into {} (for [i (range 1 9)]
                                         [(str "n" i) {:status 200 :body "{\"leader\":\"n5:9000\",\"active\":true}"}]))
            :node-logs (into {} (for [i (range 1 9)] [(str "n" i) "INFO scanner cycle ok\n"]))
            :require-leader-field? true})
          no-lock-clients
          (expansion/evaluate-scanner-leader-rebind
           {:before-nodes ["n1"]
            :after-nodes ["n1" "n2"]
            :before-generation 0
            :after-generation 1
            :scanner-statuses {"n1" {:status 200 :body "{\"leader\":\"n1:9000\"}"}
                               "n2" {:status 200 :body "{\"leader\":\"n1:9000\"}"}}
            :node-logs {"n1" "ERROR scanner: failed to acquire leader lock: No lock clients available\n"
                        "n2" "INFO ready\n"}})
          stale-leader
          (expansion/evaluate-scanner-leader-rebind
           {:before-nodes ["n1"]
            :after-nodes ["n1" "n2"]
            :before-generation 0
            :after-generation 1
            :scanner-statuses {"n1" {:status 200 :body "{\"leader\":\"local-stale-node\"}"}
                               "n2" {:status 200 :body "{\"leader\":\"local-stale-node\"}"}}
            :node-logs {"n1" "" "n2" ""}})
          split-leader
          (expansion/evaluate-scanner-leader-rebind
           {:before-nodes ["n1" "n2"]
            :after-nodes ["n1" "n2" "n3" "n4"]
            :before-generation 1
            :after-generation 2
            :scanner-statuses {"n1" {:status 200 :body "{\"leader\":\"n1:9000\"}"}
                               "n2" {:status 200 :body "{\"leader\":\"n1:9000\"}"}
                               "n3" {:status 200 :body "{\"leader\":\"n3:9000\"}"}
                               "n4" {:status 200 :body "{\"leader\":\"n3:9000\"}"}}
            :node-logs {"n1" "" "n2" "" "n3" "" "n4" ""}})]
      (is (true? (:valid? local->dist-ok)))
      (is (= :local-to-dist-erasure (:transition-class local->dist-ok)))
      (is (= "n1:9000" (:leader local->dist-ok)))
      (is (true? (:valid? multi-pool-ok)))
      (is (= :multi-pool-expansion (:transition-class multi-pool-ok)))
      (is (false? (:valid? no-lock-clients)))
      (is (= :scanner-no-lock-clients-available (:type (first (:errors no-lock-clients)))))
      (is (false? (:valid? stale-leader)))
      (is (= :scanner-leader-not-rebound (:type (first (:errors stale-leader)))))
      (is (false? (:valid? split-leader)))
      (is (= :scanner-leader-disagreement (:type (first (:errors split-leader)))))))

  (testing "scanner-leader-rebind-checker and expansion-checker reject Bug #19 failures"
    (let [chk (expansion/scanner-leader-rebind-checker)
          ok-ev {:before-nodes ["n1"] :after-nodes ["n1" "n2"]
                 :before-generation 0 :after-generation 1
                 :scanner-statuses {"n1" {:status 200 :body "{\"leader\":\"n1:9000\"}"}
                                    "n2" {:status 200 :body "{\"leader\":\"n1:9000\"}"}}
                 :node-logs {"n1" "INFO ok" "n2" "INFO ok"}}
          bad-ev (assoc-in ok-ev [:node-logs "n2"] "WARN scanner lock error: No lock clients available")]
      (is (= :unknown (:valid? (checker/check chk nil [] {}))))
      (is (true? (:valid? (checker/check chk nil [{:f :verify-scanner-rebind :type :ok :value ok-ev}] {}))))
      (is (false? (:valid? (checker/check chk nil [{:f :verify-scanner-rebind :type :ok :value bad-ev}] {}))))
      ;; expansion-checker also fails closed when :expand carries a failing :scanner-rebind report
      (let [exp-chk (expansion/expansion-checker)
            bad-rebind (expansion/evaluate-scanner-leader-rebind bad-ev)
            hist [{:f :expand :type :invoke :time 10 :process 0}
                  {:f :expand :type :ok :time 30 :process 0
                   :value {:objects {:n1 {}} :cutover {:start 18 :end 22} :scanner-rebind bad-rebind}}
                  {:f :expansion-canary :type :invoke :time 16 :process 1}
                  {:f :expansion-canary :type :ok :time 24 :process 1 :value {:target-node "n2" :role :retained}}
                  {:f :verify-expansion-restart :type :ok :time 40 :process 0 :value {:objects {:n1 {}}}}
                  {:f :verify-rebalance :type :ok :time 45 :process 0 :value {:objects {:n1 {}}}}
                  {:f :retire :type :ok :time 50 :process 0 :value {:objects {:n2 {}}}}]
            res (checker/check exp-chk {:expansion-mode :hot :expansion-scenario :append} hist {})]
        (is (false? (:valid? res)))
        (is (some #(= :scanner-leader-rebind-failed (:type %)) (:errors res)))))))

(deftest http1-expect-100-continue-keepalive-checker-bug-20
  (testing "expect-continue-client-anomaly? detects HTTP 417 and keep-alive framing transport exceptions"
    (is (true? (s3/expect-continue-client-anomaly? {:status 417 :code "ExpectationFailed" :message "Expectation Failed"})))
    (is (true? (s3/expect-continue-client-anomaly? (RuntimeException. "org.apache.http.NoHttpResponseException: target server failed to respond"))))
    (is (true? (s3/expect-continue-client-anomaly? (RuntimeException. "ProtocolException: invalid HTTP/1.1 framing after 100-continue"))))
    (is (false? (s3/expect-continue-client-anomaly? {:status 404 :code "NoSuchKey" :message "Not found"}))))

  (testing "expect-100-continue-checker passes clean keep-alive probe and fails closed on Bug #20 anomalies"
    (let [chk (expansion/expect-100-continue-checker)
          sha (s3/sha256-hex "hello-100-continue")
          clean-probe {:endpoint "http://n1:9000"
                       :node "n1"
                       :reused-connection? true
                       :steps [{:step :zero-byte-put :status 200 :interim-statuses [100] :server-closed? false}
                               {:step :nonempty-put :status 200 :interim-statuses [100] :post-body-interim-statuses [] :server-closed? false}
                               {:step :get-nonempty :status 200 :interim-statuses [] :expected-length 18 :actual-length 18
                                :expected-sha256 sha :actual-sha256 sha :server-closed? false}
                               {:step :get-zero-byte :status 200 :interim-statuses [] :actual-length 0 :server-closed? true}]}
          stray-100 (assoc-in clean-probe [:steps 2 :interim-statuses] [100])
          dup-100 (assoc-in clean-probe [:steps 0 :interim-statuses] [100 100])
          timeout-100 (assoc-in clean-probe [:steps 1] {:step :nonempty-put :expect-timeout? true :missing-100-continue? true})
          truncated (assoc-in clean-probe [:steps 2 :actual-length] 0)]
      (is (= :unknown (:valid? (checker/check chk nil [] {}))))
      (is (true? (:valid? (checker/check chk nil [{:f :expect-100-continue-probe :type :ok :value clean-probe}] {}))))
      (is (= :keepalive-framing-desync
             (-> (checker/check chk nil [{:f :expect-100-continue-probe :type :ok :value stray-100}] {}) :errors first :type)))
      (is (= :duplicate-100-continue
             (-> (checker/check chk nil [{:f :expect-100-continue-probe :type :ok :value dup-100}] {}) :errors first :type)))
      (is (= :missing-100-continue-on-nonempty-put
             (-> (checker/check chk nil [{:f :expect-100-continue-probe :type :ok :value timeout-100}] {}) :errors first :type)))
      (is (= :nonempty-payload-mismatch
             (-> (checker/check chk nil [{:f :expect-100-continue-probe :type :ok :value truncated}] {}) :errors first :type)))
      (is (contains? workloads/explicitly-configured-workloads :http1-expect-continue))
      (is (some? (:checker (expansion/http1-expect-continue-workload {:bucket "b"})))))))

(deftest movement-gate-starvation-regression-bug-21
  (testing "pool-leader-nodes identifies pool_first_endpoint_is_local leaders across single-pool, multi-pool, and heterogeneous 3-pool clusters"
    (is (= ["n1"] (expansion/pool-leader-nodes {:topology :3x2 :nodes ["n1" "n2" "n3"]})))
    (is (= ["n1" "n5"] (expansion/pool-leader-nodes {:topology :4x4 :pools 2 :nodes (mapv #(str "n" %) (range 1 9))})))
    (is (= ["n1" "n2"] (expansion/pool-leader-nodes {:topology :1x4 :expansion-scenario :shape-1x4-2x2 :nodes ["n1" "n2" "n3"]})))
    (is (= ["n1" "n5" "n13"]
           (expansion/pool-leader-nodes {:topology :4x4
                                         :expansion-scenario :heterogeneous-3pool-4x4-8x8-12x4
                                         :nodes (mapv #(str "n" %) (range 1 25))})))
    (is (= ["a1" "b1"] (expansion/pool-leader-nodes {:topology :dual-3x2 :nodes ["a1" "a2" "a3" "b1" "b2" "b3"]})))
    (is (= [] (expansion/pool-leader-nodes nil))))

  (testing "service-unavailable-error? recognizes HTTP 503 ServiceUnavailable across maps, vectors, and Throwables"
    (is (true? (s3/service-unavailable-error? {:status 503 :code "ServiceUnavailable" :message "Service Unavailable"})))
    (is (true? (expansion/service-unavailable-error? [:indeterminate 503 "ServiceUnavailable" "503"])))
    (is (true? (expansion/service-unavailable-error? (RuntimeException. "HTTP 503 ServiceUnavailable"))))
    (is (false? (s3/service-unavailable-error? {:status 409 :code "BucketNotEmpty" :message "not empty"})))
    (is (false? (expansion/service-unavailable-error? nil))))

  (testing "analyze-movement-gate-starvation-logs detects Bug #21 markers with zero false positives on benign logs"
    (let [clean (expansion/analyze-movement-gate-starvation-logs
                 {"n1" (str "INFO server ready\n"
                            "DEBUG try_refresh_pool_status_meta skipped: gate busy\n"
                            "INFO acquired scanner_publication_lease ttl=60s\n"
                            "INFO ScannerActivity RPC succeeded elapsed=3ms\n"
                            "INFO DeleteBucket bucket=jepsen-503 status=204 duration=12ms\n")
                  "n2" "WARN delete_bucket failed: BucketNotEmpty on bucket jepsen-storm\n"}
                 {:pool-leaders ["n1"]})
          persist-timeout (expansion/analyze-movement-gate-starvation-logs
                           {"n1" "ERROR rustfs::scanner: usage_persist_task_timed_out after 60s\n"
                            "n2" "INFO ready\n"}
                           {:pool-leaders ["n1"]})
          correlated (expansion/analyze-movement-gate-starvation-logs
                      {"n1" "WARN DeleteBucket bucket=jepsen-storm returned HTTP 503 ServiceUnavailable after 54.2s\n"
                       "n2" "ERROR grpc peer rpc ScannerActivity to n1:9000 timed out (DeadlineExceeded)\n"}
                      {:pool-leaders ["n1" "n5"]})
          explicit-gate (expansion/analyze-movement-gate-starvation-logs
                         {"n1" "WARN refresh_pool_status_meta blocked on data_movement_operation_gate write_owned\n"}
                         {:pool-leaders ["n1"]})
          isolated-rpc (expansion/analyze-movement-gate-starvation-logs
                        {"n2" "WARN ScannerActivity RPC timed out against isolated peer n3:9000\n"}
                        {:pool-leaders ["n1"]})]
      (is (true? (:clean? clean)))
      (is (zero? (:anomaly-count clean)))
      (is (false? (:correlated-starvation? clean)))

      (is (false? (:clean? persist-timeout)))
      (is (= 1 (count (get-in persist-timeout [:by-kind :usage-persist-task-timed-out]))))
      (is (= ["n1"] (:affected-pool-leaders persist-timeout)))
      (is (true? (:pool-leader? (first (:anomalies persist-timeout)))))

      (is (false? (:clean? correlated)))
      (is (true? (:correlated-starvation? correlated)))
      (is (true? (:pool-leader-correlated? correlated)))
      (is (= ["n1"] (:affected-pool-leaders correlated)))
      (is (= 1 (count (get-in correlated [:by-kind :scanner-activity-rpc-timeout]))))
      (is (= 1 (count (get-in correlated [:by-kind :delete-bucket-service-unavailable]))))

      (is (false? (:clean? explicit-gate)))
      (is (= 1 (count (get-in explicit-gate [:by-kind :movement-gate-starvation]))))

      (is (false? (:clean? isolated-rpc)))
      (is (false? (:correlated-starvation? isolated-rpc)))))

  (testing "movement-gate-starvation-checker is anti-vacuous, fails closed on Bug #21 regressions, and avoids partition false positives"
    (let [chk (expansion/movement-gate-starvation-checker)
          strict-chk (expansion/movement-gate-starvation-checker {:strict-scanner-rpc-timeout? true})
          test-map {:topology :4x4 :pools 2 :nodes (mapv #(str "n" %) (range 1 9))}
          clean-op {:f :verify-movement-gate-starvation :type :ok
                    :value {:node-logs {"n1" "DEBUG try_refresh_pool_status_meta ok\n"
                                        "n5" "INFO ScannerActivity completed in 2ms\n"}
                            :cleanliness {:bucket "b" :delete-bucket-ok? true
                                          :service-unavailable? false :delete-bucket-duration-ms 18}
                            :delete-bucket-node "n1"}}
          persist-timeout-op (assoc-in clean-op [:value :node-logs "n1"]
                                       "ERROR usage_persist_task_timed_out while scanner_publication_lease active\n")
          correlated-cleanliness-op
          {:f :verify-movement-gate-starvation :type :ok
           :value {:node-logs {"n1" "INFO decommission watchdog tick\n"
                               "n2" "WARN peer rpc ScannerActivity to n1:9000 timed out after 30s\n"}
                   :cleanliness {:bucket "b"
                                 :delete-bucket-ok? false
                                 :bucket-not-empty? false
                                 :service-unavailable? true
                                 :delete-bucket-duration-ms 54200
                                 :delete-error {:class :indeterminate :status 503 :code "ServiceUnavailable" :message "503"}}
                   :delete-bucket-node "n1"}}
          correlated-slow-ok-op
          {:f :verify-movement-gate-starvation :type :ok
           :value {:node-logs {"n2" "ERROR ScannerActivity rpc DeadlineExceeded\n"}
                   :cleanliness {:bucket "b" :delete-bucket-ok? true :delete-bucket-duration-ms 54000}
                   :delete-bucket-node "n1"}}
          standalone-503-op
          {:f :verify-movement-gate-starvation :type :ok
           :value {:node-logs {"n1" "INFO ok\n"}
                   :cleanliness {:bucket "b"
                                 :delete-bucket-ok? false
                                 :service-unavailable? true
                                 :delete-bucket-duration-ms 54050
                                 :delete-error {:status 503 :code "ServiceUnavailable"}}
                   :delete-bucket-node "n1"}}
          full-bug21-op
          {:f :verify-movement-gate-starvation :type :ok
           :value {:node-logs {"n1" "ERROR usage_persist_task_timed_out after 60s\n"
                               "n2" "ERROR ScannerActivity RPC timed out\n"}
                   :cleanliness {:bucket "b" :delete-bucket-ok? false :service-unavailable? true
                                 :delete-bucket-duration-ms 54100
                                 :delete-error {:status 503 :code "ServiceUnavailable"}}
                   :delete-bucket-node "n1"}}
          isolated-partition-rpc-op
          {:f :verify-movement-gate-starvation :type :ok
           :value {:node-logs {"n2" "WARN ScannerActivity RPC timed out to partitioned peer n6:9000\n"}
                   :cleanliness {:bucket "b" :delete-bucket-ok? true :service-unavailable? false :delete-bucket-duration-ms 25}
                   :delete-bucket-node "n1"}}
          history-correlated
          [{:f :delete-bucket :type :invoke :process 1 :time 1000000000 :value {:node "n1" :bucket "b"}}
           {:f :delete-bucket :type :fail :process 1 :time 55100000000
            :value {:node "n1" :bucket "b"}
            :error [:indeterminate 503 "ServiceUnavailable" "Service Unavailable"]}
           {:f :verify-movement-gate-starvation :type :ok :process 0 :time 56000000000
            :value {:node-logs {"n2" "ERROR ScannerActivity RPC timed out\n"}}}]]
      ;; Anti-vacuous
      (is (= :unknown (:valid? (checker/check chk test-map [] {}))))
      ;; Clean pass
      (let [res (checker/check chk test-map [clean-op] {})]
        (is (true? (:valid? res)))
        (is (= ["n1" "n5"] (:pool-leaders res))))
      ;; usage_persist_task_timed_out fails closed
      (let [res (checker/check chk test-map [persist-timeout-op] {})]
        (is (false? (:valid? res)))
        (is (= :usage-persist-task-timed-out (-> res :errors first :type))))
      ;; ScannerActivity RPC timeout correlated with pool-leader DeleteBucket 503 fails closed
      (let [res (checker/check chk test-map [correlated-cleanliness-op] {})]
        (is (false? (:valid? res)))
        (is (true? (:correlated-starvation? res)))
        (is (= :movement-gate-correlated-starvation (-> res :errors first :type)))
        (is (true? (-> res :errors first :pool-leader-implicated?))))
      ;; ScannerActivity RPC timeout correlated with 54s DeleteBucket stall fails closed even if DeleteBucket eventually returned 204
      (let [res (checker/check chk test-map [correlated-slow-ok-op] {})]
        (is (false? (:valid? res)))
        (is (true? (:correlated-starvation? res)))
        (is (= :movement-gate-correlated-starvation (-> res :errors first :type))))
      ;; Standalone pool-leader DeleteBucket 503 fails closed
      (let [res (checker/check chk test-map [standalone-503-op] {})]
        (is (false? (:valid? res)))
        (is (= :delete-bucket-service-unavailable-stall (-> res :errors first :type))))
      ;; Full Bug #21 signature emits both usage_persist_task_timed_out and correlated starvation
      (let [res (checker/check chk test-map [full-bug21-op] {})
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :usage-persist-task-timed-out))
        (is (contains? types :movement-gate-correlated-starvation)))
      ;; Cross-history correlation between :delete-bucket 503 op and ScannerActivity timeout logs
      (let [res (checker/check chk test-map history-correlated {})]
        (is (false? (:valid? res)))
        (is (true? (:correlated-starvation? res)))
        (is (= :movement-gate-correlated-starvation (-> res :errors first :type))))
      ;; Isolated ScannerActivity RPC timeout during partition nemesis with clean DeleteBucket does NOT false-fail by default,
      ;; while strict mode catches it explicitly.
      (let [res (checker/check chk test-map [isolated-partition-rpc-op] {})
            strict-res (checker/check strict-chk test-map [isolated-partition-rpc-op] {})]
        (is (true? (:valid? res)))
        (is (= 1 (:uncorrelated-scanner-activity-timeouts res)))
        (is (false? (:valid? strict-res)))
        (is (= :scanner-activity-rpc-timeout (-> strict-res :errors first :type))))))

  (testing "Bug #21 is wired into partition-delete-storm-checker and expansion-checker"
    (let [storm-chk (expansion/partition-delete-storm-checker)
          storm-test {:topology :4x4 :pools 2 :nodes (mapv #(str "n" %) (range 1 9))}
          storm-ops [{:index 0 :time 1 :process 0 :type :invoke :f :storm-overwrite :value {:key "storm-k-1"}}
                     {:index 1 :time 2 :process 0 :type :ok     :f :storm-overwrite :value {:key "storm-k-1" :sha256 "s1"}}
                     {:index 2 :time 3 :process 0 :type :invoke :f :storm-delete :value {:key "storm-k-1"}}
                     {:index 3 :time 4 :process 0 :type :ok     :f :storm-delete :value {:key "storm-k-1"}}]
          clean-verify {:index 4 :time 5 :process 0 :type :ok :f :storm-delete-bucket-verify
                        :value {:cleanliness {:bucket "jepsen-delete-storm"
                                              :remaining-objects 0
                                              :remaining-versions 0
                                              :delete-bucket-ok? true
                                              :bucket-not-empty? false
                                              :service-unavailable? false
                                              :delete-bucket-duration-ms 22
                                              :absent-after-delete? true}
                                :delete-bucket-node "n1"
                                :cross-node-absent? true
                                :node-logs {"n1" "INFO clean\n" "n5" "INFO clean\n"}}}
          ;; Bug #21 usage_persist_task_timed_out fails partition-delete-storm-checker
          persist-fail (assoc-in clean-verify [:value :node-logs "n1"]
                                 "ERROR usage_persist_task_timed_out on pool leader n1\n")
          ;; Bug #21 correlated ScannerActivity RPC timeout + DeleteBucket 503 stall fails partition-delete-storm-checker
          correlated-503 (-> clean-verify
                             (assoc-in [:value :cleanliness]
                                       {:bucket "jepsen-delete-storm"
                                        :remaining-objects 0
                                        :remaining-versions 0
                                        :delete-bucket-ok? false
                                        :bucket-not-empty? false
                                        :service-unavailable? true
                                        :delete-bucket-duration-ms 54300
                                        :delete-error {:class :indeterminate :status 503 :code "ServiceUnavailable"}
                                        :absent-after-delete? false})
                             (assoc-in [:value :node-logs "n2"]
                                       "ERROR ScannerActivity RPC timed out to n1:9000\n"))
          ;; Partition-only ScannerActivity RPC timeout with clean fast DeleteBucket passes cleanly
          partition-rpc-only (assoc-in clean-verify [:value :node-logs "n2"]
                                       "WARN ScannerActivity RPC timed out while n6 partitioned\n")]
      (is (true? (:valid? (checker/check storm-chk storm-test (h/history (conj storm-ops clean-verify)) {}))))
      (is (true? (:valid? (checker/check storm-chk storm-test (h/history (conj storm-ops partition-rpc-only)) {}))))
      (let [res (checker/check storm-chk storm-test (h/history (conj storm-ops persist-fail)) {})]
        (is (false? (:valid? res)))
        (is (some #(= :usage-persist-task-timed-out (:type %)) (:errors res))))
      (let [res (checker/check storm-chk storm-test (h/history (conj storm-ops correlated-503)) {})]
        (is (false? (:valid? res)))
        (is (some #(= :movement-gate-correlated-starvation (:type %)) (:errors res)))))

    (let [exp-chk (expansion/expansion-checker)
          exp-test {:expansion-mode :hot :expansion-scenario :append :topology :4x4
                    :nodes (mapv #(str "n" %) (range 1 9))}
          clean-starv (expansion/evaluate-movement-gate-starvation
                       {:node-logs {"n1" "DEBUG try_refresh_pool_status_meta ok\n" "n5" "INFO ok\n"}
                        :pool-leaders ["n1" "n5"]})
          bad-starv (expansion/evaluate-movement-gate-starvation
                     {:node-logs {"n1" "ERROR usage_persist_task_timed_out after 60s\n"
                                  "n2" "WARN ScannerActivity RPC timed out\n"}
                      :pool-leaders ["n1" "n5"]})
          base-hist [{:f :verify-expansion-quorum :type :ok :time 5 :process 0
                      :value {:quorum (expansion/node-loss-expectation (expansion/profiles :4x4))}}
                     {:f :expand :type :invoke :time 10 :process 0}
                     {:f :expand :type :ok :time 30 :process 0
                      :value {:objects {:n1 {}} :cutover {:start 18 :end 22}
                              :movement-gate-starvation clean-starv}}
                     {:f :expansion-canary :type :invoke :time 16 :process 1}
                     {:f :expansion-canary :type :ok :time 24 :process 1 :value {:target-node "n2" :role :retained}}
                     {:f :verify-expansion-restart :type :ok :time 40 :process 0 :value {:objects {:n1 {}}}}
                     {:f :verify-rebalance :type :ok :time 45 :process 0 :value {:objects {:n1 {}}}}
                     {:f :retire :type :ok :time 50 :process 0
                      :value {:objects {:n2 {}} :movement-gate-starvation clean-starv}}]
          bad-expand-hist (assoc-in base-hist [2 :value :movement-gate-starvation] bad-starv)
          bad-retire-hist (assoc-in base-hist [7 :value :movement-gate-starvation] bad-starv)
          bad-retire-raw-logs-hist (-> base-hist
                                       (update-in [7 :value] dissoc :movement-gate-starvation)
                                       (assoc-in [7 :value :node-logs]
                                                 {"n5" "ERROR usage_persist_task_timed_out during decommission\n"}))
          bad-stage1-hist (assoc-in base-hist [2 :value :stage-reloads]
                                    [{:movement-gate-starvation bad-starv}
                                     {:movement-gate-starvation clean-starv}])]
      (is (true? (:valid? (checker/check exp-chk exp-test base-hist {}))))
      (doseq [h-bad [bad-expand-hist bad-retire-hist bad-retire-raw-logs-hist bad-stage1-hist]]
        (let [res (checker/check exp-chk exp-test h-bad {})]
          (is (false? (:valid? res)))
          (is (some #(= :movement-gate-starvation-detected (:type %)) (:errors res))))))))

(deftest delete-recovery-status-and-log-invariants-bug-22
  (testing "parse-delete-recovery-status normalizes top-level, nested metrics, camelCase, list/map pending_keys, and HTTP responses"
    (let [nested-clean (expansion/parse-delete-recovery-status
                        {:status 200
                         :body "{\"enabled\":true,\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0,\"missing_quorum_waiters\":0,\"dropped_bucket_not_found\":3}}"})
          metrics-dirty (expansion/parse-delete-recovery-status
                         {:status 200
                          :body "{\"metrics\":{\"delete_recovery_status\":{\"pending_keys\":[\"storm-bkt/k-0\",\"storm-bkt/k-1\"],\"failed\":4,\"missing_quorum_waiters\":1,\"outdated_xl_meta\":2,\"blocked_delete_generation_conflict\":1}}}"})
          camel-clean (expansion/parse-delete-recovery-status
                       {"deleteRecoveryStatus" {"pendingKeys" [] "failed" 0 "droppedBucketNotFound" 2}})
          direct-map (expansion/parse-delete-recovery-status
                      {:pending-keys [{:bucket "retired-bkt" :key "k-1"}] :failed 1})
          no-block (expansion/parse-delete-recovery-status {:status 200 :body "{\"enabled\":true,\"metrics\":{}}"})
          http-503 (expansion/parse-delete-recovery-status {:status 503 :body "ServiceUnavailable"})]
      (is (= 0 (:pending-keys nested-clean)))
      (is (= 0 (:failed nested-clean)))
      (is (= 0 (:missing-quorum-waiters nested-clean)))
      (is (= 3 (:dropped-bucket-not-found nested-clean)))
      (is (= 2 (:pending-keys metrics-dirty)))
      (is (= 4 (:failed metrics-dirty)))
      (is (= 1 (:missing-quorum-waiters metrics-dirty)))
      (is (= 2 (:outdated-xl-meta metrics-dirty)))
      (is (= 1 (:generation-conflicts metrics-dirty)))
      (is (= #{"storm-bkt"} (:pending-buckets metrics-dirty)))
      (is (= 0 (:pending-keys camel-clean)))
      (is (= 0 (:failed camel-clean)))
      (is (= 1 (:pending-keys direct-map)))
      (is (= #{"retired-bkt"} (:pending-buckets direct-map)))
      (is (nil? no-block))
      (is (nil? http-503))))

  (testing "parse-delete-recovery-status-log-line extracts tracing key=value and JSON counters without false positives"
    (is (= {:pending-keys 0 :failed 0 :missing-quorum-waiters 0}
           (expansion/parse-delete-recovery-status-log-line
            "INFO rustfs::delete_recovery: delete_recovery_status pending_keys=0 failed=0 missing_quorum_waiters=0")))
    (is (= {:pending-keys 3 :failed 5 :bucket "jepsen-bug22-delete-storm"}
           (expansion/parse-delete-recovery-status-log-line
            "WARN delete_recovery_runtime: delete_recovery_status bucket=\"jepsen-bug22-delete-storm\" pending_keys=3 failed=5")))
    (is (= {:pending-keys 2 :failed 1 :bucket "storm-bkt"}
           (expansion/parse-delete-recovery-status-log-line
            "{\"msg\":\"delete_recovery_status\",\"bucket\":\"storm-bkt\",\"pending_keys\":2,\"failed\":1}")))
    (is (nil? (expansion/parse-delete-recovery-status-log-line
               "INFO delete_recovery_runtime: dropping stale hint for deleted bucket storm-bkt on BucketNotFound")))
    (is (nil? (expansion/parse-delete-recovery-status-log-line "INFO server ready"))))

  (testing "analyze-delete-recovery-runtime-logs passes benign post-fix logs and detects Bug #22A/B/C/D regressions"
    (let [benign-logs
          {"n1" (str "INFO server ready\n"
                     "DEBUG delete_recovery_runtime: peer n3 partitioned (MissingQuorum), awaiting peer return\n"
                     "INFO delete_recovery_status pending_keys=2 failed=0\n"
                     "INFO delete_recovery_runtime: peer n3:9000 returned, waking MissingQuorum waiters immediately\n"
                     "DEBUG delete_recovery_runtime: AdoptCommit selected per-copy matching receipt authority cleanly\n"
                     "INFO delete_recovery_runtime: classified witness-only null generation conflict cleanly\n"
                     "INFO DeleteBucket bucket=jepsen-bug22-delete-storm settled orphan_directory and stale xl.meta non-destructively (status=204 duration=19ms)\n"
                     "INFO delete_recovery_runtime: dropping stale hint for deleted bucket jepsen-bug22-delete-storm on BucketNotFound\n"
                     "DEBUG delete_recovery_runtime: BucketNotFound for retired bucket pool0-bkt; hint discarded cleanly\n"
                     "INFO delete_recovery_status pending_keys=0 failed=0 missing_quorum_waiters=0\n")
           "n2" "INFO delete_recovery_status pending_keys=0 failed=0\n"}
          clean (expansion/analyze-delete-recovery-runtime-logs
                 benign-logs {:deleted-buckets ["jepsen-bug22-delete-storm"]})
          ;; Bug #22A: stale hint spin on BucketNotFound + zombie failed > 0 + leaked pending_keys
          bug22a (expansion/analyze-delete-recovery-runtime-logs
                  {"n1" (str "WARN delete_recovery_runtime: BucketNotFound on deleted bucket jepsen-bug22-delete-storm, retrying hint\n"
                             "ERROR delete_recovery_status bucket=jepsen-bug22-delete-storm pending_keys=4 failed=12\n")}
                  {:deleted-buckets ["jepsen-bug22-delete-storm"]})
          ;; Bug #22B: MissingQuorum 30s backoff stall and post-heal persistence
          bug22b-backoff (expansion/analyze-delete-recovery-runtime-logs
                          {"n1" "WARN delete_recovery_runtime: MissingQuorum waiter sleeping for 30s backoff\n"})
          bug22b-post-heal (expansion/analyze-delete-recovery-runtime-logs
                            {"n2" "WARN delete_recovery_runtime: MissingQuorum still blocking recovery on peer n3\n"}
                            {:post-heal? true})
          ;; Bug #22C: 409 BucketNotEmpty + unsettled orphan_directory / stale xl.meta
          bug22c (expansion/analyze-delete-recovery-runtime-logs
                  {"n1" (str "ERROR DeleteBucket bucket=jepsen-bug22-delete-storm failed with 409 BucketNotEmpty: orphan_directory remained\n"
                             "WARN delete_bucket blocked by stale xl.meta in bucket jepsen-bug22-delete-storm\n")})
          ;; Bug #22D: AdoptCommit OutdatedXLMeta loop + unclassified witness-only null generation conflict
          bug22d (expansion/analyze-delete-recovery-runtime-logs
                  {"n1" (str "ERROR delete_recovery_runtime: AdoptCommit looping on OutdatedXLMeta for key bug22-k-1\n"
                             "ERROR delete_recovery_runtime: unclassified witness-only null generation conflict failed AdoptCommit\n")})]
      (is (true? (:clean? clean)))
      (is (zero? (:anomaly-count clean)))
      (is (= 1 (:transient-partition-missing-quorum-count clean)))

      (is (false? (:clean? bug22a)))
      (is (= 1 (count (get-in bug22a [:by-kind :stale-bucket-hint-spin]))))
      (is (= 1 (count (get-in bug22a [:by-kind :delete-recovery-status-zombie-failed]))))
      (is (= 1 (count (get-in bug22a [:by-kind :delete-recovery-status-leaked-pending-keys]))))

      (is (false? (:clean? bug22b-backoff)))
      (is (= 1 (count (get-in bug22b-backoff [:by-kind :missing-quorum-backoff-stall]))))

      (is (false? (:clean? bug22b-post-heal)))
      (is (= 1 (count (get-in bug22b-post-heal [:by-kind :post-heal-missing-quorum]))))

      (is (false? (:clean? bug22c)))
      (is (= 1 (count (get-in bug22c [:by-kind :bucket-not-empty]))))
      (is (= 2 (count (get-in bug22c [:by-kind :unsettled-orphan-directory-or-stale-xlmeta]))))

      (is (false? (:clean? bug22d)))
      (is (= 2 (count (get-in bug22d [:by-kind :adopt-commit-outdated-xlmeta-loop]))))
      (is (= 1 (count (get-in bug22d [:by-kind :witness-null-generation-conflict]))))))

  (testing "evaluate-delete-recovery-convergence and delete-recovery-convergence-checker enforce Bug #22A/B/C/D invariants"
    (let [chk (expansion/delete-recovery-convergence-checker)
          clean-evidence
          {:bucket "jepsen-bug22-delete-storm"
           :deleted-buckets ["jepsen-bug22-delete-storm"]
           :cleanliness {:bucket "jepsen-bug22-delete-storm"
                         :purged-objects 0
                         :remaining-objects 0
                         :remaining-versions 0
                         :delete-bucket-ok? true
                         :bucket-not-empty? false
                         :service-unavailable? false
                         :delete-bucket-duration-ms 42
                         :absent-after-delete? true}
           :post-heal-convergence-ms 55
           :cross-node-absent? true
           :control-object-intact? true
           :delete-recovery-statuses
           {"n1" [{:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":1,\"failed\":0}}"}
                  {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0,\"dropped_bucket_not_found\":2}}"}]
            "n2" {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0}}"}
            "n3" {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0}}"}}
           :node-logs {"n1" "INFO delete_recovery_runtime: dropping stale hint for deleted bucket jepsen-bug22-delete-storm on BucketNotFound\n"
                       "n2" "INFO delete_recovery_runtime: peer n3 reconnected, waking MissingQuorum waiters\n"
                       "n3" "INFO delete_recovery_status pending_keys=0 failed=0\n"}
           :post-heal-node-logs {"n1" "INFO delete_recovery_status pending_keys=0 failed=0\n"
                                 "n2" "INFO DeleteBucket settled orphan_directory non-destructively (status=204)\n"
                                 "n3" "INFO delete_recovery_status pending_keys=0 failed=0\n"}}
          ;; Bug #22A: zombie failed > 0 and leaked pending_keys in delete_recovery_status
          bug22a-status (assoc-in clean-evidence [:delete-recovery-statuses "n2"]
                                  {:status 200
                                   :body "{\"delete_recovery_status\":{\"pending_keys\":[\"jepsen-bug22-delete-storm/bug22-k-0\"],\"failed\":3}}"})
          ;; Bug #22B: 30s MissingQuorum wakeup stall (slow post-heal DeleteBucket >= 15s + waiter stuck)
          bug22b-stall (-> clean-evidence
                           (assoc-in [:cleanliness :delete-bucket-duration-ms] 30400)
                           (assoc :post-heal-convergence-ms 30450)
                           (assoc-in [:delete-recovery-statuses "n1"]
                                     {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0,\"missing_quorum_waiters\":1}}"}))
          ;; Bug #22C: ordinary DeleteBucket returned 409 BucketNotEmpty despite 0 live objects
          bug22c-bne (assoc clean-evidence
                            :cleanliness {:bucket "jepsen-bug22-delete-storm"
                                          :purged-objects 0
                                          :remaining-objects 0
                                          :remaining-versions 0
                                          :delete-bucket-ok? false
                                          :bucket-not-empty? true
                                          :service-unavailable? false
                                          :delete-bucket-duration-ms 35
                                          :delete-error {:status 409 :code "BucketNotEmpty" :message "The bucket you tried to delete is not empty"}
                                          :absent-after-delete? false})
          ;; Bug #22C non-destructive settlement violated (control object lost/corrupted)
          bug22c-destructive (assoc clean-evidence :control-object-intact? false)
          ;; Bug #22D: AdoptCommit OutdatedXLMeta loop + generation conflict in status & logs
          bug22d-adopt (-> clean-evidence
                           (assoc-in [:delete-recovery-statuses "n3"]
                                     {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0,\"outdated_xl_meta\":2,\"blocked_delete_generation_conflict\":1}}"})
                           (assoc-in [:post-heal-node-logs "n3"]
                                     "ERROR delete_recovery_runtime: AdoptCommit failed with OutdatedXLMeta on bug22-k-2\n"))
          ;; Bug #21 HTTP 503 stall should NOT be misclassified as a Bug #22B MissingQuorum wakeup stall
          bug21-503 (assoc clean-evidence
                           :cleanliness {:bucket "jepsen-bug22-delete-storm"
                                         :remaining-objects 0
                                         :remaining-versions 0
                                         :delete-bucket-ok? false
                                         :bucket-not-empty? false
                                         :service-unavailable? true
                                         :delete-bucket-duration-ms 54100
                                         :delete-error {:status 503 :code "ServiceUnavailable"}
                                         :absent-after-delete? false})
          ;; History-level correlation: :stop-partition followed immediately by slow / 409 :delete-bucket
          history-409-and-stall
          [{:process :nemesis :type :info :f :stop-partition :time 1000000000}
           {:process 0 :type :invoke :f :delete-bucket :time 1100000000 :value {:node "n1" :bucket "b"}}
           {:process 0 :type :fail :f :delete-bucket :time 31500000000
            :value {:node "n1" :bucket "b"}
            :error [:definite-fail 409 "BucketNotEmpty" "The bucket you tried to delete is not empty"]}]]
      ;; Anti-vacuous
      (is (= :unknown (:valid? (checker/check chk nil [] {}))))
      ;; Clean pass
      (let [res (checker/check chk nil [{:f :verify-delete-recovery-convergence :type :ok :value clean-evidence}] {})]
        (is (true? (:valid? res)))
        (is (zero? (:zombie-failed-count res)))
        (is (zero? (:leaked-pending-keys-count res)))
        (is (= 42 (:max-post-heal-delete-ms res))))
      ;; Bug #22A fails closed on zombie failed > 0 and leaked pending_keys
      (let [res (expansion/evaluate-delete-recovery-convergence bug22a-status)
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :delete-recovery-status-zombie-failed))
        (is (contains? types :delete-recovery-leaked-pending-keys))
        (is (= 3 (:zombie-failed-count res)))
        (is (= 1 (:leaked-pending-keys-count res))))
      ;; Bug #22B fails closed on 30s wakeup latency & remaining missing_quorum_waiters
      (let [res (expansion/evaluate-delete-recovery-convergence bug22b-stall)
            err (first (filter #(= :delete-recovery-missing-quorum-wakeup-stall (:type %)) (:errors res)))]
        (is (false? (:valid? res)))
        (is (some? err))
        (is (= 30400 (:delete-bucket-duration-ms err)))
        (is (= 1 (:missing-quorum-waiter-count res))))
      ;; Bug #22C fails closed on 409 BucketNotEmpty and flags unsettled receipts when remaining-objects == 0
      (let [res (expansion/evaluate-delete-recovery-convergence bug22c-bne)
            err (first (filter #(= :delete-bucket-not-empty (:type %)) (:errors res)))]
        (is (false? (:valid? res)))
        (is (some? err))
        (is (true? (:unsettled-receipts-suspected? err))))
      ;; Bug #22C non-destructive settlement breach fails closed
      (let [res (expansion/evaluate-delete-recovery-convergence bug22c-destructive)]
        (is (false? (:valid? res)))
        (is (some #(= :destructive-delete-recovery-settlement (:type %)) (:errors res))))
      ;; Bug #22D fails closed on AdoptCommit OutdatedXLMeta loop & witness generation conflict
      (let [res (expansion/evaluate-delete-recovery-convergence bug22d-adopt)
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :adopt-commit-outdated-xlmeta-loop))
        (is (contains? types :witness-null-generation-conflict)))
      ;; Bug #21 HTTP 503 stall fails with :delete-bucket-failed, NOT misattributed as Bug #22B MissingQuorum stall
      (let [res (expansion/evaluate-delete-recovery-convergence bug21-503)
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :delete-bucket-failed))
        (is (not (contains? types :delete-recovery-missing-quorum-wakeup-stall))))
      ;; History-level :delete-bucket detection
      (let [res (checker/check chk nil history-409-and-stall {})
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :delete-bucket-not-empty))
        (is (contains? types :delete-recovery-missing-quorum-wakeup-stall))))))

(deftest partition-heal-delete-bucket-workload-and-checkers-bug-22
  (testing "partition-heal-delete-bucket workload is registered and executes seed -> storm -> minority-partition burst -> immediate heal -> DeleteBucket without sleep"
    (is (contains? workloads/explicitly-configured-workloads :partition-heal-delete-bucket))
    (let [opts {:workload :partition-heal-delete-bucket
                :topology :3x2
                :host-template "n%d"
                :pools 1
                :nodes ["n1" "n2" "n3"]
                :faults #{:partition}
                :time-limit 2
                :rate 10
                :nemesis-interval 1
                :key-count 4
                :bucket "jepsen"}
          built (core/rustfs-test opts)
          complete (fn [_ op]
                     (if (= :nemesis (:process op))
                       (-> op (assoc :completed? true) (update :time + 10000000))
                       (-> op (assoc :type :ok :completed? true) (update :time + 100000000))))
          events (gtest/simulate built gtest/default-context (:generator built) complete)
          invokes (vec (remove :completed? events))
          fs (mapv :f invokes)
          idx-seed (.indexOf fs :storm-seed)
          idx-burst (.indexOf fs :storm-burst-overwrite-delete)
          idx-verify (.indexOf fs :immediate-post-heal-delete-verify)
          pre-burst-starts (filterv #(and (= :start-partition (:f %))
                                          (= :one (:value %)))
                                    (subvec invokes 0 idx-burst))
          between-burst-and-verify (subvec invokes (inc idx-burst) idx-verify)
          between-fs (mapv :f between-burst-and-verify)
          burst-done (first (filter #(and (= :storm-burst-overwrite-delete (:f %)) (= :ok (:type %))) events))
          verify-inv (first (filter #(and (= :immediate-post-heal-delete-verify (:f %)) (= :invoke (:type %))) events))]
      (is (some? (:checker built)))
      (is (not (neg? idx-seed)))
      (is (< idx-seed idx-burst idx-verify))
      (is (some #{:storm-overwrite} (subvec fs (inc idx-seed) idx-burst)))
      (is (some #{:storm-delete} (subvec fs (inc idx-seed) idx-burst)))
      ;; Guaranteed minority (:one) partition before burst overwrite+delete wave
      (is (seq pre-burst-starts))
      ;; Immediate heal (:stop-partition + :wait-cluster-ready) right between burst and DeleteBucket
      (is (= [:stop-partition :wait-cluster-ready] between-fs))
      ;; Zero artificial 5s/30s sleep between burst heal and immediate DeleteBucket verification
      (is (< (- (:time verify-inv) (:time burst-done)) 1000000000))))

  (testing "partition-heal-delete-bucket-checker passes clean immediate post-heal convergence and fails closed on Bug #22A/B/C/D & Bug #21"
    (let [chk (expansion/partition-heal-delete-bucket-checker)
          storm-test {:topology :3x2 :nodes ["n1" "n2" "n3"]}
          base-ops [{:index 0 :time 1 :process 0 :type :invoke :f :storm-seed}
                    {:index 1 :time 2 :process 0 :type :ok :f :storm-seed :value {:seeded-keys 4}}
                    {:index 2 :time 3 :process 0 :type :invoke :f :storm-overwrite :value {:key "bug22-k-0"}}
                    {:index 3 :time 4 :process 0 :type :ok :f :storm-overwrite :value {:key "bug22-k-0"}}
                    {:index 4 :time 5 :process 1 :type :invoke :f :storm-delete :value {:key "bug22-k-0"}}
                    {:index 5 :time 6 :process 1 :type :ok :f :storm-delete :value {:key "bug22-k-0"}}
                    {:index 6 :time 7 :process 0 :type :invoke :f :storm-burst-overwrite-delete}
                    {:index 7 :time 8 :process 0 :type :ok :f :storm-burst-overwrite-delete
                     :value {:node "n1" :hot-keys 4 :ok-overwrites 8 :ok-deletes 4 :error-count 0}}]
          clean-verify {:index 8 :time 9 :process 0 :type :ok :f :immediate-post-heal-delete-verify
                        :value {:bucket "jepsen-bug22-delete-storm"
                                :deleted-buckets ["jepsen-bug22-delete-storm"]
                                :cleanliness {:bucket "jepsen-bug22-delete-storm"
                                              :purged-objects 0
                                              :remaining-objects 0
                                              :remaining-versions 0
                                              :delete-bucket-ok? true
                                              :bucket-not-empty? false
                                              :service-unavailable? false
                                              :delete-bucket-duration-ms 38
                                              :absent-after-delete? true}
                                :delete-bucket-node "n1"
                                :pool-leaders ["n1"]
                                :post-heal-convergence-ms 45
                                :cross-node-absent? true
                                :control-object-intact? true
                                :delete-recovery-statuses
                                {"n1" {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0}}"}
                                 "n2" {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0}}"}
                                 "n3" {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0}}"}}
                                :node-logs {"n1" "INFO delete_recovery_runtime: dropping stale hint for deleted bucket jepsen-bug22-delete-storm on BucketNotFound\n"
                                            "n2" "INFO delete_recovery_runtime: peer n3 reconnected, waking MissingQuorum waiters\n"
                                            "n3" "INFO delete_recovery_status pending_keys=0 failed=0\n"}
                                :post-heal-node-logs {"n1" "INFO delete_recovery_status pending_keys=0 failed=0\n"
                                                      "n2" "INFO delete_recovery_status pending_keys=0 failed=0\n"
                                                      "n3" "INFO delete_recovery_status pending_keys=0 failed=0\n"}}}]
      ;; Anti-vacuous
      (is (= :unknown (:valid? (checker/check chk storm-test (h/history base-ops) {}))))
      (is (= :unknown (:valid? (checker/check chk storm-test (h/history [clean-verify]) {}))))
      ;; Clean pass
      (let [res (checker/check chk storm-test (h/history (conj base-ops clean-verify)) {})]
        (is (true? (:valid? res)))
        (is (= 9 (:ok-overwrites res)))
        (is (= 5 (:ok-deletes res)))
        (is (= 1 (:burst-waves res))))
      ;; Bug #22A zombie failed > 0 fails closed
      (let [bad (assoc-in clean-verify [:value :delete-recovery-statuses "n3"]
                          {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":2,\"failed\":5}}"})
            res (checker/check chk storm-test (h/history (conj base-ops bad)) {})
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :delete-recovery-status-zombie-failed))
        (is (contains? types :delete-recovery-leaked-pending-keys)))
      ;; Bug #22B 30s MissingQuorum wakeup stall fails closed
      (let [bad (-> clean-verify
                    (assoc-in [:value :cleanliness :delete-bucket-duration-ms] 30200)
                    (assoc-in [:value :post-heal-convergence-ms] 30250))
            res (checker/check chk storm-test (h/history (conj base-ops bad)) {})]
        (is (false? (:valid? res)))
        (is (some #(= :delete-recovery-missing-quorum-wakeup-stall (:type %)) (:errors res))))
      ;; Bug #22C 409 BucketNotEmpty fails closed
      (let [bad (assoc-in clean-verify [:value :cleanliness]
                          {:bucket "jepsen-bug22-delete-storm"
                           :remaining-objects 0
                           :remaining-versions 0
                           :delete-bucket-ok? false
                           :bucket-not-empty? true
                           :delete-error {:status 409 :code "BucketNotEmpty"}
                           :absent-after-delete? false})
            res (checker/check chk storm-test (h/history (conj base-ops bad)) {})]
        (is (false? (:valid? res)))
        (is (some #(= :delete-bucket-not-empty (:type %)) (:errors res))))
      ;; Bug #22D AdoptCommit OutdatedXLMeta loop fails closed
      (let [bad (assoc-in clean-verify [:value :post-heal-node-logs "n2"]
                          "ERROR delete_recovery_runtime: AdoptCommit looping on OutdatedXLMeta\n")
            res (checker/check chk storm-test (h/history (conj base-ops bad)) {})]
        (is (false? (:valid? res)))
        (is (some #(= :adopt-commit-outdated-xlmeta-loop (:type %)) (:errors res))))
      ;; Bug #21 usage_persist_task_timed_out also fails closed
      (let [bad (assoc-in clean-verify [:value :node-logs "n1"]
                          "ERROR usage_persist_task_timed_out on pool leader n1\n")
            res (checker/check chk storm-test (h/history (conj base-ops bad)) {})]
        (is (false? (:valid? res)))
        (is (some #(= :usage-persist-task-timed-out (:type %)) (:errors res))))))

  (testing "Bug #22 checks are wired into partition-delete-storm-checker and expansion-checker"
    (let [storm-chk (expansion/partition-delete-storm-checker)
          storm-test {:topology :3x2 :nodes ["n1" "n2" "n3"]}
          storm-ops [{:index 0 :time 1 :process 0 :type :invoke :f :storm-overwrite :value {:key "storm-k-1"}}
                     {:index 1 :time 2 :process 0 :type :ok :f :storm-overwrite :value {:key "storm-k-1"}}
                     {:index 2 :time 3 :process 0 :type :invoke :f :storm-delete :value {:key "storm-k-1"}}
                     {:index 3 :time 4 :process 0 :type :ok :f :storm-delete :value {:key "storm-k-1"}}]
          clean-verify {:index 4 :time 5 :process 0 :type :ok :f :storm-delete-bucket-verify
                        :value {:cleanliness {:bucket "jepsen-delete-storm"
                                              :remaining-objects 0
                                              :remaining-versions 0
                                              :delete-bucket-ok? true
                                              :bucket-not-empty? false
                                              :service-unavailable? false
                                              :delete-bucket-duration-ms 25
                                              :absent-after-delete? true}
                                :deleted-buckets ["jepsen-delete-storm"]
                                :delete-bucket-node "n1"
                                :cross-node-absent? true
                                :delete-recovery-statuses
                                {"n1" {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0}}"}}
                                :node-logs {"n1" "INFO clean\n"}}}
          zombie-verify (assoc-in clean-verify [:value :delete-recovery-statuses "n1"]
                                  {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":3,\"failed\":7}}"})
          outdated-verify (assoc-in clean-verify [:value :node-logs "n1"]
                                    "ERROR delete_recovery_runtime: AdoptCommit looping on OutdatedXLMeta\n")]
      (is (true? (:valid? (checker/check storm-chk storm-test (h/history (conj storm-ops clean-verify)) {}))))
      (let [res (checker/check storm-chk storm-test (h/history (conj storm-ops zombie-verify)) {})
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :delete-recovery-status-zombie-failed))
        (is (contains? types :delete-recovery-leaked-pending-keys)))
      (let [res (checker/check storm-chk storm-test (h/history (conj storm-ops outdated-verify)) {})]
        (is (false? (:valid? res)))
        (is (some #(= :adopt-commit-outdated-xlmeta-loop (:type %)) (:errors res)))))

    (let [exp-chk (expansion/expansion-checker)
          exp-test {:expansion-mode :hot :expansion-scenario :append :topology :4x4
                    :nodes (mapv #(str "n" %) (range 1 9))}
          clean-dr (expansion/evaluate-delete-recovery-convergence
                    {:node-logs {"n5" "INFO delete_recovery_runtime: dropping stale hint for retired bucket bkt on BucketNotFound\n"}
                     :delete-recovery-statuses {"n5" {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0}}"}}})
          bad-dr (expansion/evaluate-delete-recovery-convergence
                  {:node-logs {"n5" "ERROR delete_recovery_runtime: BucketNotFound on retired bucket bkt, retrying\n"}
                   :delete-recovery-statuses {"n5" {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":2,\"failed\":9}}"}}})
          base-hist [{:f :verify-expansion-quorum :type :ok :time 5 :process 0
                      :value {:quorum (expansion/node-loss-expectation (expansion/profiles :4x4))}}
                     {:f :expand :type :invoke :time 10 :process 0}
                     {:f :expand :type :ok :time 30 :process 0
                      :value {:objects {:n1 {}} :cutover {:start 18 :end 22}
                              :delete-recovery-convergence clean-dr}}
                     {:f :expansion-canary :type :invoke :time 16 :process 1}
                     {:f :expansion-canary :type :ok :time 24 :process 1 :value {:target-node "n2" :role :retained}}
                     {:f :verify-expansion-restart :type :ok :time 40 :process 0 :value {:objects {:n1 {}}}}
                     {:f :verify-rebalance :type :ok :time 45 :process 0 :value {:objects {:n1 {}}}}
                     {:f :retire :type :ok :time 50 :process 0
                      :value {:objects {:n2 {}} :delete-recovery-convergence clean-dr}}]
          bad-retire-report (assoc-in base-hist [7 :value :delete-recovery-convergence] bad-dr)
          bad-retire-raw (-> base-hist
                             (update-in [7 :value] dissoc :delete-recovery-convergence)
                             (assoc-in [7 :value :node-logs]
                                       {"n5" "WARN delete_recovery_status bucket=retired-bkt pending_keys=2 failed=4\n"}))]
      (is (true? (:valid? (checker/check exp-chk exp-test base-hist {}))))
      (doseq [h-bad [bad-retire-report bad-retire-raw]]
        (let [res (checker/check exp-chk exp-test h-bad {})]
          (is (false? (:valid? res)))
          (is (some #(= :delete-recovery-convergence-failed (:type %)) (:errors res))))))))
