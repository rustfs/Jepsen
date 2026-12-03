(ns rustfs.jepsen.expansion-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.generator :as gen]
            [jepsen.generator.context :as ctx]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.db :as db]
            [rustfs.jepsen.expansion :as expansion]
            [rustfs.jepsen.topology :as topo])
  (:import [java.security MessageDigest]
           [java.util HexFormat]))

(deftest explicit-expansion-policy
  (is (= {} (expansion/policy :1x1 :append)))
  (is (= {} (expansion/policy :2x2 :append) (expansion/policy :3x2 :append)))
  (is (= 1 (get-in expansion/profiles [:1x2 :parity])))
  (is (= 3 (get-in expansion/profiles [:3x2 :parity])))
  (is (= {:RUSTFS_STORAGE_CLASS_STANDARD "EC:2"} (expansion/policy :2x4 :mixed-width)))
  (is (= {:RUSTFS_STORAGE_CLASS_STANDARD "EC:4"} (expansion/policy :2x4 :parity-capacity)))
  (is (= {:RUSTFS_STORAGE_CLASS_STANDARD "EC:0"} (expansion/policy :3x2 :startup-zero-parity)))
  (is (expansion/scenario-supported? :1x2 :hot :append))
  (is (expansion/scenario-supported? :1x1 :cold :snsd-append))
  (is (not (expansion/scenario-supported? :1x1 :hot :append)))
  (is (= "/var/lib/rustfs/data1" (topo/volumes-arg ["n1"] :1x1 9000)))
  (is (= (str "http://n1:9000/var/lib/rustfs/data{1...4} "
              "http://n2:9000/var/lib/rustfs/data{1...4}")
         (topo/volumes-arg ["n1" "n2"] :1x4 9000 2))))

(deftest one-node-loss-quorums
  (is (= {:remaining 2 :read-quorum 2 :write-quorum 3 :read-available? true :write-available? false}
         (expansion/node-loss-expectation (expansion/profiles :2x2))))
  (is (= {:remaining 4 :read-quorum 3 :write-quorum 4 :read-available? true :write-available? true}
         (expansion/node-loss-expectation (expansion/profiles :3x2))))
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
    (doseq [incomplete [(assoc complete "maintenanceExited" false)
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
              {:f :verify-expansion-restart :type :ok :time 40 :process 0 :value {:objects {:n1 {}}}}
              {:f :retire :type :ok :time 50 :process 0 :value {:objects {:n2 {}}}}]
        span [{:f :expansion-canary :type :invoke :time 16 :process 1}
              {:f :expansion-canary :type :ok :time 24 :process 1}]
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
    (is (false? (:valid? (run (concat (pop base) span)))))
    (is (true? (:valid? (run (concat base span)))))
    (is (true? (:valid? (run (concat base
                                     [{:f :expansion-canary :type :invoke :time 12 :process 2}
                                      {:f :expansion-canary :type :ok :time 17 :process 2}]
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

(deftest expansion-gate-rejects-binary-swaps
  (let [candidate (java.io.File/createTempFile "expansion-candidate" ".bin")
        _ (spit candidate "pinned-candidate")
        sha (sha256-file candidate)
        base {:workload :expansion-gate
              :topology :1x2
              :expansion-mode :hot
              :expansion-scenario :append
              :pools 2
              :concurrency 2
              :nodes ["n1" "n2"]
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
        (is (not (core/binary-swap-requested? built))))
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
