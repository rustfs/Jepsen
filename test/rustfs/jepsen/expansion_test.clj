(ns rustfs.jepsen.expansion-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [rustfs.jepsen.db :as db]
            [rustfs.jepsen.expansion :as expansion]
            [rustfs.jepsen.topology :as topo]))

(deftest explicit-expansion-policy
  (is (= {} (expansion/policy :1x1 :append)))
  (is (= {:RUSTFS_ERASURE_SET_DRIVE_COUNT "4" :RUSTFS_STORAGE_CLASS_STANDARD "EC:2"}
         (expansion/policy :2x2 :append)
         (expansion/policy :1x4 :append)))
  (is (= {:RUSTFS_ERASURE_SET_DRIVE_COUNT "6" :RUSTFS_STORAGE_CLASS_STANDARD "EC:2"}
         (expansion/policy :3x2 :append)))
  (is (= {:RUSTFS_STORAGE_CLASS_STANDARD "EC:2"} (expansion/policy :3x2 :width-mismatch)))
  (is (= "/var/lib/rustfs/data1" (topo/volumes-arg ["n1"] :1x1 9000)))
  (is (= (str "http://n1:9000/var/lib/rustfs/data{1...4} "
              "http://n2:9000/var/lib/rustfs/data{1...4}")
         (topo/volumes-arg ["n1" "n2"] :1x4 9000 2))))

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
        observations [{:f :expand :type :invoke :time 10}
                      {:f :expand :type :ok :time 20 :value {:objects {:n1 {}}}}
                      {:f :verify-expansion-restart :type :ok :time 30 :value {:objects {:n1 {}}}}
                      {:f :retire :type :ok :time 40 :value {:objects {:n2 {}}}}]
        within {:f :expansion-canary :type :ok :time 15}
        outside (assoc within :time 21)]
    (is (false? (:valid? (run []))))
    (is (false? (:valid? (run (conj observations outside)))))
    (is (false? (:valid? (run (conj observations (assoc within :type :fail))))))
    (is (false? (:valid? (run (conj (pop observations) within)))))
    (is (true? (:valid? (run (conj observations within)))))))

(deftest comparison-rejects-unknown-artifacts-and-drift
  (let [policy {"drivesPerSet" 6 "parityDrives" 2}
        result {:valid? true
                :workload {:valid? true :evidence-tier :independent-devices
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
                      (assoc-in cold [:workload :logical-topologies :restarted] [policy])
                      (assoc-in cold [:workload :fixture-digests ["b" "two"]] 0)]]
      (is (thrown? clojure.lang.ExceptionInfo (compare mismatch))))))
