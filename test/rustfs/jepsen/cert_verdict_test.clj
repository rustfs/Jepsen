(ns rustfs.jepsen.cert-verdict-test
  "Comprehensive unit tests for the Gate 3 standardized certification verdict
  exporter (`rustfs.jepsen.cert-verdict`) verifying exact schema_version=1 JSON
  contract parity and strict fail-closed semantics."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.cert-verdict :as cv])
  (:import [java.io File]
           [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- make-temp-dir
  ^File [prefix]
  (.toFile (Files/createTempDirectory prefix (into-array FileAttribute []))))

(defn- delete-tree!
  [^File f]
  (when (and f (.exists f))
    (when (.isDirectory f)
      (doseq [child (.listFiles f)]
        (delete-tree! child)))
    (.delete f)))

(defn- write-fixture!
  [^File root rel-path content]
  (let [f (io/file root rel-path)]
    (.mkdirs (.getParentFile f))
    (spit f content)
    f))

(deftest cert-verdict-passing-store-and-exact-json-schema-test
  (let [tmp (make-temp-dir "jepsen-cert-pass-")]
    (try
      ;; 1. Register run (with Knossos linearizable checker + Jepsen tagged literal + clock fault in history)
      (write-fixture! tmp "rustfs-4x4-register/20261208T140000.000Z/results.edn"
                      (str "{:valid? true\n"
                           " :stats {:valid? true :count 42 :ok-count 36 :fail-count 4 :info-count 2}\n"
                           " :exceptions {:valid? true}\n"
                           " :nemesis-exceptions {:valid? true :error-count 0 :errors []}\n"
                           " :perf {:valid? true :nemeses #{{:name \"clock\"}}}\n"
                           " :workload {:valid? true\n"
                           "            :linearizable {:valid? true\n"
                           "                           :keys {\"jepsen-register\" {:valid? true :analyzer :linear\n"
                           "                                                      :last-op #jepsen.history.Op{:index 41 :type :ok :f :read}}}}\n"
                           "            :conditional-coverage {:valid? true}\n"
                           "            :conditional {:valid? true}}}\n"))
      (write-fixture! tmp "rustfs-4x4-register/20261208T140000.000Z/timeline.html" "<html>ok</html>")
      (write-fixture! tmp "rustfs-4x4-register/20261208T140000.000Z/history.edn"
                      "[{:index 0 :process :nemesis :type :info :f :bump :value {:n1 50}}\n {:index 1 :process 0 :type :ok :f :read :value 1}]\n")

      ;; 2. Append run (with Elle checker)
      (write-fixture! tmp "rustfs-4x4-append/20261208T140500.000Z/results.edn"
                      (pr-str {:valid? true
                               :stats {:valid? true :count 30 :ok-count 24 :fail-count 6 :info-count 0}
                               :exceptions {:valid? true}
                               :nemesis-exceptions {:valid? true :error-count 0 :errors []}
                               :workload {:valid? true
                                          :elle {:valid? true}
                                          :coverage {:valid? true :ok-reads 12 :ok-appends 12}
                                          :conditional {:valid? true}}}))

      ;; 3. Conditional-CAS run
      (write-fixture! tmp "rustfs-4x4-conditional-cas/20261208T141000.000Z/results.edn"
                      (pr-str {:valid? true
                               :stats {:valid? true :count 50 :ok-count 20 :fail-count 28 :info-count 2}
                               :exceptions {:valid? true}
                               :nemesis-exceptions {:valid? true :error-count 0 :errors []}
                               :workload {:valid? true :cas-transitions 14 :genesis-commits 3 :errors []}}))

      (let [out-file (io/file tmp "jepsen-cert-verdict.json")
            {:keys [verdict json]} (cv/export-cert-verdict!
                                    {:inputs [(.getPath tmp)]
                                     :expected-workloads ["register" "append" "conditional-cas"]
                                     :version "1.0.8"
                                     :source-sha "abc123def456"
                                     :package-sha256 "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
                                     :output-path (.getPath out-file)})
            parsed (admin/parse-json-body (slurp out-file))]
        (is (.isFile out-file))
        (is (string? json))
        ;; Verify exact top-level schema keys match cert_gate.py contract
        (is (= #{"schema_version" "gate_id" "producer" "status" "generated_at_utc"
                 "candidate" "summary" "metrics" "failures" "evidence_refs"}
               (set (keys parsed))))
        (is (= 1 (long (get parsed "schema_version"))))
        (is (= "gate_3_jepsen" (get parsed "gate_id")))
        (is (= "rustfs-jepsen" (get parsed "producer")))
        (is (= "PASS" (get parsed "status")))
        (is (re-matches #"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z" (get parsed "generated_at_utc")))
        (is (= {"version" "1.0.8"
                "source_sha" "abc123def456"
                "package_sha256" "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}
               (get parsed "candidate")))
        (is (= {"total_checks" 3M "passed" 3M "failed" 0M "skipped" 0M}
               (get parsed "summary")))
        (is (= ["append" "conditional-cas" "register"]
               (get-in parsed ["metrics" "workloads_executed"])))
        (is (true? (get-in parsed ["metrics" "knossos_valid"])))
        (is (true? (get-in parsed ["metrics" "elle_valid"])))
        (is (true? (get-in parsed ["metrics" "independent_vm_clock_faults"])))
        (is (empty? (get parsed "failures")))
        (is (>= (count (get parsed "evidence_refs")) 3))
        (is (= "PASS" (get verdict "status"))))
      (finally
        (delete-tree! tmp)))))

(deftest cert-verdict-fail-closed-scenarios-test
  (let [tmp (make-temp-dir "jepsen-cert-fail-")]
    (try
      (testing "FAIL on :valid? false (Knossos / Elle violation)"
        (let [f1 (write-fixture! tmp "fail-knossos/rustfs-4x4-register/results.edn"
                                 (pr-str {:valid? false
                                          :stats {:valid? true :count 20 :ok-count 15}
                                          :workload {:valid? false
                                                     :linearizable {:valid? false
                                                                    :keys {"jepsen-register" {:valid? false :analyzer :linear}}}}}))
              v (cv/build-cert-verdict {:inputs [(.getPath f1)]})]
          (is (= "FAIL" (get v "status")))
          (is (false? (get-in v ["metrics" "knossos_valid"])))
          (is (= 1 (get-in v ["summary" "failed"])))
          (is (= "CHECKER_FAILED" (get (first (get v "failures")) "code")))))

      (testing "FAIL on Elle anomaly (:elle {:valid? false})"
        (let [f1 (write-fixture! tmp "fail-elle/rustfs-4x4-append/results.edn"
                                 (pr-str {:valid? false
                                          :stats {:valid? true :count 12 :ok-count 10}
                                          :workload {:valid? false
                                                     :elle {:valid? false :anomalies {:G1c []}}}}))
              v (cv/build-cert-verdict {:inputs [(.getPath f1)]})]
          (is (= "FAIL" (get v "status")))
          (is (false? (get-in v ["metrics" "elle_valid"])))
          (is (= "CHECKER_FAILED" (get (first (get v "failures")) "code")))))

      (testing "INCONCLUSIVE on :valid? :unknown (top-level or sub-checker)"
        (let [f1 (write-fixture! tmp "unk/rustfs-4x4-repl-delete-marker-chaos/results.edn"
                                 (pr-str {:valid? :unknown
                                          :stats {:valid? true :count 10 :ok-count 8}
                                          :nemesis-exceptions {:valid? true :error-count 0}
                                          :workload {:valid? :unknown :reason :missing-post-dm-probe}}))
              v (cv/build-cert-verdict {:inputs [(.getPath f1)]})]
          (is (= "INCONCLUSIVE" (get v "status")))
          (is (= 0 (get-in v ["summary" "passed"])))
          (is (= 1 (get-in v ["summary" "failed"])))
          (is (= "CHECKER_INCONCLUSIVE" (get (first (get v "failures")) "code")))))

      (testing "FAIL on missing results.edn"
        (let [empty-dir (io/file tmp "missing-run/rustfs-4x4-conditional-cas")]
          (.mkdirs empty-dir)
          (let [v (cv/build-cert-verdict {:inputs [(.getPath empty-dir)]})]
            (is (= "FAIL" (get v "status")))
            (is (false? (get-in v ["metrics" "knossos_valid"])))
            (is (false? (get-in v ["metrics" "elle_valid"])))
            (is (= "MISSING_RESULTS_EDN" (get (first (get v "failures")) "code"))))))

      (testing "FAIL on empty/vacuous history (even if :valid? true)"
        (let [f1 (write-fixture! tmp "vacuous/rustfs-4x4-register/results.edn"
                                 (pr-str {:valid? true
                                          :stats {:valid? true :count 0 :ok-count 0 :fail-count 0 :info-count 0}
                                          :workload {:valid? true}}))
              v (cv/build-cert-verdict {:inputs [(.getPath f1)]})]
          (is (= "FAIL" (get v "status")))
          (is (= "EMPTY_OR_VACUOUS_HISTORY" (get (first (get v "failures")) "code")))))

      (testing "FAIL on unreadable / malformed EDN"
        (let [f1 (write-fixture! tmp "corrupt/rustfs-4x4-append/results.edn" "{:valid? true :broken [1 2")
              v (cv/build-cert-verdict {:inputs [(.getPath f1)]})]
          (is (= "FAIL" (get v "status")))
          (is (= "UNREADABLE_RESULTS_EDN" (get (first (get v "failures")) "code")))))

      (testing "FAIL on missing expected workload"
        (let [f1 (write-fixture! tmp "partial/rustfs-4x4-register/results.edn"
                                 (pr-str {:valid? true
                                          :stats {:valid? true :count 10 :ok-count 10}
                                          :workload {:valid? true :linearizable {:valid? true}}}))
              v (cv/build-cert-verdict {:inputs [(.getPath f1)]
                                        :expected-workloads ["register" "append"]})]
          (is (= "FAIL" (get v "status")))
          (is (false? (get-in v ["metrics" "elle_valid"])))
          (is (= 2 (get-in v ["summary" "total_checks"])))
          (is (= 1 (get-in v ["summary" "passed"])))
          (is (= 1 (get-in v ["summary" "failed"])))
          (is (= "MISSING_EXPECTED_WORKLOAD" (get (first (get v "failures")) "code")))))

      (testing "FAIL on zero inputs"
        (let [v (cv/build-cert-verdict {:inputs []})]
          (is (= "FAIL" (get v "status")))
          (is (= "NO_RUNS_FOUND" (get (first (get v "failures")) "code")))))

      (testing "detects independent_vm_clock_faults from :perf :nemeses set without history.edn"
        (let [f1 (write-fixture! tmp "clock-set/rustfs-4x4-register/results.edn"
                                 (pr-str {:valid? true
                                          :stats {:valid? true :count 10 :ok-count 10}
                                          :nemesis-exceptions {:valid? true :error-count 0 :errors []}
                                          :perf {:valid? true :nemeses #{{:name "clock-jump"}}}
                                          :workload {:valid? true :linearizable {:valid? true}}}))
              v (cv/build-cert-verdict {:inputs [(.getPath f1)]})]
          (is (= "PASS" (get v "status")))
          (is (true? (get-in v ["metrics" "independent_vm_clock_faults"])))))

      (testing "CLI strict exit codes (0 PASS, 1 FAIL, 2 INCONCLUSIVE)"
        (let [pass-f (write-fixture! tmp "cli-pass/rustfs-4x4-conditional-cas/results.edn"
                                     (pr-str {:valid? true
                                              :stats {:valid? true :count 20 :ok-count 12}
                                              :workload {:valid? true :cas-transitions 10}}))
              fail-f (write-fixture! tmp "cli-fail/rustfs-4x4-conditional-cas/results.edn"
                                     (pr-str {:valid? false
                                              :stats {:valid? true :count 20 :ok-count 12}
                                              :workload {:valid? false :errors [{:type :dual-genesis-winner}]}}))
              unk-f (write-fixture! tmp "cli-unk/rustfs-4x4-conditional-cas/results.edn"
                                    (pr-str {:valid? :unknown
                                             :stats {:valid? true :count 20 :ok-count 12}
                                             :workload {:valid? :unknown}}))
              out-pass (io/file tmp "out-pass.json")
              out-fail (io/file tmp "out-fail.json")
              out-unk (io/file tmp "out-unk.json")]
          (is (= 0 (cv/run-cli! {:input [(.getPath pass-f)] :output (.getPath out-pass) :strict-exit true} [])))
          (is (= 1 (cv/run-cli! {:input [(.getPath fail-f)] :output (.getPath out-fail) :strict-exit true} [])))
          (is (= 2 (cv/run-cli! {:input [(.getPath unk-f)] :output (.getPath out-unk) :strict-exit true} [])))
          (is (= "PASS" (get (admin/parse-json-body (slurp out-pass)) "status")))
          (is (= "FAIL" (get (admin/parse-json-body (slurp out-fail)) "status")))
          (is (= "INCONCLUSIVE" (get (admin/parse-json-body (slurp out-unk)) "status")))))
      (finally
        (delete-tree! tmp)))))
