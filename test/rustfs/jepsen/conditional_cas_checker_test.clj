(ns rustfs.jepsen.conditional-cas-checker-test
  "Positive (PASS) and adversarial negative (FAIL) unit tests for the
  Data-Lake / Apache Iceberg `:conditional-cas` workload and checker."
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [rustfs.jepsen.conditional-cas :as ccas]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.topology :as topo]))

(defn- mk-history [ops]
  (h/history (map-indexed (fn [i op] (merge {:index i :time (* i 1000000)} op)) ops)))

(defn- build-clean-chain
  "Build a valid genesis + `n` CAS transition history on `table` with mid-run
  reads and 2-node post-heal verification."
  [table n]
  (let [gen-op-inv {:process 0 :type :invoke :f :cas-genesis :value {:table table}}
        gen-race-inv {:process 1 :type :invoke :f :cas-genesis :value {:table table}}
        gen-op-ok {:process 0 :type :ok :f :cas-genesis
                   :value {:table table :key (ccas/pointer-key table)
                           :seq 0 :parent-seq nil :parent-etag nil
                           :snapshot-id (str "s-" table "-0")
                           :etag "etag-0"
                           :pointer-sha256 "psha-0" :sha256 "psha-0"
                           :snapshot-sha256 "ssha-0"
                           :lineage [(str "s-" table "-0")]
                           :conditional-mode :if-none-match}}
        gen-race-fail {:process 1 :type :fail :f :cas-genesis
                       :error [:precondition 412 "PreconditionFailed" "exists"]}
        step-ops (mapcat (fn [k]
                           (let [prev-etag (str "etag-" (dec k))
                                 cur-etag (str "etag-" k)
                                 lineage (mapv #(str "s-" table "-" %) (range (inc k)))
                                 sid (str "s-" table "-" k)]
                             [{:process (mod k 3) :type :invoke :f :cas-commit :value {:table table}}
                              {:process (mod k 3) :type :ok :f :cas-commit
                               :value {:table table :key (ccas/pointer-key table)
                                       :seq k :parent-seq (dec k) :parent-etag prev-etag
                                       :snapshot-id sid :etag cur-etag
                                       :pointer-sha256 (str "psha-" k) :sha256 (str "psha-" k)
                                       :snapshot-sha256 (str "ssha-" k)
                                       :lineage lineage
                                       :conditional-mode :if-match}}]))
                         (range 1 (inc n)))
        final-lineage (mapv #(str "s-" table "-" %) (range (inc n)))
        final-snaps (into {} (for [k (range (inc n))]
                               [(str "s-" table "-" k) {:found? true :sha256 (str "ssha-" k)}]))
        mid-read [{:process 2 :type :invoke :f :cas-read :value {:table table}}
                  {:process 2 :type :ok :f :cas-read
                   :value {:table table :key (ccas/pointer-key table) :found? true
                           :seq n :snapshot-id (str "s-" table "-" n)
                           :etag (str "etag-" n)
                           :pointer-sha256 (str "psha-" n) :sha256 (str "psha-" n)
                           :snapshot-sha256 (str "ssha-" n) :snapshot-found? true
                           :lineage final-lineage}}]
        table-obs {table {:found? true :seq n :snapshot-id (str "s-" table "-" n)
                          :etag (str "etag-" n) :pointer-sha256 (str "psha-" n)
                          :sha256 (str "psha-" n) :lineage final-lineage
                          :snapshots final-snaps}}
        verifies [{:process 0 :type :invoke :f :cas-final-verify}
                  {:process 0 :type :ok :f :cas-final-verify :value {:endpoint "http://n1:9000" :tables table-obs}}
                  {:process 1 :type :invoke :f :cas-final-verify}
                  {:process 1 :type :ok :f :cas-final-verify :value {:endpoint "http://n2:9000" :tables table-obs}}]]
    (vec (concat [gen-op-inv gen-race-inv gen-op-ok gen-race-fail]
                 step-ops
                 mid-read
                 verifies))))

(deftest conditional-cas-pass-test
  (let [chk (ccas/conditional-cas-checker)
        hist (mk-history (build-clean-chain "table-0" 6))
        res (checker/check chk nil hist {})]
    (is (true? (:valid? res)))
    (is (= 1 (:genesis-commits res)))
    (is (= 6 (:cas-transitions res)))
    (is (= 2 (:verified-endpoints res)))
    (is (empty? (:errors res)))))

(deftest conditional-cas-adversarial-failures-test
  (let [chk (ccas/conditional-cas-checker {:min-transitions 5})
        clean (build-clean-chain "table-0" 5)]

    (testing "FAIL on dual If-None-Match: * genesis winners"
      (let [dual-gen (assoc clean 3
                            {:process 1 :type :ok :f :cas-genesis
                             :value {:table "table-0" :key (ccas/pointer-key "table-0")
                                     :seq 0 :parent-seq nil :parent-etag nil
                                     :snapshot-id "s-table-0-0-fork" :etag "etag-0-fork"
                                     :pointer-sha256 "psha-0b" :snapshot-sha256 "ssha-0b"
                                     :lineage ["s-table-0-0-fork"]
                                     :conditional-mode :if-none-match}})
            res (checker/check chk nil (mk-history dual-gen) {})]
        (is (false? (:valid? res)))
        (is (some #(= :dual-genesis-winner (:type %)) (:errors res)))))

    (testing "FAIL on forked dual CAS winners against the same parent ETag"
      (let [fork-win [{:process 4 :type :invoke :f :cas-commit :value {:table "table-0"}}
                      {:process 4 :type :ok :f :cas-commit
                       :value {:table "table-0" :key (ccas/pointer-key "table-0")
                               :seq 2 :parent-seq 1 :parent-etag "etag-1"
                               :snapshot-id "s-table-0-2-fork" :etag "etag-2-fork"
                               :pointer-sha256 "psha-2f" :snapshot-sha256 "ssha-2f"
                               :lineage ["s-table-0-0" "s-table-0-1" "s-table-0-2-fork"]
                               :conditional-mode :if-match}}]
            res (checker/check chk nil (mk-history (concat (take 8 clean) fork-win (drop 8 clean))) {})]
        (is (false? (:valid? res)))
        (is (some #(= :dual-cas-winner-same-etag (:type %)) (:errors res)))
        (is (some #(= :dual-cas-winner-same-seq (:type %)) (:errors res)))))

    (testing "FAIL on lost CAS update (acknowledged commit missing from final state)"
      (let [lost-final (mapv (fn [op]
                               (if (= :cas-final-verify (:f op))
                                 (-> op
                                     (assoc-in [:value :tables "table-0" :seq] 4)
                                     (assoc-in [:value :tables "table-0" :snapshot-id] "s-table-0-4")
                                     (assoc-in [:value :tables "table-0" :lineage]
                                               ["s-table-0-0" "s-table-0-1" "s-table-0-2" "s-table-0-3" "s-table-0-4"]))
                                 op))
                             clean)
            res (checker/check chk nil (mk-history lost-final) {})]
        (is (false? (:valid? res)))
        (is (some #(= :lost-cas-commit (:type %)) (:errors res)))))

    (testing "FAIL on commit sequence gap"
      (let [gapped (mapv (fn [op]
                           (if (and (= :ok (:type op)) (= :cas-final-verify (:f op)))
                             (assoc-in op [:value :tables "table-0" :lineage]
                                       ["s-table-0-0" "s-table-0-1" "s-table-0-3" "s-table-0-4" "s-table-0-5"])
                             op))
                         clean)
            res (checker/check chk nil (mk-history gapped) {})]
        (is (false? (:valid? res)))
        (is (some #(= :commit-sequence-gap (:type %)) (:errors res)))))

    (testing "FAIL on stale mid-run read regression"
      (let [stale-read (mapv (fn [op]
                               (if (and (= :ok (:type op)) (= :cas-read (:f op)))
                                 (assoc-in op [:value :seq] 2)
                                 op))
                             clean)
            res (checker/check chk nil (mk-history stale-read) {})]
        (is (false? (:valid? res)))
        (is (some #(= :stale-read-regression (:type %)) (:errors res)))))

    (testing "FAIL on snapshot payload SHA-256 corruption on surviving endpoint"
      (let [corrupt-snap (mapv (fn [op]
                                 (if (and (= :ok (:type op)) (= :cas-final-verify (:f op))
                                          (= "http://n2:9000" (get-in op [:value :endpoint])))
                                   (assoc-in op [:value :tables "table-0" :snapshots "s-table-0-3" :sha256] "bad-sha")
                                   op))
                               clean)
            res (checker/check chk nil (mk-history corrupt-snap) {})]
        (is (false? (:valid? res)))
        (is (some #(= :snapshot-lost-or-corrupted (:type %)) (:errors res)))))

    (testing "FAIL on cross-node final divergence"
      (let [div (mapv (fn [op]
                        (if (and (= :ok (:type op)) (= :cas-final-verify (:f op))
                                 (= "http://n2:9000" (get-in op [:value :endpoint])))
                          (assoc-in op [:value :tables "table-0" :etag] "divergent-etag")
                          op))
                      clean)
            res (checker/check chk nil (mk-history div) {})]
        (is (false? (:valid? res)))
        (is (some #(= :cross-node-cas-divergence (:type %)) (:errors res)))))

    (testing "FAIL on HTTP 501 NotImplemented conditional rejection"
      (let [not-impl (conj clean {:process 2 :type :fail :f :cas-commit
                                  :error [:definite-fail 501 "NotImplemented" "unsupported"]})
            res (checker/check chk nil (mk-history not-impl) {})]
        (is (false? (:valid? res)))
        (is (some #(= :unsupported-conditional-write (:type %)) (:errors res)))))

    (testing "Anti-vacuous guard FAILS when fewer than N CAS transitions occurred"
      (let [too-few (mk-history (build-clean-chain "table-0" 2))
            res (checker/check chk nil too-few {})]
        (is (false? (:valid? res)))
        (is (= :insufficient-cas-transitions (-> res :errors first :type)))))))

(deftest conditional-cas-workload-construction-test
  (let [t (core/rustfs-test {:topology :4x4 :nodes topo/default-jepsen-nodes :host-template "n%d"
                             :pools 1 :workload :conditional-cas :rate 10 :time-limit 15
                             :faults #{:partition :asymmetric-partition :pause :kill}
                             :bucket "iceberg-cas" :s3-port 9000 :access-key "k" :secret-key "s"})]
    (is (= "rustfs-4x4-conditional-cas" (:name t)))
    (is (= 4 (count (:nodes t))))
    (is (some? (:client t)))
    (is (some? (:checker t)))))
