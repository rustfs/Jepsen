(ns rustfs.jepsen.advanced-checker-test
  "Positive (PASS), negative (FAIL), and anti-vacuous (:unknown) unit tests
  for all 10 advanced chaos & upgrade checkers, workload registries, suites,
  and new admin helpers."
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [jepsen.generator.context :as gctx]
            [jepsen.generator.test :as gtest]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.advanced-checkers :as ac]
            [rustfs.jepsen.advanced-workloads :as aw]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.nemesis :as rnem]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.workloads :as workloads]))

(defn- mk-history [ops]
  (h/history (map-indexed (fn [i op] (merge {:index i :time (* i 1000000)} op)) ops)))

(deftest advanced-registry-and-suites-test
  (is (= 10 (count aw/advanced-workloads)))
  (is (= 1 (count aw/upgrade-workloads)))
  (is (= #{:rolling-upgrade-rollback
           :cross-pool-lock-and-dual-commit
           :ec1-rejoin-and-double-fault
           :donor-shard-provenance
           :quota-v2-sharded-chaos
           :slow-lock-rpc-h2-chaos
           :s3-tables-rename-chaos
           :versioned-site-repl-bulk-purge
           :worm-adversarial-chaos
           :fresh-cluster-mrf-no-legacy-storm}
         (set (keys aw/advanced-workloads))))
  (doseq [k (keys aw/advanced-workloads)]
    (is (contains? workloads/workloads k)))
  (let [base-opts {:topology :3x1 :nodes topo/default-jepsen-nodes :host-template "n%d"
                   :pools 1 :rate 10 :time-limit 10 :faults #{:partition}
                   :bucket "test-bkt" :s3-port 9000 :access-key "k" :secret-key "s"}]
    (is (= 1 (count (core/all-tests (assoc base-opts :suite :upgrade)))))
    (is (= 10 (count (core/all-tests (assoc base-opts :suite :advanced)))))
    (is (= (set (keys workloads/workloads)) (set (map :workload (core/all-tests (assoc base-opts :suite :all))))))
    (is (= #{:encrypted-version-history :encrypted-tier-history :oidc-jwks-rotation}
           (set (map :workload (core/all-tests (assoc base-opts :suite :identity-encryption))))))))

(deftest extract-held-unverified-legacy-count-test
  (testing "returns nil on non-2xx or unrelated payloads (anti-vacuous)"
    (is (nil? (admin/extract-held-unverified-legacy-count nil)))
    (is (nil? (admin/extract-held-unverified-legacy-count {:status 503 :body "{}"})))
    (is (nil? (admin/extract-held-unverified-legacy-count {:status 200 :body "{\"unrelated\":1}"}))))
  (testing "extracts zero and positive held_unverified_legacy counts across response schemas"
    (is (= 0 (admin/extract-held-unverified-legacy-count
              {:status 200 :body "{\"held_unverified_legacy\":0}"})))
    (is (= 3 (admin/extract-held-unverified-legacy-count
              {:status 200 :body "{\"snapshot\":{\"responsibilities\":[{\"state\":\"held_unverified_legacy\"},{\"state\":\"discharged\"},{\"reason\":\"held_unverified_legacy\"},{\"classification\":\"held_unverified_legacy\"}]}}"})))
    (is (= 2 (admin/extract-held-unverified-legacy-count
              {:status 200 :body "{\"nodes\":[{\"reply\":{\"summary\":{\"held_unverified_legacy\":2}}}]}"})))))

;; ---------------------------------------------------------------------------
;; 1. :rolling-upgrade-rollback
;; ---------------------------------------------------------------------------

(deftest rolling-upgrade-rollback-checker-test
  (let [chk (ac/rolling-upgrade-rollback-checker)
        base [{:process 0 :type :invoke :f :upgrade-put :value {:key "upg-k-0" :body "v1"}}
              {:process 0 :type :ok     :f :upgrade-put :value {:key "upg-k-0" :sha256 "sha-1"}}
              {:process :nemesis :type :info :f :upgrade-node :value {:node "n1" :direction :upgrade}}
              {:process 1 :type :invoke :f :upgrade-get :value {:key "upg-k-0"}}
              {:process 1 :type :ok     :f :upgrade-get :value {:key "upg-k-0" :found? true :status 200 :sha256 "sha-1"}}
              {:process 2 :type :ok     :f :cluster-health-probe :value {:endpoint "http://n2:9000" :cluster-status 200 :quorum-holds? true}}
              {:process :nemesis :type :info :f :rollback-node :value {:node "n1" :direction :rollback}}
              {:process 0 :type :ok     :f :upgrade-final-verify
               :value {:endpoint "http://n1:9000" :cluster-health-status 200
                       :objects {"upg-k-0" {:found? true :sha256 "sha-1"}}}}
              {:process 1 :type :ok     :f :upgrade-final-verify
               :value {:endpoint "http://n2:9000" :cluster-health-status 200
                       :objects {"upg-k-0" {:found? true :sha256 "sha-1"}}}}]]
    (testing "PASS on clean upgrade + rollback with 0 GET 503, health 200, and exact SHA-256"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when rollback transition or health probes are missing"
      (let [no-rollback (remove #(= :rollback-node (:f %)) base)
            no-health (remove #(= :cluster-health-probe (:f %)) base)]
        (is (= :unknown (:valid? (checker/check chk nil (mk-history no-rollback) {}))))
        (is (= :unknown (:valid? (checker/check chk nil (mk-history no-health) {}))))))
    (testing "FAIL on mixed-version GET 503, non-200 cluster health, or payload corruption"
      (let [get-503 (conj base {:process 1 :type :fail :f :upgrade-get
                                :value {:key "upg-k-0" :status 503 :http-503? true}
                                :error [:indeterminate 503 "ServiceUnavailable" "503"]})
            bad-health (assoc-in base [5 :value :cluster-status] 503)
            corrupt (assoc-in base [7 :value :objects "upg-k-0" :sha256] "corrupt")]
        (is (= :mixed-version-get-503 (-> (checker/check chk nil (mk-history get-503) {}) :errors first :type)))
        (is (= :cluster-health-not-200-with-quorum (-> (checker/check chk nil (mk-history bad-health) {}) :errors first :type)))
        (is (= :upgrade-payload-corrupted (-> (checker/check chk nil (mk-history corrupt) {}) :errors first :type)))))))

;; ---------------------------------------------------------------------------
;; 2. :cross-pool-lock-and-dual-commit
;; ---------------------------------------------------------------------------

(deftest cross-pool-lock-and-dual-commit-checker-test
  (let [chk (ac/cross-pool-lock-and-dual-commit-checker)
        multi-test {:pools 2 :nodes ["n1" "n2" "n3" "n4" "n5" "n6"] :topology :3x2}
        base [{:process 0 :type :ok :f :xpool-put :value {:key "k1" :version-id "v1" :sha256 "s1"}}
              {:process 1 :type :ok :f :xpool-get :value {:key "k1" :found? true :version-id "v1" :sha256 "s1"}}
              {:process 1 :type :ok :f :xpool-ifmatch-mpu :value {:key "hot" :version-id "v2"}}
              {:process 2 :type :ok :f :xpool-worm-rebalance-probe :value {:key "w0" :worm-delete-succeeded? false}}
              {:process 0 :type :ok :f :xpool-final-verify
               :value {:endpoint "http://n1:9000"
                       :pool-count 2
                       :top-locks-checked? true
                       :leaked-locks []
                       :expired-read-locks []
                       :dual-pool-versions []
                       :listed-versions [{:key "k1" :version-id "v1"} {:key "hot" :version-id "v2"}]
                       :worm-checks [{:key "w0" :found? true :sha-ok? true}]}}
              {:process 1 :type :ok :f :xpool-final-verify
               :value {:endpoint "http://n4:9000"
                       :pool-count 2
                       :top-locks-checked? true
                       :leaked-locks []
                       :expired-read-locks []
                       :dual-pool-versions []
                       :listed-versions [{:key "k1" :version-id "v1"} {:key "hot" :version-id "v2"}]
                       :worm-checks [{:key "w0" :found? true :sha-ok? true}]}}]]
    (testing "PASS on >= 2 pools with concurrent reads, 0 orphan/expired locks, unique versions, and intact WORM"
      (is (true? (:valid? (checker/check chk multi-test (mk-history base) {}))))
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown on single-pool (--pools 1), missing pool-count, missing reads, unchecked top/locks, or failed pool-placement check"
      (let [single-pool-verify (mapv #(if (= :xpool-final-verify (:f %))
                                        (assoc-in % [:value :pool-count] 1) %)
                                     base)
            no-pool-count (mapv #(if (= :xpool-final-verify (:f %))
                                   (update % :value dissoc :pool-count) %)
                                base)
            no-reads (vec (remove #(= :xpool-get (:f %)) base))
            no-locks-check (mapv #(if (= :xpool-final-verify (:f %))
                                    (assoc-in % [:value :top-locks-checked?] false) %)
                                 base)
            placement-failed (assoc-in base [4 :value :pool-placement-checked?] false)]
        (is (= :unknown (:valid? (checker/check chk {:pools 1} (mk-history base) {}))))
        (is (= :unknown (:valid? (checker/check chk nil (mk-history single-pool-verify) {}))))
        (is (= :unknown (:valid? (checker/check chk nil (mk-history no-pool-count) {}))))
        (is (= :unknown (:valid? (checker/check chk multi-test (mk-history no-reads) {}))))
        (is (= :unknown (:valid? (checker/check chk multi-test (mk-history no-locks-check) {}))))
        (is (= :unknown (:valid? (checker/check chk multi-test (mk-history placement-failed) {}))))
        (is (= :unknown (:valid? (checker/check chk multi-test (mk-history (drop 4 base)) {}))))))
    (testing "expired-read-lock? handles both remaining ttl_secs > 0 and RustFS saturated ttl_secs == 0"
      (is (true? (ac/expired-read-lock? {"type" "READ" "elapsed_secs" 45 "ttl_secs" 0})))
      (is (true? (ac/expired-read-lock? {"type" "READ" "elapsed_secs" 22 "ttl_secs" 7})))
      (is (false? (ac/expired-read-lock? {"type" "READ" "elapsed_secs" 0 "ttl_secs" 0})))
      (is (false? (ac/expired-read-lock? {"type" "READ" "elapsed_secs" 2 "ttl_secs" 28}))))
    (testing "FAIL on orphan WRITE lock, orphaned READ lock past TTL (#9821, including ttl_secs==0), dual-pool duplicate version, or WORM breach"
      (let [orphan-write (assoc-in base [4 :value :leaked-locks] [{"resource" "jepsen-xpool/k1" "type" "WRITE"}])
            expired-read (assoc-in base [4 :value :leaked-locks]
                                   [{"resource" "jepsen-xpool/k1" "type" "READ" "elapsed_secs" 22 "ttl_secs" 7}])
            expired-read-zero-ttl (assoc-in base [4 :value :leaked-locks]
                                            [{"resource" "jepsen-xpool/k1" "type" "READ" "elapsed_secs" 45 "ttl_secs" 0}])
            expired-read-direct (assoc-in base [4 :value :expired-read-locks]
                                          [{"resource" "jepsen-xpool/k9" "type" "READ" "elapsed_secs" 90 "ttl_secs" 0}])
            dup-listed (assoc-in base [4 :value :listed-versions] [{:key "k1" :version-id "v1"} {:key "k1" :version-id "v1"}])
            dup-on-disk (assoc-in base [4 :value :dual-pool-versions]
                                  [{:key "k1" :version-id "v1" :pools [0 1] :source :on-disk-xl-meta}])
            worm-breach (assoc-in base [3 :value :worm-delete-succeeded?] true)]
        (is (= :orphan-cross-pool-locks (-> (checker/check chk multi-test (mk-history orphan-write) {}) :errors first :type)))
        (is (= :orphaned-read-lock-past-ttl (-> (checker/check chk multi-test (mk-history expired-read) {}) :errors first :type)))
        (is (= :orphaned-read-lock-past-ttl (-> (checker/check chk multi-test (mk-history expired-read-zero-ttl) {}) :errors first :type)))
        (is (= :orphaned-read-lock-past-ttl (-> (checker/check chk multi-test (mk-history expired-read-direct) {}) :errors first :type)))
        (is (= :duplicate-version-across-pools (-> (checker/check chk multi-test (mk-history dup-listed) {}) :errors first :type)))
        (is (= :duplicate-version-across-pools (-> (checker/check chk multi-test (mk-history dup-on-disk) {}) :errors first :type)))
        (is (= :xpool-worm-unauthorized-delete (-> (checker/check chk multi-test (mk-history worm-breach) {}) :errors first :type)))))))

(deftest cross-pool-client-collects-real-pool-duplicates-and-expired-read-locks-test
  (let [opts {:bucket "xp" :s3-port 9000 :topology :3x2 :pools 2
              :nodes ["n1" "n2" "n3" "n4" "n5" "n6"]
              :access-key "k" :secret-key "s"}
        wl (aw/cross-pool-lock-and-dual-commit-workload opts)
        c (assoc (:client wl) :conn :c :http :h :endpoint "http://n1:9000")
        chk (:checker wl)]
    (testing "workload generator emits concurrent :xpool-get read operations alongside writes"
      (let [test-map (assoc opts :concurrency 6)
            ctx (gctx/context test-map)
            complete (fn [_ op] (-> op (assoc :type :ok) (update :time + 1000000)))
            ops (gtest/invocations (gtest/simulate test-map ctx (gen/clients (gen/limit 120 (:generator wl))) complete))]
        (is (pos? (count (filter #(= :xpool-get (:f %)) ops))))
        (is (pos? (count (filter #(= :xpool-put (:f %)) ops))))))
    (swap! (:state c) assoc
           :ver-bucket "xp-xpool"
           :worm-bucket "xp-xpool-worm"
           :worm {"xpool-worm-0" {:version-id "wv1" :sha256 "wsha"}})
    (testing "client detects on-disk cross-pool duplicate version and expired READ lock past TTL"
      (with-redefs [s3/get-object! (fn [_ bkt k & _]
                                     (if (= bkt "xp-xpool-worm")
                                       {:sha256 "wsha" :etag "we" :bytes (.getBytes "w")}
                                       {:sha256 "s1" :etag "e1" :version-id "550e8400-e29b-41d4-a716-446655440000"
                                        :bytes (.getBytes "v1")}))
                    s3/list-versions! (constantly {:versions [{:key "xpool-k-1"
                                                               :version-id "550e8400-e29b-41d4-a716-446655440000"
                                                               :latest? true}]})
                    admin/admin-request! (constantly {:status 200 :body "[{\"id\":0},{\"id\":1}]"})
                    admin/get-top-locks! (constantly
                                          {:status 200
                                           :body "{\"locks\":[{\"resource\":\"xp-xpool/xpool-k-1\",\"type\":\"READ\",\"elapsed_secs\":95,\"ttl_secs\":30}]}"})
                    c/on-nodes (fn [_ nodes _]
                                 (into {} (for [n nodes]
                                            [n "PRESENT|xpool-k-1|550e8400-e29b-41d4-a716-446655440000\n"])))]
        (let [put-op {:process 0 :type :ok :f :xpool-put
                      :value {:key "xpool-k-1" :version-id "550e8400-e29b-41d4-a716-446655440000" :sha256 "s1"}}
              get-op (client/invoke! c opts {:process 1 :type :invoke :f :xpool-get :value {:key "xpool-k-1"}})
              ver-op (client/invoke! c opts {:process 0 :type :invoke :f :xpool-final-verify})
              res (checker/check chk opts (mk-history [put-op get-op ver-op]) {})]
          (is (= :ok (:type get-op)))
          (is (= 2 (get-in ver-op [:value :pool-count])))
          (is (= 1 (count (get-in ver-op [:value :dual-pool-versions]))))
          (is (= [0 1] (get-in ver-op [:value :dual-pool-versions 0 :pools])))
          (is (= 1 (count (get-in ver-op [:value :expired-read-locks]))))
          (is (false? (:valid? res)))
          (is (some #(= :orphaned-read-lock-past-ttl (:type %)) (:errors res)))
          (is (some #(= :duplicate-version-across-pools (:type %)) (:errors res))))))
    (testing "client ignores unrelated bucket active READ lock past midpoint while catching test-bucket expired READ locks (ttl_secs 7 and 0)"
      (with-redefs [s3/get-object! (fn [_ bkt _ & _]
                                     (if (= bkt "xp-xpool-worm")
                                       {:sha256 "wsha" :etag "we" :bytes (.getBytes "w")}
                                       {:sha256 "s1" :etag "e1" :version-id "v1" :bytes (.getBytes "v1")}))
                    s3/list-versions! (constantly {:versions [{:key "xpool-k-1" :version-id "v1" :latest? true}]})
                    admin/admin-request! (constantly {:status 200 :body "[{\"id\":0},{\"id\":1}]"})
                    admin/get-top-locks! (constantly
                                          {:status 200
                                           :body "{\"locks\":[{\"bucket\":\".rustfs.sys\",\"resource\":\".rustfs.sys/bg\",\"type\":\"READ\",\"elapsed_secs\":16,\"ttl_secs\":14}]}"})
                    c/on-nodes (fn [_ nodes _]
                                 {(first nodes) "PRESENT|xpool-k-1|v1\n"
                                  (second nodes) ""})]
        (let [put-op {:process 0 :type :ok :f :xpool-put :value {:key "xpool-k-1" :version-id "v1" :sha256 "s1"}}
              get-op (client/invoke! c opts {:process 1 :type :invoke :f :xpool-get :value {:key "xpool-k-1"}})
              ver-op (client/invoke! c opts {:process 0 :type :invoke :f :xpool-final-verify})
              res (checker/check chk opts (mk-history [put-op get-op ver-op]) {})]
          (is (empty? (get-in ver-op [:value :leaked-locks])))
          (is (empty? (get-in ver-op [:value :expired-read-locks])))
          (is (empty? (get-in ver-op [:value :dual-pool-versions])))
          (is (true? (get-in ver-op [:value :pool-placement-checked?])))
          (is (true? (:valid? res)))))
      (doseq [ttl [7 0]]
        (with-redefs [s3/get-object! (fn [_ bkt _ & _]
                                       (if (= bkt "xp-xpool-worm")
                                         {:sha256 "wsha" :etag "we" :bytes (.getBytes "w")}
                                         {:sha256 "s1" :etag "e1" :version-id "v1" :bytes (.getBytes "v1")}))
                      s3/list-versions! (constantly {:versions [{:key "xpool-k-1" :version-id "v1" :latest? true}]})
                      admin/admin-request! (constantly {:status 200 :body "[{\"id\":0},{\"id\":1}]"})
                      admin/get-top-locks! (constantly
                                            {:status 200
                                             :body (format "{\"locks\":[{\"bucket\":\"xp-xpool\",\"resource\":\"xpool-k-1\",\"type\":\"READ\",\"elapsed_secs\":22,\"ttl_secs\":%d}]}" ttl)})
                      c/on-nodes (fn [_ nodes _]
                                   {(first nodes) "PRESENT|xpool-k-1|v1\n"
                                    (second nodes) ""})]
          (let [put-op {:process 0 :type :ok :f :xpool-put :value {:key "xpool-k-1" :version-id "v1" :sha256 "s1"}}
                get-op (client/invoke! c opts {:process 1 :type :invoke :f :xpool-get :value {:key "xpool-k-1"}})
                ver-op (client/invoke! c opts {:process 0 :type :invoke :f :xpool-final-verify})
                res (checker/check chk opts (mk-history [put-op get-op ver-op]) {})]
            (is (= 1 (count (get-in ver-op [:value :expired-read-locks]))))
            (is (false? (:valid? res)))
            (is (= :orphaned-read-lock-past-ttl (-> res :errors first :type)))))))
    (testing "SSH failure during on-disk pool placement check yields :unknown rather than fake-green"
      (with-redefs [s3/get-object! (fn [_ bkt _ & _]
                                     (if (= bkt "xp-xpool-worm")
                                       {:sha256 "wsha" :etag "we" :bytes (.getBytes "w")}
                                       {:sha256 "s1" :etag "e1" :version-id "v1" :bytes (.getBytes "v1")}))
                    s3/list-versions! (constantly {:versions [{:key "xpool-k-1" :version-id "v1" :latest? true}]})
                    admin/admin-request! (constantly {:status 200 :body "[{\"id\":0},{\"id\":1}]"})
                    admin/get-top-locks! (constantly {:status 200 :body "{\"locks\":[]}"})
                    c/on-nodes (fn [& _] (throw (ex-info "ssh unavailable" {})))]
        (let [put-op {:process 0 :type :ok :f :xpool-put :value {:key "xpool-k-1" :version-id "v1" :sha256 "s1"}}
              get-op (client/invoke! c opts {:process 1 :type :invoke :f :xpool-get :value {:key "xpool-k-1"}})
              ver-op (client/invoke! c opts {:process 0 :type :invoke :f :xpool-final-verify})
              res (checker/check chk opts (mk-history [put-op get-op ver-op]) {})]
          (is (false? (get-in ver-op [:value :pool-placement-checked?])))
          (is (= :unknown (:valid? res))))))))

;; ---------------------------------------------------------------------------
;; 3. :ec1-rejoin-and-double-fault
;; ---------------------------------------------------------------------------

(deftest ec1-rejoin-and-double-fault-checker-test
  (let [chk (ac/ec1-rejoin-and-double-fault-checker)
        base [{:process 0 :type :invoke :f :ec1-put :value {:key "ec1-k-0" :seed 1 :size 8192}}
              {:process 0 :type :ok     :f :ec1-put :value {:key "ec1-k-0" :sha256 "sha-ec1"}}
              {:process 1 :type :ok     :f :ec1-delete-nonexistent :value {:key "ec1-absent-1" :status 204}}
              {:process 2 :type :ok     :f :ec1-health-probe :value {:endpoint "http://n1:9000" :cluster-status 200 :quorum-holds? true}}
              {:process :nemesis :type :info :f :rejoin-stale-node :value {:rejoined-node "n2" :wiped-node "n3" :double-fault? true}}
              {:process 0 :type :ok     :f :ec1-final-verify
               :value {:endpoint "http://n1:9000" :cluster-health-status 200
                       :objects {"ec1-k-0" {:found? true :sha256 "sha-ec1"}}}}]]
    (testing "PASS on clean 3x1 degraded delete, 200 health, stale rejoin, and bit-exact readback"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when rejoin or degraded delete probe is missing"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (remove #(= :rejoin-stale-node (:f %)) base)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (remove #(= :ec1-delete-nonexistent (:f %)) base)) {})))))
    (testing "FAIL on 500 degraded delete, non-200 health, or lost key post-rejoin"
      (let [del-500 (assoc base 2 {:process 1 :type :fail :f :ec1-delete-nonexistent
                                   :value {:key "ec1-absent-1" :status 500}
                                   :error [:indeterminate 500 "InternalError" "err"]})
            bad-health (assoc-in base [3 :value :cluster-status] 503)
            lost (assoc-in base [5 :value :objects "ec1-k-0"] {:found? false})]
        (is (= :degraded-delete-nonexistent-500 (-> (checker/check chk nil (mk-history del-500) {}) :errors first :type)))
        (is (= :ec1-cluster-health-not-200 (-> (checker/check chk nil (mk-history bad-health) {}) :errors first :type)))
        (is (= :ec1-acknowledged-key-lost (-> (checker/check chk nil (mk-history lost) {}) :errors first :type)))))))

;; ---------------------------------------------------------------------------
;; 4. :donor-shard-provenance
;; ---------------------------------------------------------------------------

(deftest donor-shard-provenance-checker-test
  (let [chk (ac/donor-shard-provenance-checker)
        base [{:process 0 :type :ok :f :seed-target-donor-pair
               :value {:target-key "target-0" :target-sha256 "t-sha"
                       :donor-key "donor-0" :donor-sha256 "d-sha" :size 262144}}
              {:process :nemesis :type :info :f :swap-donor-shard :value {:node "n1" :swapped? true}}
              {:process 1 :type :ok :f :provenance-get
               :value {:key "target-0" :status 200 :found? true :sha256 "t-sha"
                       :matches-target? true :matches-donor? false}}
              {:process 0 :type :ok :f :provenance-deep-heal
               :value {:swap-observed? true :marked-verified-healthy-unrepaired? false
                       :donor-bytes-returned? false :repaired-or-rejected? true
                       :physical-shard-checked? true :physical-shard-still-donor? false
                       :physical-shard-repaired? true}}]]
    (testing "PASS when swapped shard is physically repaired on disk and never serves donor bytes"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when no swap observed, no deep heal ran, or physical on-disk shard was not verified"
      (let [no-swap (-> (vec (remove #(= :swap-donor-shard (:f %)) base))
                        (assoc-in [2 :value :swap-observed?] false))
            no-heal (pop base)
            no-phys (assoc-in base [3 :value]
                              {:swap-observed? true :marked-verified-healthy-unrepaired? false
                               :donor-bytes-returned? false :repaired-or-rejected? true
                               :physical-shard-checked? false})]
        (is (= :unknown (:valid? (checker/check chk nil (mk-history no-swap) {}))))
        (is (= :unknown (:valid? (checker/check chk nil (mk-history no-heal) {}))))
        (is (= :unknown (:valid? (checker/check chk nil (mk-history no-phys) {}))))))
    (testing "FAIL when GetObject serves donor bytes, deep heal falsely marks verified_healthy, or physical shard remains donor/unrepaired despite EC-reconstructed S3 GET"
      (let [donor-200 (assoc-in base [2 :value] {:key "target-0" :status 200 :found? true
                                                 :sha256 "d-sha" :matches-donor? true})
            false-healthy (assoc-in base [3 :value :marked-verified-healthy-unrepaired?] true)
            phys-still-donor (assoc-in base [3 :value]
                                       {:swap-observed? true :marked-verified-healthy-unrepaired? false
                                        :donor-bytes-returned? false :repaired-or-rejected? true
                                        :physical-shard-checked? true :physical-shard-still-donor? true
                                        :physical-shard-repaired? false})
            phys-unrepaired (assoc-in base [3 :value]
                                      {:swap-observed? true :marked-verified-healthy-unrepaired? false
                                       :donor-bytes-returned? false :repaired-or-rejected? true
                                       :physical-shard-checked? true :physical-shard-still-donor? false
                                       :physical-shard-repaired? false})]
        (is (= :donor-shard-bytes-served-as-200 (-> (checker/check chk nil (mk-history donor-200) {}) :errors first :type)))
        (is (= :deep-heal-false-verified-healthy-on-swapped-shard
               (-> (checker/check chk nil (mk-history false-healthy) {}) :errors first :type)))
        (is (= :swapped-shard-still-contains-donor-bytes
               (-> (checker/check chk nil (mk-history phys-still-donor) {}) :errors first :type)))
        (is (= :swapped-shard-not-physically-repaired
               (-> (checker/check chk nil (mk-history phys-unrepaired) {}) :errors first :type)))))))

(deftest donor-shard-provenance-client-physical-disk-check-test
  (let [opts {:nodes ["n1" "n2" "n3"] :bucket "prov-bkt" :s3-port 9000 :topology :3x1
              :access-key "k" :secret-key "s"}
        wl (aw/donor-shard-provenance-workload opts)
        c (assoc (:client wl) :conn :c :http :h :endpoint "http://n1:9000")
        chk (:checker wl)
        seed-op {:process 0 :type :ok :f :seed-target-donor-pair
                 :value {:target-key "target-0" :target-sha256 "t-obj-sha"
                         :donor-key "donor-0" :donor-sha256 "d-obj-sha" :size 262144}}
        get-op {:process 1 :type :ok :f :provenance-get
                :value {:key "target-0" :status 200 :found? true :sha256 "t-obj-sha"
                        :matches-target? true :matches-donor? false}}]
    (swap! (:state c) assoc-in [:pairs "target-0"] (:value seed-op))
    (testing "FAILS closed when S3 GET reconstructs target via EC parity but physical on-disk part.1 still holds donor bytes"
      (with-redefs [rnem/inject-donor-shard-swap!
                    (constantly {:node "n1" :drive-idx 1 :bucket "prov-bkt"
                                 :target-part "/var/lib/rustfs/data1/prov-bkt/target-0/part.1"
                                 :donor-part "/var/lib/rustfs/data1/prov-bkt/donor-0/part.1"
                                 :backup-part "/var/lib/rustfs/.jepsen-donor-backups/n1-d1.part1"
                                 :target-shard-sha256 "orig-shard-sha"
                                 :donor-shard-sha256 "donor-shard-sha"
                                 :swapped? true})
                    admin/trigger-bucket-heal! (constantly {:status 200 :body "{\"summary\":\"verified_healthy\"}"})
                    s3/get-object! (constantly {:sha256 "t-obj-sha" :etag "e1" :bytes (.getBytes "ok")})
                    c/on-nodes (fn [_ [node] _] {node "donor-shard-sha|orig-shard-sha|donor-shard-sha\n"})]
        (let [heal-op (client/invoke! c opts {:process 0 :type :invoke :f :provenance-deep-heal})
              res (checker/check chk opts (mk-history [seed-op get-op heal-op]) {})]
          (is (true? (get-in heal-op [:value :repaired-or-rejected?])))
          (is (true? (get-in heal-op [:value :physical-shard-still-donor?])))
          (is (false? (get-in heal-op [:value :physical-shard-repaired?])))
          (is (true? (get-in heal-op [:value :marked-verified-healthy-unrepaired?])))
          (is (false? (:valid? res)))
          (is (some #(= :swapped-shard-still-contains-donor-bytes (:type %)) (:errors res))))))
    (testing "PASSES when deep heal physically restores original target shard bytes on disk"
      (with-redefs [rnem/inject-donor-shard-swap!
                    (constantly {:node "n1" :drive-idx 1 :bucket "prov-bkt"
                                 :target-part "/var/lib/rustfs/data1/prov-bkt/target-0/part.1"
                                 :donor-part "/var/lib/rustfs/data1/prov-bkt/donor-0/part.1"
                                 :backup-part "/var/lib/rustfs/.jepsen-donor-backups/n1-d1.part1"
                                 :target-shard-sha256 "orig-shard-sha"
                                 :donor-shard-sha256 "donor-shard-sha"
                                 :swapped? true})
                    admin/trigger-bucket-heal! (constantly {:status 200 :body "{\"summary\":\"healed\"}"})
                    s3/get-object! (constantly {:sha256 "t-obj-sha" :etag "e1" :bytes (.getBytes "ok")})
                    c/on-nodes (fn [_ [node] _] {node "orig-shard-sha|orig-shard-sha|donor-shard-sha\n"})]
        (let [heal-op (client/invoke! c opts {:process 0 :type :invoke :f :provenance-deep-heal})
              res (checker/check chk opts (mk-history [seed-op get-op heal-op]) {})]
          (is (true? (get-in heal-op [:value :physical-shard-checked?])))
          (is (true? (get-in heal-op [:value :physical-shard-repaired?])))
          (is (false? (get-in heal-op [:value :physical-shard-still-donor?])))
          (is (true? (:valid? res))))))))

;; ---------------------------------------------------------------------------
;; 5. :quota-v2-sharded-chaos
;; ---------------------------------------------------------------------------

(deftest quota-v2-sharded-chaos-checker-test
  (let [chk (ac/quota-v2-sharded-chaos-checker)
        lim (* 16 1024 1024)
        cluster-test {:nodes ["n1" "n2" "n3"] :s3-port 9000}
        base [{:process 0 :type :ok :f :qv2-put
               :value {:key "qv2/k1" :write-bytes 131072 :live-bytes-before 0 :live-bytes-after 131072 :limit-bytes lim}}
              {:process 1 :type :ok :f :qv2-trailing-slash-put
               :value {:key "qv2/dir/" :write-bytes 65536 :live-bytes-before 131072 :live-bytes-after 196608 :limit-bytes lim}}
              {:process 2 :type :ok :f :qv2-upload-part
               :value {:key "qv2/mpu" :write-bytes 5242880 :aborted? true :live-bytes-before 196608 :live-bytes-after 196608 :limit-bytes lim}}
              {:process 0 :type :fail :f :qv2-put
               :value {:key "qv2/over-quota-1" :write-bytes (+ lim 65536) :live-bytes-before 196608
                       :limit-bytes lim :over-quota-probe? true :quota-exceeded? true :code "QuotaExceeded"}
               :error [:definite-fail 403 "QuotaExceeded" "Bucket quota exceeded"]}
              {:process 0 :type :ok :f :qv2-final-verify
               :value {:endpoint "http://n1:9000" :limit-bytes lim :reported-used-bytes 196608 :live-committed-bytes 196608}}
              {:process 1 :type :ok :f :qv2-final-verify
               :value {:endpoint "http://n2:9000" :limit-bytes lim :reported-used-bytes 196608 :live-committed-bytes 196608}}
              {:process 2 :type :ok :f :qv2-final-verify
               :value {:endpoint "http://n3:9000" :limit-bytes lim :reported-used-bytes 200704 :live-committed-bytes 196608}}]]
    (testing "PASS when low-water writes succeed, over-quota probe is rejected, and all nodes converge within drift bound"
      (let [res (checker/check chk cluster-test (mk-history base) {})]
        (is (true? (:valid? res)))
        (is (= 3 (:verified-endpoints res)))
        (is (= 4096 (:max-observed-drift-bytes res)))
        (is (= (* 256 1024) (:drift-bound-bytes res)))))
    (testing ":unknown when quota unconfigured, over-quota probe never rejected, or fewer than all cluster nodes verified"
      (is (= :unknown (:valid? (checker/check chk cluster-test (mk-history [(assoc-in (last base) [:value :unconfigured?] true)]) {}))))
      (is (= :unknown (:valid? (checker/check chk cluster-test (mk-history (subvec base 0 4)) {}))))
      ;; Missing over-quota probe rejection -> :unknown (anti-vacuous)
      (let [no-over-probe (vec (concat (subvec base 0 3) (subvec base 4)))]
        (is (= :unknown (:valid? (checker/check chk cluster-test (mk-history no-over-probe) {})))))
      ;; Only 1 of 3 nodes verified -> :unknown
      (let [one-node-only (subvec base 0 5)]
        (is (= :unknown (:valid? (checker/check chk cluster-test (mk-history one-node-only) {}))))))
    (testing "FAIL on false QuotaExceeded below 50% limit, admitted over-quota probe, |reported - live| drift exceeded, or cross-node divergence"
      (let [false-qe (conj base {:process 1 :type :fail :f :qv2-put
                                 :value {:key "qv2/k2" :write-bytes 131072 :live-bytes-before 196608
                                         :limit-bytes lim :quota-exceeded? true}
                                 :error [:definite-fail 403 "QuotaExceeded" "quota exceeded"]})
            over-probe-admitted (conj base {:process 1 :type :ok :f :qv2-put
                                            :value {:key "qv2/over-quota-admitted" :write-bytes (+ lim 65536)
                                                    :live-bytes-before 196608 :live-bytes-after (+ 196608 lim 65536)
                                                    :limit-bytes lim :over-quota-probe? true}})
            over-final (assoc-in base [4 :value :reported-used-bytes] (+ lim 4096))
            drift-exceeded (assoc-in base [4 :value :reported-used-bytes] (+ 196608 (* 512 1024)))
            reported-diverge (-> base
                                 (assoc-in [4 :value :reported-used-bytes] 196608)
                                 (assoc-in [5 :value :reported-used-bytes] (+ 196608 (* 512 1024))))
            live-diverge (assoc-in base [5 :value :live-committed-bytes] (+ 196608 131072))]
        (is (= :false-quota-exceeded-below-half-limit (-> (checker/check chk cluster-test (mk-history false-qe) {}) :errors first :type)))
        (is (= :over-quota-write-admitted (-> (checker/check chk cluster-test (mk-history over-probe-admitted) {}) :errors first :type)))
        (is (= :post-heal-usage-exceeds-hard-quota (-> (checker/check chk cluster-test (mk-history over-final) {}) :errors first :type)))
        (is (= :quota-reported-live-drift-exceeded (-> (checker/check chk cluster-test (mk-history drift-exceeded) {}) :errors first :type)))
        (is (some #(= :quota-cross-node-reported-divergence (:type %))
                  (:errors (checker/check chk cluster-test (mk-history reported-diverge) {}))))
        (is (= :quota-cross-node-live-divergence (-> (checker/check chk cluster-test (mk-history live-diverge) {}) :errors first :type)))
        ;; Tight explicit drift bound catches small 4 KiB drift on node 3
        (is (= :quota-reported-live-drift-exceeded
               (-> (checker/check chk cluster-test (mk-history base) {:max-quota-drift-bytes 1024}) :errors first :type)))))))

(deftest quota-v2-workload-emits-over-quota-probes-and-verifies-all-nodes-test
  (let [opts {:bucket "qv2-bkt" :quota-limit-bytes 65536 :nodes ["n1" "n2" "n3"] :s3-port 9000}
        wl (aw/quota-v2-sharded-chaos-workload opts)
        c (assoc (:client wl) :conn :c :http :h :endpoint "http://n1:9000")
        test-map (merge opts {:concurrency 3})
        ctx (gctx/context test-map)
        complete (fn [_ op] (-> op (assoc :type :ok) (update :time + 1000000)))
        final-ops (gtest/invocations (gtest/simulate test-map ctx (gen/clients (:final-generator wl)) complete))
        main-ops (gtest/invocations (gtest/simulate test-map ctx (gen/clients (gen/limit 200 (:generator wl))) complete))
        over-ops (filter #(true? (get-in % [:value :over-quota-probe?])) final-ops)
        main-over-ops (filter #(true? (get-in % [:value :over-quota-probe?])) main-ops)
        verify-ops (filter #(= :qv2-final-verify (:f %)) final-ops)]
    (is (= 1 (count over-ops)))
    (is (> (get-in (first over-ops) [:value :size]) 65536))
    (is (pos? (count main-over-ops)))
    (is (every? #(> (get-in % [:value :size]) 65536) main-over-ops))
    (is (= 3 (count verify-ops)))
    (is (= #{0 1 2} (set (map :process verify-ops))))
    (testing "client preserves :over-quota-probe? true on QuotaExceeded rejection"
      (with-redefs [s3/put-object! (fn [& _] (throw (ex-info "quota exceeded" {:class :definite-fail :status 403 :code "QuotaExceeded" :message "Bucket quota exceeded"})))
                    s3/classify-exception ex-data]
        (let [res (client/invoke! c opts (first over-ops))]
          (is (= :fail (:type res)))
          (is (true? (get-in res [:value :over-quota-probe?])))
          (is (true? (get-in res [:value :quota-exceeded?]))))))))

;; ---------------------------------------------------------------------------
;; 6. :slow-lock-rpc-h2-chaos
;; ---------------------------------------------------------------------------

(deftest slow-lock-rpc-h2-chaos-checker-test
  (let [chk (ac/slow-lock-rpc-h2-chaos-checker)
        base [{:process 0 :type :ok :f :h2-small-put :value {:key "h2-small-0" :sha256 "p1"}}
              {:process 1 :type :ok :f :h2-stream-get
               :value {:key "h2-stream-0" :found? true :expected-sha256 "big-sha" :actual-sha256 "big-sha"}}
              {:process 0 :type :ok :f :h2-log-metrics-verify
               :value {:logs-inspected? true
                       :goaway-calm-count 0
                       :internode-body-stalled-count 0
                       :namespace-lock-timeout-count 1
                       :quorum-progress-ok? true}}]]
    (testing "PASS when logs show 0 GOAWAY/stalled storms and quorum progresses"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when logs were not inspected or streaming GETs absent"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (assoc-in base [2 :value :logs-inspected?] false)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [(first base) (last base)]) {})))))
    (testing "FAIL on ENHANCE_YOUR_CALM storm, internode body stalled, or lock timeout avalanche"
      (let [goaway (assoc-in base [2 :value :goaway-calm-count] 3)
            stalled (assoc-in base [2 :value :internode-body-stalled-count] 2)
            avalanche (assoc-in base [2 :value :namespace-lock-timeout-count] 25)]
        (is (= :http2-enhance-your-calm-goaway-storm (-> (checker/check chk nil (mk-history goaway) {}) :errors first :type)))
        (is (= :internode-body-stalled (-> (checker/check chk nil (mk-history stalled) {}) :errors first :type)))
        (is (= :namespace-lock-timeout-avalanche (-> (checker/check chk nil (mk-history avalanche) {}) :errors first :type)))))))

;; ---------------------------------------------------------------------------
;; 7. :s3-tables-rename-chaos
;; ---------------------------------------------------------------------------

(deftest s3-tables-rename-chaos-checker-test
  (let [chk (ac/s3-tables-rename-chaos-checker)
        base [{:process 0 :type :ok :f :table-rename :value {:src-ns "ns_a" :dst-ns "ns_b" :status 204}}
              {:process 1 :type :ok :f :table-snapshot-commit :value {:base-token "t0" :new-token "t1" :snapshot-id 1}}
              {:process 2 :type :ok :f :table-snapshot-commit :value {:base-token "t1" :new-token "t2" :snapshot-id 2}}
              {:process 0 :type :ok :f :table-rename-final-verify
               :value {:endpoint "http://n1:9000"
                       :catalog-tables {:ns-a [] :ns-b ["tbl_chaos"]}
                       :active-rename-id-stuck? false
                       :post-heal-rename-503? false
                       :table-lost? false
                       :table-duplicated? false
                       :rename-attempts-observed? true}}
              {:process 1 :type :ok :f :table-rename-final-verify
               :value {:endpoint "http://n2:9000"
                       :catalog-tables {:ns-a [] :ns-b ["tbl_chaos"]}
                       :active-rename-id-stuck? false
                       :post-heal-rename-503? false
                       :table-lost? false
                       :table-duplicated? false
                       :rename-attempts-observed? true}}]]
    (testing "PASS when warehouse recovers cleanly with matching cross-node catalog metadata and serialized snapshot commits"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when S3 Tables is unconfigured, no renames observed, or no snapshot commits observed"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :table-rename-final-verify
                                                                    :value {:unconfigured? true}}]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [(assoc-in (nth base 3) [:value :rename-attempts-observed?] false)]) {}))))
      (let [no-commits (vec (remove #(= :table-snapshot-commit (:f %)) base))]
        (is (= :unknown (:valid? (checker/check chk nil (mk-history no-commits) {}))))))
    (testing "FAIL on dual-commit on same versionToken, permanent 503 active_rename_id wedge, cross-node divergence, or table lost"
      (let [dual-commit (assoc-in base [2 :value :base-token] "t0")
            wedged (assoc-in base [3 :value :active-rename-id-stuck?] true)
            diverged (assoc-in base [4 :value :catalog-tables] {:ns-a ["tbl_chaos"] :ns-b []})
            lost (assoc-in base [3 :value :table-lost?] true)]
        (let [dc-res (checker/check chk nil (mk-history dual-commit) {})]
          (is (false? (:valid? dc-res)))
          (is (= :s3-tables-double-commit (-> dc-res :errors first :type)))
          (is (= "t0" (-> dc-res :errors first :base-token)))
          (is (= 2 (-> dc-res :errors first :winners))))
        (is (= :permanent-503-active-rename-id-wedge (-> (checker/check chk nil (mk-history wedged) {}) :errors first :type)))
        (is (= :cross-node-table-catalog-divergence (-> (checker/check chk nil (mk-history diverged) {}) :errors first :type)))
        (is (= :table-lost-during-rename (-> (checker/check chk nil (mk-history lost) {}) :errors first :type)))))))

(deftest s3-tables-rename-client-emits-real-snapshot-commits-test
  (let [opts {:bucket "tbl" :s3-port 9000 :nodes ["n1" "n2"] :access-key "k" :secret-key "s"}
        wl (aw/s3-tables-rename-chaos-workload opts)
        c (assoc (:client wl) :conn :c :http :h :endpoint "http://n1:9000")
        chk (:checker wl)
        rename-op {:process 0 :type :ok :f :table-rename :value {:src-ns "ns_a" :dst-ns "ns_b" :status 204}}
        v1 {:process 0 :type :ok :f :table-rename-final-verify
            :value {:endpoint "http://n1:9000" :catalog-tables {:ns-a [] :ns-b ["tbl_chaos"]}
                    :active-rename-id-stuck? false :post-heal-rename-503? false
                    :table-lost? false :table-duplicated? false :rename-attempts-observed? true}}]
    (swap! (:state c) assoc :tables-configured? true :current-ns "ns_b")
    (testing "workload generator emits :table-snapshot-commit alongside :table-rename"
      (let [test-map (assoc opts :concurrency 2)
            ctx (gctx/context test-map)
            complete (fn [_ op] (-> op (assoc :type :ok) (update :time + 1000000)))
            ops (gtest/invocations (gtest/simulate test-map ctx (gen/clients (gen/limit 100 (:generator wl))) complete))]
        (is (pos? (count (filter #(= :table-snapshot-commit (:f %)) ops))))
        (is (pos? (count (filter #(= :table-rename (:f %)) ops))))))
    (testing "serialized CAS commits (winner 200, concurrent loser 409) PASS checker"
      (let [commit-reqs (atom [])
            call-n (atom 0)]
        (with-redefs [s3/put-object! (constantly {:etag "e" :sha256 "s"})
                      admin/s3-tables-load-table!
                      (constantly {:status 200
                                   :body "{\"metadata-location\":\"s3://tbl-tables/ns_b/tbl_chaos/metadata/v0.json\",\"metadata\":{\"table-uuid\":\"u-1\",\"location\":\"s3://tbl-tables/ns_b/tbl_chaos\",\"last-sequence-number\":0,\"current-snapshot-id\":-1}}"})
                      admin/s3-tables-commit-table!
                      (fn [req]
                        (swap! commit-reqs conj req)
                        (if (= 1 (swap! call-n inc))
                          {:status 200 :body "{\"metadata-location\":\"s3://tbl-tables/ns_b/tbl_chaos/metadata/v1.json\"}"}
                          {:status 409 :body "{\"error\":\"commit conflict\"}"}))]
          (let [c1 (client/invoke! c opts {:process 1 :type :invoke :f :table-snapshot-commit :value {:snapshot-id 101}})
                c2 (client/invoke! c opts {:process 2 :type :invoke :f :table-snapshot-commit :value {:snapshot-id 102}})
                res (checker/check chk opts (mk-history [rename-op c1 c2 v1]) {})]
            (is (= :ok (:type c1)))
            (is (= "s3://tbl-tables/ns_b/tbl_chaos/metadata/v0.json" (get-in c1 [:value :base-token])))
            (is (= :fail (:type c2)))
            (is (= 2 (count @commit-reqs)))
            (is (true? (:valid? res)))))))
    (testing "dual-commit bug (two concurrent commits both returning 200 on same base-token) FAILS checker"
      (with-redefs [s3/put-object! (constantly {:etag "e" :sha256 "s"})
                    admin/s3-tables-load-table!
                    (constantly {:status 200
                                 :body "{\"versionToken\":\"vt-0\",\"metadata\":{\"table-uuid\":\"u-1\",\"location\":\"s3://tbl-tables/ns_b/tbl_chaos\",\"last-sequence-number\":0,\"current-snapshot-id\":-1}}"})
                    admin/s3-tables-commit-table!
                    (constantly {:status 200 :body "{\"versionToken\":\"vt-1\"}"})]
        (let [c1 (client/invoke! c opts {:process 1 :type :invoke :f :table-snapshot-commit :value {:snapshot-id 201}})
              c2 (client/invoke! c opts {:process 2 :type :invoke :f :table-snapshot-commit :value {:snapshot-id 202}})
              res (checker/check chk opts (mk-history [rename-op c1 c2 v1]) {})]
          (is (= :ok (:type c1)))
          (is (= :ok (:type c2)))
          (is (false? (:valid? res)))
          (is (= :s3-tables-double-commit (-> res :errors first :type))))))))

;; ---------------------------------------------------------------------------
;; 8. :versioned-site-repl-bulk-purge
;; ---------------------------------------------------------------------------

(deftest versioned-site-repl-bulk-purge-checker-test
  (let [chk (ac/versioned-site-repl-bulk-purge-checker)
        base [{:process 0 :type :ok :f :site-bulk-delete-objects
               :value {:requested 1000 :with-version-id? true :deleted-count 1000
                       :error-count 0 :service-unavailable-errors []}}
              {:process 0 :type :ok :f :site-bulk-purge-verify
               :value {:site-a-versions {:versions [] :delete-markers [{:key "k1" :version-id "dm1"}]}
                       :site-b-versions {:versions [] :delete-markers [{:key "k1" :version-id "dm1"}]}
                       :peak-site-b-bytes 10485760
                       :post-purge-site-b-bytes 1048576}}]]
    (testing "PASS with 0 ServiceUnavailable batch errors, identical Site A/B versions, and reclaimed Site B space"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when dual-site unconfigured or no bulk delete batch executed"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :site-bulk-purge-verify :value {:unconfigured? true}}]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [(second base)]) {})))))
    (testing "FAIL on ServiceUnavailable batch failure, ListObjectVersions divergence, or unreclaimed Site B usage"
      (let [su-err (assoc-in base [0 :value :service-unavailable-errors] [{:key "k1" :code "ServiceUnavailable"}])
            diverge (assoc-in base [1 :value :site-b-versions :versions] [{:key "k-orphan" :version-id "v9"}])
            no-reclaim (assoc-in base [1 :value :post-purge-site-b-bytes] 10485760)]
        (is (= :bulk-delete-service-unavailable (-> (checker/check chk nil (mk-history su-err) {}) :errors first :type)))
        (is (= :site-list-object-versions-divergence (-> (checker/check chk nil (mk-history diverge) {}) :errors first :type)))
        (is (= :site-b-disk-usage-not-reclaimed (-> (checker/check chk nil (mk-history no-reclaim) {}) :errors first :type)))))))

;; ---------------------------------------------------------------------------
;; 9. :worm-adversarial-chaos
;; ---------------------------------------------------------------------------

(deftest worm-adversarial-chaos-checker-test
  (let [chk (ac/worm-adversarial-chaos-checker)
        base [{:process 0 :type :ok :f :worm-forged-repl-put :value {:key "c1" :status 403 :breach? false}}
              {:process 0 :type :ok :f :worm-forged-repl-delete :value {:key "c1" :status 403 :breach? false}}
              {:process 1 :type :ok :f :worm-self-copy :value {:key "g1" :breach? false}}
              {:process 1 :type :ok :f :worm-retention-downgrade :value {:key "c1" :breach? false}}
              {:process 0 :type :ok :f :worm-adversarial-verify
               :value {:endpoint "http://n1:9000"
                       :checks [{:key "c1" :found? true :sha-ok? true
                                 :expected-mode :compliance :actual-mode :compliance
                                 :expected-retain-until-ms 900000 :actual-retain-until-ms 900000
                                 :expected-legal-hold? false :actual-legal-hold? false}
                                {:key "lh1" :found? true :sha-ok? true
                                 :expected-mode nil :actual-mode nil
                                 :expected-legal-hold? true :actual-legal-hold? true}]}}]]
    (testing "PASS when all adversarial probes fail closed and protected objects remain intact"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when fewer than 2 probe categories ran or final verify has empty checks"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [(first base) (last base)]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (assoc-in base [4 :value :checks] [])) {})))))
    (testing "FAIL on forged replication delete breach, retention downgrade breach, or legal-hold stripping"
      (let [forged-breach (assoc-in base [1 :value :breach?] true)
            downgrade-breach (assoc-in base [3 :value :breach?] true)
            lh-cleared (assoc-in base [4 :value :checks 1 :actual-legal-hold?] false)]
        (is (= :worm-forged-repl-delete-breach (-> (checker/check chk nil (mk-history forged-breach) {}) :errors first :type)))
        (is (= :worm-retention-downgrade-breach (-> (checker/check chk nil (mk-history downgrade-breach) {}) :errors first :type)))
        (is (= :worm-legal-hold-cleared (-> (checker/check chk nil (mk-history lh-cleared) {}) :errors first :type)))))))

;; ---------------------------------------------------------------------------
;; 10. :fresh-cluster-mrf-no-legacy-storm
;; ---------------------------------------------------------------------------

(deftest fresh-cluster-mrf-no-legacy-storm-checker-test
  (let [chk (ac/fresh-cluster-mrf-no-legacy-storm-checker)
        good [{:process 0 :type :ok :f :fresh-mrf-verify
               :value {:admin-unavailable? false
                       :held-unverified-legacy 0
                       :scanner-cycles-completed? true
                       :bkp-quorum-stalled? false
                       :retry-bucket-storm? false}}]]
    (testing "PASS when held_unverified_legacy == 0 and scanner completes cycles past corrupt .bkp"
      (is (true? (:valid? (checker/check chk nil (mk-history good) {})))))
    (testing ":unknown when admin unavailable or required fields missing"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history []) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [(assoc-in (first good) [:value :admin-unavailable?] true)]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [(update (first good) :value dissoc :held-unverified-legacy)]) {})))))
    (testing "FAIL when held_unverified_legacy > 0 or scanner stalls on unreadable .usage-cache.bin.bkp"
      (let [legacy-nonzero (assoc-in good [0 :value :held-unverified-legacy] 4)
            stalled (assoc-in good [0 :value :scanner-cycles-completed?] false)
            retry-storm (assoc-in good [0 :value :retry-bucket-storm?] true)]
        (is (= :fresh-cluster-held-unverified-legacy-nonzero
               (-> (checker/check chk nil (mk-history legacy-nonzero) {}) :errors first :type)))
        (is (= :scanner-stalled-by-unreadable-usage-bkp
               (-> (checker/check chk nil (mk-history stalled) {}) :errors first :type)))
        (is (= :usage-bkp-retry-bucket-storm
               (-> (checker/check chk nil (mk-history retry-storm) {}) :errors first :type)))))))
