(ns rustfs.jepsen.checker-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.history :as h]
            [knossos.linear :as linear]
            [knossos.search :as search]
            [rustfs.jepsen.advanced-checkers :as acheck]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.scanner-checkers :as scheck]
            [rustfs.jepsen.workloads :as workloads]))

(defn- mk-history
  [ops]
  (h/history
   (map-indexed (fn [idx op]
                  (merge {:index idx :time (* idx 1000000)} op))
                ops)))

(deftest nemesis-exception-makes-the-fault-campaign-inconclusive
  (let [chk (rcheck/nemesis-exceptions-checker)
        fault {:process :nemesis :type :info :f :fail-drive}
        error {:cause "cannot change drive mode"}
        failed-heal (assoc fault :f :restore-drive :exception error :error (:cause error))]
    (is (true? (:valid? (checker/check chk nil (mk-history []) {}))))
    (is (true? (:valid? (checker/check chk nil (mk-history [fault]) {}))))
    (is (true? (:valid? (checker/check chk nil (mk-history [(assoc fault :process 0 :exception error)]) {}))))
    (let [result (checker/check chk nil (mk-history [fault failed-heal]) {})]
      (is (= :unknown (:valid? result)))
      (is (= 1 (:error-count result)))
      (is (= [{:index 1 :f :restore-drive :error "cannot change drive mode"}]
             (:errors result)))
      (is (false? (checker/merge-valid [false (:valid? result)]))))))

(deftest knossos-s3-register-linearizability-test
  (let [chk (rcheck/linearizable-register-checker)]
    (testing "accepts a valid linearizable PUT -> GET -> CAS -> DELETE history"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :write :value 1}
                   {:process 0 :type :ok     :f :write :value 1}
                   {:process 1 :type :invoke :f :read  :value nil}
                   {:process 1 :type :ok     :f :read  :value 1}
                   {:process 0 :type :invoke :f :cas   :value [1 2]}
                   {:process 0 :type :ok     :f :cas   :value [1 2]}
                   {:process 1 :type :invoke :f :read  :value nil}
                   {:process 1 :type :ok     :f :read  :value 2}
                   {:process 0 :type :invoke :f :delete :value nil}
                   {:process 0 :type :ok     :f :delete :value nil}
                   {:process 1 :type :invoke :f :read  :value nil}
                   {:process 1 :type :ok     :f :read  :value nil}])]
        (is (true? (:valid? (checker/check chk nil hist {}))))))

    (testing "rejects a stale read after an acknowledged overwrite"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :write :value 1}
                   {:process 0 :type :ok     :f :write :value 1}
                   {:process 0 :type :invoke :f :write :value 2}
                   {:process 0 :type :ok     :f :write :value 2}
                   {:process 1 :type :invoke :f :read  :value nil}
                   {:process 1 :type :ok     :f :read  :value 1}])]
        (is (false? (:valid? (checker/check chk nil hist {}))))))

    (testing "rejects concurrent double-success CAS from same expected value"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :write :value 1}
                   {:process 0 :type :ok     :f :write :value 1}
                   {:process 1 :type :invoke :f :cas   :value [1 2]}
                   {:process 2 :type :invoke :f :cas   :value [1 3]}
                   {:process 1 :type :ok     :f :cas   :value [1 2]}
                   {:process 2 :type :ok     :f :cas   :value [1 3]}])]
        (is (false? (:valid? (checker/check chk nil hist {}))))))))

(deftest register-evidence-and-bounded-per-key-analysis
  (let [chk (rcheck/register-conditional-coverage-checker)
        create {:process 0 :type :ok :f :cas :register-probe :create :value [nil -1]}
        conflict {:process 1 :type :fail :f :cas :register-probe :conflict :value [nil -2]
                  :error [:precondition 412 "PreconditionFailed"]}
        replace {:process 2 :type :ok :f :cas :register-probe :replace :value [-1 -3]}]
    (is (= :unknown (:valid? (checker/check chk nil (mk-history [create replace]) {}))))
    (is (true? (:valid? (checker/check chk nil (mk-history [create conflict replace]) {}))))
    (is (false? (:valid? (checker/check chk nil (mk-history [create (assoc conflict :type :ok) replace]) {}))))
    (is (= :unknown (:valid? (checker/check (rcheck/operation-stats-checker) nil (mk-history [conflict]) {})))))
  (let [history (mk-history [{:process 0 :type :invoke :f :write :register-key "a" :value 1}
                            {:process 0 :type :ok :f :write :register-key "a" :value 1}
                            {:process 0 :type :invoke :f :read :register-key "b"}
                            {:process 0 :type :ok :f :read :register-key "b" :value nil}])
        chk (rcheck/linearizable-register-checker)
        aborts (atom [])
        searched (atom [])]
    (is (true? (:valid? (checker/check chk nil history {}))))
    (with-redefs [linear/start-analysis (fn [_ his] (set (map :register-key his)))
                  search/run (fn [keys opts]
                               (swap! searched conj [keys (:time-limit opts)])
                               {:valid? :unknown :cause :timeout})
                  search/abort! (fn [keys _] (swap! aborts conj keys))
                  search/results (fn [& _] nil)]
      (is (= :unknown (:valid? (checker/check chk nil history {}))))
      (is (= #{[#{"a"} 5000] [#{"b"} 5000]} (set @searched)))
      (is (= #{#{"a"} #{"b"}} (set @aborts))))))

(deftest elle-list-append-checker-test
  (let [chk (rcheck/elle-append-checker)]
    (testing "accepts a valid strictly serializable append history"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :txn :value [[:append 0 1]]}
                   {:process 0 :type :ok     :f :txn :value [[:append 0 1]]}
                   {:process 1 :type :invoke :f :txn :value [[:append 0 2]]}
                   {:process 1 :type :ok     :f :txn :value [[:append 0 2]]}
                   {:process 2 :type :invoke :f :txn :value [[:r 0 nil]]}
                   {:process 2 :type :ok     :f :txn :value [[:r 0 [1 2]]]}])]
        (is (true? (:valid? (checker/check chk nil hist {}))))))

    (testing "rejects an aborted read (G1a) anomaly"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :txn :value [[:append 0 1]]}
                   {:process 0 :type :fail   :f :txn :value [[:append 0 1]]}
                   {:process 1 :type :invoke :f :txn :value [[:r 0 nil]]}
                   {:process 1 :type :ok     :f :txn :value [[:r 0 [1]]]}])]
        (is (false? (:valid? (checker/check chk nil hist {}))))))))

(deftest versioned-multipart-and-list-checkers-test
  (testing "versioned checker accepts durable versions and rejects lost version"
    (let [chk (rcheck/versioned-checker)
          good (mk-history
                [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                 {:process 1 :type :ok :f :get-version :value {:key "ver-0" :version-id "v1" :found? true :sha256 "aaa"}}
                 {:process 0 :type :ok :f :final-list-versions :value {:versions [{:key "ver-0" :version-id "v1"}]}}])
          bad (mk-history
               [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                {:process 1 :type :ok :f :get-version :value {:key "ver-0" :version-id "v1" :found? false}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil bad {}))))))

  (testing "versioned checker rejects reused version ids and a current object left behind a delete marker"
    (let [chk (rcheck/versioned-checker)
          dup (mk-history
               [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                {:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "bbb"}}
                {:process 0 :type :ok :f :final-list-versions
                 :value {:versions [{:key "ver-0" :version-id "v1"}] :delete-markers []}}])
          marker (mk-history
                  [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                   {:process 0 :type :ok :f :delete-marker :value {:key "ver-0" :version-id "dm1" :delete-marker? true}}
                   {:process 1 :type :ok :f :get-version :value {:key "ver-0" :version-id "v1" :found? true :sha256 "aaa"}}
                   {:process 1 :type :ok :f :final-get-current :value {:key "ver-0" :found? true :sha256 "aaa"}}
                   {:process 0 :type :ok :f :final-list-versions
                    :value {:versions [{:key "ver-0" :version-id "v1"}]
                            :delete-markers [{:key "ver-0" :version-id "dm1"}]}}])
          hidden (mk-history
                  [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                   {:process 0 :type :ok :f :delete-marker :value {:key "ver-0" :version-id "dm1" :delete-marker? true}}
                   {:process 1 :type :ok :f :final-get-current :value {:key "ver-0" :found? false}}
                   {:process 0 :type :ok :f :final-list-versions
                    :value {:versions [{:key "ver-0" :version-id "v1"}]
                            :delete-markers [{:key "ver-0" :version-id "dm1"}]}}])]
      (is (false? (:valid? (checker/check chk nil dup {}))))
      (is (false? (:valid? (checker/check chk nil marker {}))))
      (is (true? (:valid? (checker/check chk nil hidden {}))))))

  (testing "an indeterminate delete marker may hide the current object without failing the run"
    (let [chk (rcheck/versioned-checker)
          hist (mk-history
                [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                 {:process 1 :type :info :f :delete-marker :value {:key "ver-0"}}
                 {:process 1 :type :ok :f :final-get-current :value {:key "ver-0" :found? false}}
                 {:process 0 :type :ok :f :final-list-versions
                  :value {:versions [{:key "ver-0" :version-id "v1"}] :delete-markers []}}])]
      (is (true? (:valid? (checker/check chk nil hist {}))))))

  (testing "multipart checker accepts full assembly and rejects partial/corrupt bytes"
    (let [chk (rcheck/multipart-checker)
          good (mk-history
                [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                 {:process 0 :type :ok     :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                 {:process 1 :type :ok     :f :final-get          :value {:key "mp-0" :found? true :sha256 "fullhash"}}])
          bad (mk-history
               [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                {:process 1 :type :ok     :f :get-object         :value {:key "mp-0" :found? true :sha256 "partial-garbage"}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil bad {}))))))

  (testing "multipart checker rejects a definitely failed complete that becomes visible, and a final read of an older assembly"
    (let [chk (rcheck/multipart-checker)
          failed (mk-history
                  [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                   {:process 0 :type :fail   :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"} :error [:definite-fail 400 "EntityTooSmall" "too small"]}
                   {:process 1 :type :ok     :f :get-object         :value {:key "mp-0" :found? true :sha256 "fullhash"}}])
          stale (mk-history
                 [{:process 0 :type :ok :f :complete-multipart :value {:key "mp-0" :expected-sha256 "old"}}
                  {:process 0 :type :ok :f :complete-multipart :value {:key "mp-0" :expected-sha256 "new"}}
                  {:process 1 :type :ok :f :final-get          :value {:key "mp-0" :found? true :sha256 "old"}}])]
      (is (false? (:valid? (checker/check chk nil failed {}))))
      (is (false? (:valid? (checker/check chk nil stale {}))))))

  (testing "list-consistency checker detects missing committed keys and phantom keys"
    (let [chk (rcheck/list-consistency-checker)
          good (mk-history
                [{:process 0 :type :ok :f :put :value {:key "list-k-1" :sha256 "h1"}}
                 {:process 0 :type :ok :f :put :value {:key "list-k-2" :sha256 "h2"}}
                 {:process 0 :type :ok :f :delete :value {:key "list-k-2"}}
                 {:process 1 :type :ok :f :final-list :value [{:key "list-k-1"}]}])
          missing (mk-history
                   [{:process 0 :type :ok :f :put :value {:key "list-k-1" :sha256 "h1"}}
                    {:process 1 :type :ok :f :final-list :value []}])
          phantom (mk-history
                   [{:process 0 :type :ok :f :put :value {:key "list-k-1" :sha256 "h1"}}
                    {:process 1 :type :ok :f :final-list :value [{:key "list-k-1"} {:key "ghost"}]}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil missing {}))))
      (is (false? (:valid? (checker/check chk nil phantom {}))))))

  (testing "list-consistency checker rejects a definitely failed put that is listed"
    (let [chk (rcheck/list-consistency-checker)
          failed-visible (mk-history
                          [{:process 0 :type :invoke :f :put :value {:key "list-k-9" :sha256 "h"}}
                           {:process 0 :type :fail   :f :put :value {:key "list-k-9" :sha256 "h"}
                            :error [:definite-fail 400 "InvalidArgument" "no"]}
                           {:process 1 :type :ok :f :final-list :value [{:key "list-k-9"}]}])]
      (is (false? (:valid? (checker/check chk nil failed-visible {}))))))

  (testing "conditional-write checker rejects NotImplemented instead of a vacuous pass"
    (let [chk (rcheck/conditional-write-checker :cas)
          unsupported (mk-history
                       [{:process 0 :type :invoke :f :cas :value [nil 1]}
                        {:process 0 :type :fail :f :cas :value [nil 1]
                         :error [:definite-fail 501 "NotImplemented" "conditional writes"]}])
          conflict (mk-history
                    [{:process 0 :type :invoke :f :cas :value [1 2]}
                     {:process 0 :type :fail :f :cas :value [1 2]
                      :error [:precondition 412 "PreconditionFailed" "mismatch"]}])]
      (is (false? (:valid? (checker/check chk nil unsupported {}))))
      (is (true? (:valid? (checker/check chk nil conflict {})))))))

(deftest multipart-checker-attaches-assemblies-to-their-key-and-invocation
  (let [chk (rcheck/multipart-checker)
        complete {:process 0 :f :complete-multipart
                  :value {:key "mp-0" :expected-sha256 "full"}}
        read {:process 1 :type :ok :f :get-object
              :value {:key "mp-0" :found? true :sha256 "full"}}]
    (testing "a full assembly for a different key is still corruption"
      (let [hist (mk-history [(assoc complete :type :invoke)
                              (assoc complete :type :ok)
                              (assoc-in read [:value :key] "mp-1")])]
        (is (false? (:valid? (checker/check chk nil hist {}))))))
    (testing "an assembly invoked after the read cannot explain it"
      (let [hist (mk-history [read (assoc complete :type :invoke) (assoc complete :type :ok)])]
        (is (false? (:valid? (checker/check chk nil hist {}))))))))

(deftest multipart-checker-requires-post-heal-evidence-for-every-acknowledged-key
  (let [chk (rcheck/multipart-checker)
        complete {:process 0 :f :complete-multipart
                  :value {:key "mp-0" :expected-sha256 "full"}}
        final-get {:process 1 :type :ok :f :final-get
                   :value {:key "mp-0" :found? true :sha256 "full"}}]
    (testing "a successful final GET of another key is insufficient"
      (let [hist (mk-history [(assoc complete :type :invoke)
                              (assoc complete :type :ok)
                              (assoc final-get :value {:key "mp-1" :found? false})])
            result (checker/check chk nil hist {})]
        (is (= :unknown (:valid? result)))
        (is (= ["mp-0"] (:missing-final-gets result)))))
    (testing "the test is inconclusive when no complete succeeded"
      (let [hist (mk-history [(assoc complete :type :invoke)
                              (assoc complete :type :fail)
                              (assoc final-get :value {:key "mp-0" :found? false})])]
        (is (= :unknown (:valid? (checker/check chk nil hist {}))))))))

(deftest multipart-checker-allows-both-orders-of-overlapping-completes
  (let [chk (rcheck/multipart-checker)
        first-upload {:process 0 :f :complete-multipart
                      :value {:key "mp-0" :expected-sha256 "one"}}
        second-upload {:process 1 :f :complete-multipart
                       :value {:key "mp-0" :expected-sha256 "two"}}
        final-get {:process 2 :type :ok :f :final-get
                   :value {:key "mp-0" :found? true :sha256 "two"}}
        hist (mk-history [(assoc first-upload :type :invoke)
                          (assoc second-upload :type :invoke)
                          (assoc second-upload :type :ok)
                          (assoc first-upload :type :ok)
                          final-get])]
    (is (true? (:valid? (checker/check chk nil hist {}))))
    (is (true? (:valid? (checker/check chk nil
                                      (mk-history (conj (vec (butlast hist))
                                                        (assoc-in final-get [:value :sha256] "one")))
                                      {}))))))

(deftest multipart-checker-rejects-only-missing-reads-that-start-after-acknowledgment
  (let [chk (rcheck/multipart-checker)
        upload {:process 0 :f :complete-multipart
                :value {:key "mp-0" :expected-sha256 "full"}}
        read {:process 1 :f :get-object :value {:key "mp-0" :found? false}}
        final-get {:process 1 :type :ok :f :final-get
                   :value {:key "mp-0" :found? true :sha256 "full"}}
        events [(assoc upload :type :invoke) (assoc upload :type :ok)
                (assoc read :type :invoke) (assoc read :type :ok) final-get]
        lost (mk-history events)
        overlapping (mk-history (mapv events [0 2 1 3 4]))]
    (is (= :lost-completed-multipart
           (-> (checker/check chk nil lost {}) :errors first :type)))
    (is (true? (:valid? (checker/check chk nil overlapping {}))))))

(deftest list-checker-requires-final-evidence-and-unique-listed-keys
  (let [chk (rcheck/list-consistency-checker)
        put {:process 0 :type :ok :f :put :value {:key "list-k-1" :sha256 "h1"}}
        list-op {:process 1 :f :final-list}]
    (is (= :unknown (:valid? (checker/check chk nil (mk-history [put (assoc list-op :type :fail)]) {}))))
    (is (= :unknown (:valid? (checker/check chk nil (mk-history [(assoc list-op :type :ok :value [])]) {}))))
    (let [hist (mk-history [put (assoc list-op :type :ok :value [{:key "list-k-1"} {:key "list-k-1"}])])
          result (checker/check chk nil hist {})]
      (is (false? (:valid? result)))
      (is (= [{:type :duplicate-listed-key :key "list-k-1" :count 2}] (:errors result))))))

(deftest audit-p0-silent-corruption-and-anti-vacuous-regression-tests
  (testing "[P0-1] HTTP 200 corrupt/empty payload on RegisterClient & AppendClient is NEVER swallowed as :fail or nil"
    (let [reg-client (:client (workloads/register-workload {:bucket "b"}))
          app-client (:client (workloads/append-workload {:bucket "b"}))]
      (doseq [bad-body ["" "{broken-edn" "nil"]]
        (with-redefs [s3/get-object! (constantly {:body bad-body :etag "e1" :sha256 "badhash"})]
          (let [reg-op (client/invoke! reg-client {} {:process 0 :type :invoke :f :read :register-key "k"})
                app-op (client/invoke! app-client {} {:process 0 :type :invoke :f :txn :value [[:r 0 nil]]})]
            (is (= :ok (:type reg-op)))
            (is (rcheck/corrupt-payload? (:value reg-op)))
            (is (false? (:valid? (checker/check (rcheck/linearizable-register-checker) nil
                                                (mk-history [{:process 0 :type :invoke :f :read :register-key "k"} reg-op]) {}))))
            (is (= :ok (:type app-op)))
            (is (false? (:valid? (checker/check (rcheck/elle-append-checker) nil
                                                (mk-history [{:process 0 :type :invoke :f :txn :value [[:r 0 nil]]} app-op]) {}))))
            (is (false? (:valid? (checker/check (rcheck/append-coverage-checker) nil
                                                (mk-history [app-op]) {})))))))))

  (testing "[P0-2] append-coverage-checker rejects read-only vacuous histories as :unknown"
    (let [chk (rcheck/append-coverage-checker)
          read-only (mk-history [{:process 0 :type :ok :f :txn :value [[:r 0 nil]]}
                                 {:process 1 :type :fail :f :txn :value [[:append 0 1]]}])
          both (mk-history [{:process 0 :type :ok :f :txn :value [[:append 0 1]]}
                            {:process 1 :type :ok :f :txn :value [[:r 0 [1]]]}])]
      (is (= :unknown (:valid? (checker/check chk nil read-only {}))))
      (is (true? (:valid? (checker/check chk nil both {}))))))

  (testing "[P0-3] versioned-checker catches vacuous runs, :info put corruption, resurrected deleted versions, duplicate entries, invalid isLatest, and cross-node divergence"
    (let [chk (rcheck/versioned-checker)]
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :final-list-versions :value {:versions [] :delete-markers []}}]) {}))))
      ;; :info put with known :body still catches payload corruption!
      (let [info-corrupt (mk-history
                          [{:process 0 :type :invoke :f :put-version :value {:key "ver-0" :body "expected-body"}}
                           {:process 0 :type :info :f :put-version :value {:key "ver-0"}}
                           {:process 1 :type :ok :f :final-get-current :value {:key "ver-0" :found? true :sha256 "tampered-sha"}}
                           {:process 1 :type :ok :f :final-list-versions :value {:versions [] :delete-markers []}}])]
        (is (false? (:valid? (checker/check chk nil info-corrupt {})))))
      ;; Resurrected deleted version caught on :get-version AND :final-list-versions!
      (let [resurrected (mk-history
                         [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                          {:process 0 :type :ok :f :delete-version :value {:key "ver-0" :version-id "v1"}}
                          {:process 1 :type :invoke :f :get-version}
                          {:process 1 :type :ok :f :get-version :value {:key "ver-0" :version-id "v1" :found? true :sha256 "aaa"}}
                          {:process 1 :type :ok :f :final-list-versions :value {:versions [{:key "ver-0" :version-id "v1" :latest? true}] :delete-markers []}}])
            res (checker/check chk nil resurrected {})]
        (is (false? (:valid? res)))
        (is (some #(= :resurrected-deleted-version (:type %)) (:errors res)))
        (is (some #(= :deleted-version-in-final-listing (:type %)) (:errors res))))
      ;; Double isLatest=true caught!
      (let [two-latest (mk-history
                        [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                         {:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v2" :sha256 "bbb"}}
                         {:process 1 :type :ok :f :final-list-versions
                          :value {:versions [{:key "ver-0" :version-id "v1" :latest? true}
                                             {:key "ver-0" :version-id "v2" :latest? true}]
                                  :delete-markers []}}])
            res (checker/check chk nil two-latest {})]
        (is (false? (:valid? res)))
        (is (some #(= :invalid-is-latest-count (:type %)) (:errors res))))))

  (testing "[P0-4] multipart-checker catches mid-run stale reads, visible aborted uploads, and cross-node divergence"
    (let [chk (rcheck/multipart-checker)
          mid-stale (mk-history
                     [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "old"}}
                      {:process 0 :type :ok     :f :complete-multipart :value {:key "mp-0" :expected-sha256 "old"}}
                      {:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "new"}}
                      {:process 0 :type :ok     :f :complete-multipart :value {:key "mp-0" :expected-sha256 "new"}}
                      {:process 1 :type :invoke :f :get-object :value {:key "mp-0"}}
                      {:process 1 :type :ok     :f :get-object :value {:key "mp-0" :found? true :sha256 "old"}}
                      {:process 1 :type :ok     :f :final-get  :value {:key "mp-0" :found? true :sha256 "new"}}])
          aborted-vis (mk-history
                       [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "good"}}
                        {:process 0 :type :ok     :f :complete-multipart :value {:key "mp-0" :expected-sha256 "good"}}
                        {:process 1 :type :invoke :f :abort-multipart    :value {:key "mp-0" :expected-sha256 "aborted-sha"}}
                        {:process 1 :type :ok     :f :abort-multipart    :value {:key "mp-0" :expected-sha256 "aborted-sha"}}
                        {:process 2 :type :ok     :f :get-object         :value {:key "mp-0" :found? true :sha256 "aborted-sha"}}
                        {:process 2 :type :ok     :f :final-get          :value {:key "mp-0" :found? true :sha256 "good"}}])
          diverged (mk-history
                    [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "good"}}
                     {:process 0 :type :ok     :f :complete-multipart :value {:key "mp-0" :expected-sha256 "good"}}
                     {:process 1 :type :ok     :f :final-get          :value {:key "mp-0" :found? true :sha256 "good"}}
                     {:process 2 :type :ok     :f :final-get          :value {:key "mp-0" :found? false}}])]
      (is (= :stale-multipart-read (-> (checker/check chk nil mid-stale {}) :errors first :type)))
      (is (= :aborted-multipart-visible (-> (checker/check chk nil aborted-vis {}) :errors first :type)))
      (is (false? (:valid? (checker/check chk nil diverged {}))))))

  (testing "[P0-5] list-consistency-checker handles concurrent fail+inflight puts and detects cross-node divergence"
    (let [chk (rcheck/list-consistency-checker)
          ;; Process 0 fails PUT while Process 1's PUT on same key is still in-flight (dangling)
          concurrent-inflight
          (mk-history
           [{:process 0 :type :invoke :f :put :value {:key "k1"}}
            {:process 1 :type :invoke :f :put :value {:key "k1"}}
            {:process 0 :type :fail   :f :put :value {:key "k1"} :error [:definite-fail 400]}
            {:process 2 :type :ok     :f :final-list :value [{:key "k1"}]}])
          diverged
          (mk-history
           [{:process 0 :type :ok :f :put :value {:key "k1" :sha256 "h1"}}
            {:process 1 :type :ok :f :final-list :value [{:key "k1"}]}
            {:process 2 :type :ok :f :final-list :value []}])]
      (is (true? (:valid? (checker/check chk nil concurrent-inflight {}))))
      (is (false? (:valid? (checker/check chk nil diverged {})))))))

(deftest degraded-single-node-put-admission-test
  (let [chk (rcheck/degraded-put-admission-checker "n4" "n1")
        check (fn [events]
                (:valid? (checker/check chk {:nodes ["n1" "n2" "n3" "n4"]} events {})))
        outage {:type :info :f :kill :value {"n4" :killed}}
        started {:type :info :f :start :value {"n4" :started}}
        ready {:type :info :f :wait-cluster-ready :value :all-nodes-ready}
        drained {:type :ok :f :await-mrf-drain :value {:active [0 0 0 0]}}
        put {:type :ok :f :write :admission-phase :outage}
        read {:type :ok :f :read :admission-phase :rejoined :value 2}
        reduced (assoc read :admission-phase :reduced-quorum)
        cut {:type :info :f :kill :value {"n1" :killed}}
        restore {:type :info :f :start :value {"n1" :started}}
        before-cut (into [outage (assoc put :coordinator "n1") (assoc put :coordinator "n2")
                          started ready drained]
                         (map #(assoc read :coordinator %) ["n1" "n2" "n3" "n4"]))
        after-cut (mapv #(assoc reduced :coordinator %) ["n2" "n3" "n4"])
        history (into (conj before-cut cut) (conj after-cut restore))]
    (is (true? (check history)))
    (is (= :unknown (check before-cut)) "reads with twelve original shards do not prove rejoin")
    (is (= :unknown (check (subvec history 1))))
    (is (= :unknown (check (assoc-in history [3 :value "n4"] :inactive-pool-node))))
    (is (= :unknown (check (assoc-in history [2 :coordinator] "n4"))))
    (is (false? (check (assoc-in history [13 :type] :fail))) "returned node must read with one survivor stopped")
    (is (false? (check (assoc-in history [13 :value] 1))))
    (is (false? (check (into (conj before-cut cut restore) after-cut))) "reads after restore do not count")
    (is (false? (check (vec (concat [outage (assoc put :type :info :coordinator "n2"
                                                     :error [:unavailable 503 "SlowDown"])]
                                  (subvec history 1))))))))

(deftest degraded-put-workload-is-explicitly-registered
  (let [opts {:workload :degraded-put-register :topology :4x4 :pools 1 :concurrency 4
              :nodes ["n1" "n2" "n3" "n4"] :faults #{:kill}
              :bucket "test-bucket" :rate 5 :time-limit 10 :request-timeout-ms 15000}]
    (is (some? (:generator (core/rustfs-test opts))))
    (is (thrown? clojure.lang.ExceptionInfo
                 (core/rustfs-test (assoc opts :topology :4x2))))
    (is (thrown? clojure.lang.ExceptionInfo
                 (core/rustfs-test (assoc opts :concurrency 3))))
    (is (thrown? clojure.lang.ExceptionInfo
                 (core/rustfs-test (assoc opts :request-timeout-ms 5000))))))

(deftest scanner-local-checkpoint-retry-checker-test
  (let [chk (scheck/scanner-local-checkpoint-retry-checker)
        base {:usage-value-state "certified"
              :dirty-pending-buckets 0
              :logs-inspected? true
              :scan-failed-log-count 0
              :usage-snapshot-complete? true
              :usage-snapshot-converged? true
              :expected-objects 16
              :observed-objects 16}]
    (testing "PASS when usage converges to certified with zero dirty buckets and zero scan failures (#9934)"
      (is (true? (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-local-checkpoint-retry-verify :value base}]) {})))))
    (testing ":unknown when history is empty, admin unavailable, or logs were not inspected"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history []) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-local-checkpoint-retry-verify
                                                                    :value (assoc base :admin-unavailable? true)}]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-local-checkpoint-retry-verify
                                                                    :value (assoc base :logs-inspected? false)}]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-local-checkpoint-retry-verify
                                                                    :value (dissoc base :dirty-pending-buckets)}]) {})))))
    (testing "FAIL on non-certified usage, nonzero dirty_pending_buckets, Scanner disk bucket scan failed logs, or object-count mismatch"
      (let [not-certified (assoc base :usage-value-state "carried")
            dirty-nonzero (assoc base :dirty-pending-buckets 2)
            log-failed (assoc base :scan-failed-log-count 1)
            incomplete (assoc base :usage-snapshot-converged? false)
            mismatch (assoc base :observed-objects 12)
            hard-fail (assoc base :bucket-failures-hard 1)]
        (is (= :usage-value-state-not-certified
               (-> (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-local-checkpoint-retry-verify :value not-certified}]) {}) :errors first :type)))
        (is (= :dirty-pending-buckets-nonzero
               (-> (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-local-checkpoint-retry-verify :value dirty-nonzero}]) {}) :errors first :type)))
        (is (= :scanner-disk-bucket-scan-failed
               (-> (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-local-checkpoint-retry-verify :value log-failed}]) {}) :errors first :type)))
        (is (= :usage-snapshot-not-converged
               (-> (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-local-checkpoint-retry-verify :value incomplete}]) {}) :errors first :type)))
        (is (= :usage-object-count-mismatch
               (-> (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-local-checkpoint-retry-verify :value mismatch}]) {}) :errors first :type)))
        (is (= :bucket-hard-failure-recorded
               (-> (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-local-checkpoint-retry-verify :value hard-fail}]) {}) :errors first :type)))))
    (testing "workload is registered in core CLI workloads"
      (is (contains? workloads/scanner-workloads :scanner-local-checkpoint-retry))
      (is (some? (:generator (core/rustfs-test {:workload :scanner-local-checkpoint-retry
                                                :topology :4x4 :pools 1 :concurrency 4
                                                :nodes ["n1" "n2" "n3" "n4"] :faults #{}
                                                :bucket "test-bkt" :rate 5 :time-limit 10})))))))

(deftest replacement-heal-delete-checker-test
  (let [chk (acheck/replacement-heal-delete-checker)
        healthy-storage {"info" {"disks" [{"endpoint" "http://n4:9000/var/lib/rustfs/data1"
                                           "path" "/var/lib/rustfs/data1"
                                           "healing" false
                                           "state" "ok"}
                                          {"endpoint" "http://n1:9000/var/lib/rustfs/data1"
                                           "path" "/var/lib/rustfs/data1"
                                           "healing" false
                                           "state" "ok"}]}
                         "backend" {"offlineDisks" 0}}
        stuck-healing-storage (assoc-in healthy-storage ["info" "disks" 0 "healing"] true)
        unrec-storage (assoc-in healthy-storage ["info" "disks" 0 "state"] "unrecoverable")
        base [{:process 0 :type :ok :f :rhd-trigger-replacement :value {:replaced? true :node "n4"}}
              {:process 1 :type :ok :f :rhd-delete :value {:key "rhd-del-00"}}
              {:process 0 :type :ok :f :rhd-final-verify
               :value (merge {:endpoint "http://n1:9000"
                              :admin-unavailable? false
                              :surviving-checks {"rhd-keep-00" {:found? true :sha256 "sha-keep-0" :expected-sha256 "sha-keep-0"}}
                              :deleted-checks {"rhd-del-00" {:found? false :status 404}}}
                             (acheck/analyze-storage-info-healing healthy-storage))}
              {:process 1 :type :ok :f :rhd-final-verify
               :value (merge {:endpoint "http://n4:9000"
                              :admin-unavailable? false
                              :surviving-checks {"rhd-keep-00" {:found? true :sha256 "sha-keep-0" :expected-sha256 "sha-keep-0"}}
                              :deleted-checks {"rhd-del-00" {:found? false :status 404}}}
                             (acheck/analyze-storage-info-healing healthy-storage))}]]
    (testing "PASS when storageinfo settles with zero healing/unrecoverable drives, bit-exact survivors, and 404 deleted keys (#9918)"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when replacement was not triggered, deletes did not run, or storageinfo unavailable"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (rest base)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (remove #(= :rhd-delete (:f %)) base)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (assoc-in base [2 :value :admin-unavailable?] true)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (assoc-in base [2 :value :disks-count] 0)) {})))))
    (testing "FAIL when a drive is left in healing: true (#9918)"
      (let [stuck (assoc base 2 {:process 0 :type :ok :f :rhd-final-verify
                                 :value (merge {:endpoint "http://n1:9000"
                                                :admin-unavailable? false
                                                :surviving-checks {"rhd-keep-00" {:found? true :sha256 "sha-keep-0" :expected-sha256 "sha-keep-0"}}
                                                :deleted-checks {"rhd-del-00" {:found? false :status 404}}}
                                               (acheck/analyze-storage-info-healing stuck-healing-storage))})
            res (checker/check chk nil (mk-history stuck) {})]
        (is (false? (:valid? res)))
        (is (= :drive-stuck-healing (-> res :errors first :type)))))
    (testing "FAIL on unrecoverable drive, lost/corrupt survivor, or resurrected deleted key"
      (let [unrec (assoc-in base [2 :value] (merge {:endpoint "http://n1:9000"
                                                    :admin-unavailable? false
                                                    :surviving-checks {"rhd-keep-00" {:found? true :sha256 "sha-keep-0" :expected-sha256 "sha-keep-0"}}
                                                    :deleted-checks {"rhd-del-00" {:found? false :status 404}}}
                                                   (acheck/analyze-storage-info-healing unrec-storage)))
            lost-keep (assoc-in base [2 :value :surviving-checks "rhd-keep-00"] {:found? false :expected-sha256 "sha-keep-0"})
            corrupt-keep (assoc-in base [2 :value :surviving-checks "rhd-keep-00"] {:found? true :sha256 "corrupt" :expected-sha256 "sha-keep-0"})
            resurrected-del (assoc-in base [2 :value :deleted-checks "rhd-del-00"] {:found? true :status 200})]
        (is (= :drive-unrecoverable (-> (checker/check chk nil (mk-history unrec) {}) :errors first :type)))
        (is (= :surviving-key-lost (-> (checker/check chk nil (mk-history lost-keep) {}) :errors first :type)))
        (is (= :surviving-key-corrupted (-> (checker/check chk nil (mk-history corrupt-keep) {}) :errors first :type)))
        (is (= :deleted-key-resurrected (-> (checker/check chk nil (mk-history resurrected-del) {}) :errors first :type)))))
    (testing "workload is registered in core CLI workloads"
      (is (contains? workloads/advanced-workloads :replacement-heal-delete))
      (is (some? (:generator (core/rustfs-test {:workload :replacement-heal-delete
                                                :topology :4x4 :pools 1 :concurrency 4
                                                :nodes ["n1" "n2" "n3" "n4"] :faults #{}
                                                :bucket "test-bkt" :rate 5 :time-limit 10})))))))
