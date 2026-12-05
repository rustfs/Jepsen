(ns rustfs.jepsen.retention-admission-test
  "Candidate regression for a node's retention admission under concurrent S3 writes."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.history :as history]
            [rustfs.jepsen.s3 :as s3])
  (:import [java.time Instant]
           [java.time.temporal ChronoUnit]
           [java.util UUID]
           [java.util.concurrent Callable CountDownLatch Executors TimeUnit]
           [software.amazon.awssdk.services.s3.model S3Exception]))

(def ^:private rejection
  {:status 503 :code "SlowDown" :retry-after "1" :subcause "object_retention_admission"})

(def ^:private absent
  {:status 404 :code "NoSuchObjectLockConfiguration"})

(defn- s3-error [^S3Exception e]
  (let [details (.awsErrorDetails e)
        response (.sdkHttpResponse details)]
    (cond-> (select-keys (s3/classify-exception e) [:status :code])
      response (assoc :retry-after (.orElse (.firstMatchingHeader response "Retry-After") nil)
                      :subcause (.orElse (.firstMatchingHeader response "x-rustfs-503-subcause") nil)))))

(defn- result [f]
  (try
    {:value (f)}
    (catch S3Exception e {:error (s3-error e)})))

(defn- retention-checker [expected payload-sha]
  (reify checker/Checker
    (check [_ _ hist _]
      (let [initial (filter #(= :retention (:f %)) hist)
            invocations (into {} (map (juxt :process :time)) (filter #(= :invoke (:type %)) initial))
            completions (remove #(= :invoke (:type %)) initial)
            accepted (filter #(= {:value :ok} (:value %)) completions)
            rejected (filter #(= {:error rejection} (:value %)) completions)
            observations (group-by :process (filter #(= :observe (:f %)) hist))
            invalid-reads
            (keep (fn [{:keys [process value]}]
                    (let [expected-read (if (:value value) expected {:error absent})
                          reads (get observations process)]
                      (when (or (not= 3 (count reads)) (some #(not= expected-read (:value %)) reads))
                        process)))
                  completions)
            canary-start (first (filter #(and (= :canary (:f %)) (= :invoke (:type %))) hist))
            canary (first (filter #(and (= :canary (:f %)) (= :ok (:type %))) hist))
            overlap? (and canary-start canary
                          (some (fn [op] (and (< (invocations (:process op)) (:time canary))
                                             (< (:time canary-start) (:time op)))) rejected))
            canary-read (first (filter #(= :canary-read (:f %)) hist))
            retry (first (filter #(= :retry (:f %)) hist))]
        {:valid? (boolean (and (seq accepted) (seq rejected)
                               (= (count invocations)
                                  (count completions) (+ (count accepted) (count rejected)))
                               (empty? invalid-reads) canary overlap? retry
                               (= :ok (:value canary)) (= payload-sha (:value canary-read))
                               (some #(= (:process retry) (:process %)) rejected)
                               (= expected (:value retry))))
         :accepted (count accepted)
         :rejected (count rejected)
         :canary-overlapped-rejection? (boolean overlap?)
         :invalid-reads (vec invalid-reads)}))))

(defn- as-history [ops]
  (history/history (sort-by :time ops)))

(defn- event [f process type value]
  {:f f :process process :type type :value value :time (System/nanoTime)})

(defn- run-scenario [clients]
  (let [writer (first clients)
        readers (rest clients)
        id (subs (str (UUID/randomUUID)) 0 12)
        locked (str "retention-lock-" id)
        ordinary (str "retention-put-" id)
        until (.plus (.truncatedTo (Instant/now) ChronoUnit/SECONDS) 30 ChronoUnit/DAYS)
        expected {:mode :governance :retain-until-ms (.toEpochMilli until)}
        payload "retention admission fixture"
        payload-sha (s3/sha256-hex (.getBytes payload java.nio.charset.StandardCharsets/UTF_8))
        keys (mapv #(str "object-" %) (range 64))
        pool (Executors/newFixedThreadPool (inc (count keys)))
        ready (CountDownLatch. (inc (count keys)))
        start (CountDownLatch. 1)]
    (try
      (s3/ensure-bucket! writer locked :object-lock? true)
      (s3/ensure-bucket! writer ordinary)
      (let [versions (into {} (for [k keys]
                                [k (:version-id (s3/put-object! writer locked k payload))]))
            put-retention (fn [k] (s3/put-object-retention! writer locked k :governance until
                                                           :version-id (versions k)))
            read-retention (fn [reader k]
                             (let [r (result #(s3/get-object-retention! reader locked k :version-id (versions k)))]
                               (or (:value r) (update r :error select-keys [:status :code]))))
            submit (fn [f]
                     (.submit pool ^Callable
                              (fn []
                                (.countDown ready)
                                (when-not (.await start 10 TimeUnit/SECONDS)
                                  (throw (ex-info "Retention barrier timed out" {})))
                                (f))))
            futures (mapv (fn [k]
                            (submit (fn []
                                      (let [invocation (event :retention k :invoke nil)
                                            outcome (result #(put-retention k))]
                                        [invocation (event :retention k (if (:error outcome) :fail :ok) outcome)]))))
                          keys)
            canary (submit (fn []
                             (let [invocation (event :canary :canary :invoke nil)]
                               (s3/put-object! writer ordinary "canary" payload)
                               [invocation
                                (event :canary :canary :ok :ok)
                                (event :canary-read :canary :ok
                                       (:sha256 (s3/get-object! (first readers) ordinary "canary")))])))]
        (when-not (.await ready 10 TimeUnit/SECONDS)
          (throw (ex-info "Retention workers did not reach barrier" {})))
        (.countDown start)
        (let [attempts (mapv #(.get % 30 TimeUnit/SECONDS) futures)
              retry-key (some (fn [[_ done]]
                                (when (= {:error rejection} (:value done)) (:process done)))
                              attempts)
              reads (vec (for [k keys reader readers]
                           (event :observe k :ok (read-retention reader k))))
              retry (when retry-key
                      (put-retention retry-key)
                      [(event :retry retry-key :ok (read-retention (last readers) retry-key))])]
          (checker/check (retention-checker expected payload-sha) {}
                         (as-history (concat (mapcat identity attempts) reads retry
                                             (.get canary 30 TimeUnit/SECONDS))) {})))
      (finally (.shutdownNow pool)))))

(deftest retention-admission-checker-test
  (let [expected {:mode :governance :retain-until-ms 42}
        check (fn [events] (checker/check (retention-checker expected "abc") {} (as-history events) {}))
        events (mapv (fn [time [f process type value]]
                       {:f f :process process :type type :value value :time time})
                     (range)
                     [[:retention "committed" :invoke nil]
                      [:retention "rejected" :invoke nil]
                      [:canary :canary :invoke nil]
                      [:canary :canary :ok :ok]
                      [:canary-read :canary :ok "abc"]
                      [:retention "rejected" :fail {:error rejection}]
                      [:retention "committed" :ok {:value :ok}]
                      [:observe "committed" :ok expected]
                      [:observe "committed" :ok expected]
                      [:observe "committed" :ok expected]
                      [:observe "rejected" :ok {:error absent}]
                      [:observe "rejected" :ok {:error absent}]
                      [:observe "rejected" :ok {:error absent}]
                      [:retry "rejected" :ok expected]])]
    (is (:valid? (check events)))
    (testing "A rejected update must leave the version untouched"
      (is (false? (:valid? (check (assoc-in events [10 :value] expected))))))
    (testing "Saturation must be observed"
      (is (false? (:valid? (check (assoc-in events [5 :value] {:value :ok}))))))))

(deftest retention-admission-four-node-test
  (when-let [endpoints (some-> (System/getenv "JEPSEN_RETENTION_ENDPOINTS") not-empty (str/split #","))]
    (is (= 4 (count (distinct endpoints))) "Supply four distinct candidate endpoints")
    (when (= 4 (count (distinct endpoints)))
      (let [opts {:access-key (System/getenv "AWS_ACCESS_KEY_ID")
                  :secret-key (System/getenv "AWS_SECRET_ACCESS_KEY")
                  :timeout-ms 15000}
            clients (mapv #(s3/make-client (assoc opts :endpoint %)) endpoints)]
        (try
          (let [report (run-scenario clients)]
            (println (pr-str report))
            (is (:valid? report) (pr-str report)))
          (finally (run! s3/close-client! clients)))))))
