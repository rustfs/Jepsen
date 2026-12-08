(ns rustfs.jepsen.ephyra-workloads
  "Ephyra-derived Jepsen chaos workloads for RustFS:
    1. `:ephyra-ssec-mpu-versions`: SSE-C Put/MPU cross-part Range GET + versioned
       `DeleteMarker` durability & post-heal consistency under `:kill` / `:partition`.
    2. `:ephyra-batch-delete-folded-list`: concurrent duplicate/unordered
       `DeleteObjects` (verifying no `BUG-NEW-1` 10s batch lock self-deadlock) +
       `ListObjectsV2(delimiter=\"/\", start-after=...)` folded-prefix convergence.
    3. `:ephyra-obs-restart-gate`: rolling/simultaneous restart survival gate
       checking zero `.compression.json` lock-timeout / `NamespaceLockQuorumUnavailable`
       log signatures (`BUG-NEW-2`) and sub-second `rustfs_*_seconds_bucket`
       histogram bounds (`BUG-NEW-3`)."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.ephyra-prop :as eprop]
            [rustfs.jepsen.metrics :as metrics]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(defn- make-node-client
  [test node]
  (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test 9000))
                   :access-key (:access-key test "rustfsadmin")
                   :secret-key (:secret-key test "rustfsadmin")
                   :timeout-ms (:request-timeout-ms test 5000)}))

(defn- handle-write-err
  [op ^Throwable e]
  (let [{:keys [class message code status]} (s3/classify-exception e)]
    (if (#{:precondition :definite-fail} class)
      (assoc op :type :fail :error [class status code message])
      (assoc op :type :info :error [class status code message]))))

(defn- handle-read-err
  [op ^Throwable e]
  (let [{:keys [class message code status]} (s3/classify-exception e)]
    (assoc op :type :fail :error [class status code message])))

(defn- resolve-ephyra-plan
  "Resolve `--ephyra-seed` and `--ephyra-replay` into `{:seed :ops}`."
  [opts default-len]
  (let [base-seed (long (or (:ephyra-seed opts) 20261208))
        replay (when-let [spec (:ephyra-replay opts)]
                 (eprop/parse-replay-spec spec))]
    (cond
      (= :ops (:mode replay))
      {:seed (or (:seed replay) base-seed)
       :ops (:ops replay)}

      (= :seed (:mode replay))
      {:seed (:seed replay)
       :ops (eprop/generate-ops (:seed replay)
                                :iteration (:iteration replay 0)
                                :length default-len)}

      :else
      {:seed base-seed
       :ops (eprop/generate-ops base-seed :length default-len)})))

;; ---------------------------------------------------------------------------
;; 1. :ephyra-ssec-mpu-versions
;; ---------------------------------------------------------------------------

(def ^:private ssec-key-ring
  {:k1 (s3/deterministic-ssec-key 1)
   :k2 (s3/deterministic-ssec-key 2)
   :wrong-key (s3/deterministic-ssec-key 999)})

(defn- resolve-ssec-key
  [kid]
  (when kid
    (or (get ssec-key-ring kid)
        (s3/deterministic-ssec-key kid))))

(defrecord SsecMpuVersionsClient [conn bucket state part1-bytes part2-bytes]
  client/Client
  (open! [this test node]
    (assoc this :conn (make-node-client test node) :node node))

  (setup! [_ test]
    (let [c (make-node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? true)
        (finally (s3/close-client! c)))))

  (invoke! [this _test op]
    (let [op (assoc op :node (:node this))]
      (case (:f op)
        :ssec-put
        (let [{:keys [key payload-seed size ssec-key-id]
               :or {size 4096 ssec-key-id :k1}} (:value op)
              payload (eprop/op-payload-bytes {:payload-seed payload-seed :size size})
              ssec-k (resolve-ssec-key ssec-key-id)]
          (try
            (let [res (if ssec-k
                        (s3/put-object! conn bucket key payload :ssec-key ssec-k)
                        (s3/put-object! conn bucket key payload))
                  rec {:key key
                       :version-id (:version-id res)
                       :sha256 (:sha256 res)
                       :size (alength payload)
                       :ssec-key-id ssec-key-id}]
              (when (and (:version-id res) (not= "null" (:version-id res)))
                (swap! state update :versions conj rec))
              (assoc op :type :ok :value rec))
            (catch Throwable e
              (handle-write-err op e))))

        :ssec-mpu-complete
        (let [{:keys [key payload-seed ssec-key-id checksum-algorithm complete-with-ssec? reverse-order?]
               :or {ssec-key-id :k1 complete-with-ssec? true reverse-order? true}} (:value op)
              p1-sz (long (or (get-in op [:value :part1-size]) part1-bytes))
              p2-sz (long (or (get-in op [:value :part2-size]) part2-bytes))
              p1 (s3/multipart-part-bytes (or payload-seed 1) 1 p1-sz)
              p2 (s3/multipart-part-bytes (or payload-seed 1) 2 p2-sz)
              ssec-k (resolve-ssec-key ssec-key-id)
              expected-sha (s3/sha256-hex-chunks [p1 p2])
              seam-start (max 0 (- p1-sz 64))
              seam-end (dec (min (+ p1-sz p2-sz) (+ p1-sz 64)))
              seam-len (inc (- seam-end seam-start))
              seam-bytes (byte-array seam-len)
              _ (let [p1-take (max 0 (- p1-sz seam-start))
                      p2-take (- seam-len p1-take)]
                  (when (pos? p1-take)
                    (System/arraycopy p1 (int seam-start) seam-bytes 0 (int p1-take)))
                  (when (pos? p2-take)
                    (System/arraycopy p2 0 seam-bytes (int p1-take) (int p2-take))))
              seam-sha (s3/sha256-hex seam-bytes)
              upload-id (atom nil)
              complete-attempted? (atom false)]
          (try
            (let [uid (apply s3/create-multipart-upload! conn bucket key
                             (cond-> []
                               ssec-k (into [:ssec-key ssec-k])
                               checksum-algorithm (into [:checksum-algorithm checksum-algorithm])))
                  _ (reset! upload-id uid)
                  up-fn (fn [pn ^bytes data]
                          (apply s3/upload-part! conn bucket key uid pn data
                                 (cond-> []
                                   ssec-k (into [:ssec-key ssec-k])
                                   (= "SHA256" checksum-algorithm) (into [:checksum-sha256 :auto])
                                   (= "CRC32" checksum-algorithm) (into [:checksum-crc32 :auto]))))
                  [r1 r2] (if reverse-order?
                            (let [u2 (up-fn 2 p2)
                                  u1 (up-fn 1 p1)]
                              [u1 u2])
                            [(up-fn 1 p1) (up-fn 2 p2)])
                  _ (reset! complete-attempted? true)
                  res (apply s3/complete-multipart-upload! conn bucket key uid [r1 r2]
                             (if (and ssec-k complete-with-ssec?)
                               [:ssec-key ssec-k]
                               []))]
              (if (and ssec-k checksum-algorithm (not complete-with-ssec?))
                (assoc op :type :fail :error {:reason :expected-400-keyless-ssec-checksum-complete
                                              :res res})
                (let [rec {:key key
                           :version-id (:version-id res)
                           :sha256 expected-sha
                           :size (+ p1-sz p2-sz)
                           :part1-size p1-sz
                           :part2-size p2-sz
                           :seam-start seam-start
                           :seam-end seam-end
                           :seam-sha256 seam-sha
                           :ssec-key-id ssec-key-id
                           :mpu? true}]
                  (when (and (:version-id res) (not= "null" (:version-id res)))
                    (swap! state update :versions conj rec))
                  (assoc op :type :ok :value rec))))
            (catch Throwable e
              (let [classified (s3/classify-exception e)]
                (if (and (not complete-with-ssec?)
                         ssec-k
                         checksum-algorithm
                         @complete-attempted?
                         (= 400 (:status classified)))
                  (do
                    (when @upload-id
                      (try (s3/abort-multipart! conn bucket key @upload-id) (catch Throwable _)))
                    (assoc op :type :ok :value {:key key :keyless-ssec-checksum-400? true
                                                :status (:status classified) :code (:code classified)}))
                  (do
                    (when (and @upload-id
                               (or (not @complete-attempted?)
                                   (#{:definite-fail :precondition :not-found} (:class classified))))
                      (try (s3/abort-multipart! conn bucket key @upload-id) (catch Throwable _)))
                    (if @complete-attempted?
                      (handle-write-err op e)
                      (assoc op :type :fail :error [:ssec-mpu-before-complete classified]))))))))

        :ssec-range-get
        (let [{:keys [mode]} (:value op)]
          (case mode
            :zero-byte-suffix-416
            (let [k (or (:key (:value op)) "ephyra-zero-byte")]
              (try
                (let [resp (s3/get-object! conn bucket k :range "bytes=-16")]
                  (assoc op :type :fail :error {:reason :expected-416-on-zero-byte-suffix
                                                :status (:status resp) :length (:length resp)}))
                (catch Throwable e
                  (let [{:keys [status code]} (s3/classify-exception e)]
                    (if (= 416 status)
                      (assoc op :type :ok :value {:key k :status 416 :code code :zero-byte-416? true})
                      (handle-read-err op e))))))

            :wrong-ssec-key
            (if-let [sample (first (filter :ssec-key-id (:versions @state)))]
              (try
                (let [resp (s3/get-object! conn bucket (:key sample)
                                           :version-id (:version-id sample)
                                           :ssec-key (resolve-ssec-key :wrong-key))]
                  (assoc op :type :fail :error {:reason :wrong-ssec-key-accepted
                                                :status (:status resp)}))
                (catch Throwable e
                  (let [{:keys [status code]} (s3/classify-exception e)]
                    (if (#{400 403} status)
                      (assoc op :type :ok :value {:key (:key sample) :status status :code code :wrong-key-rejected? true})
                      (handle-read-err op e)))))
              (assoc op :type :fail :error :no-ssec-versions-yet))

            ;; Default: cross-part MPU seam range read (or any recorded object range read)
            (if-let [sample (or (first (filter :mpu? (reverse (:versions @state))))
                                (first (filter #(pos? (long (:size % 0))) (reverse (:versions @state)))))]
              (let [start (long (or (:seam-start sample) 0))
                    end (long (or (:seam-end sample) (dec (min 64 (long (:size sample))))))
                    expected-len (inc (- end start))
                    ssec-k (resolve-ssec-key (:ssec-key-id sample))]
                (try
                  (let [resp (apply s3/get-object-range! conn bucket (:key sample) start end
                                    (cond-> [:version-id (:version-id sample)]
                                      ssec-k (into [:ssec-key ssec-k])))
                        match? (and (= 206 (:status resp))
                                    (= expected-len (:length resp))
                                    (or (nil? (:seam-sha256 sample))
                                        (= (:seam-sha256 sample) (:sha256 resp))))]
                    (if match?
                      (assoc op :type :ok :value (assoc (select-keys resp [:status :length :sha256 :content-range])
                                                        :key (:key sample)
                                                        :version-id (:version-id sample)
                                                        :expected-sha256 (:seam-sha256 sample)))
                      (assoc op :type :fail :error {:reason :cross-part-range-mismatch
                                                    :expected {:length expected-len :sha256 (:seam-sha256 sample)}
                                                    :observed (select-keys resp [:status :length :sha256 :content-range])})))
                  (catch Throwable e
                    (handle-read-err op e))))
              (assoc op :type :fail :error :no-range-versions-yet))))

        :delete-marker
        (if-let [k (or (get-in op [:value :key])
                       (:key (last (:versions @state))))]
          (try
            (let [{:keys [version-id delete-marker?]} (s3/delete-object! conn bucket k)]
              (when (and delete-marker? version-id)
                (swap! state update :markers conj {:key k :version-id version-id}))
              (assoc op :type :ok :value {:key k :version-id version-id :delete-marker? (boolean delete-marker?)}))
            (catch Throwable e
              (handle-write-err op e)))
          (assoc op :type :fail :error :no-versions-to-delete))

        :get-version
        (if-let [sample (when-let [items (seq (:versions @state))] (rand-nth items))]
          (let [ssec-k (resolve-ssec-key (:ssec-key-id sample))]
            (try
              (let [resp (apply s3/get-object! conn bucket (:key sample)
                                (cond-> [:version-id (:version-id sample)]
                                  ssec-k (into [:ssec-key ssec-k])))]
                (if (= (:sha256 sample) (:sha256 resp))
                  (assoc op :type :ok :value {:key (:key sample)
                                              :version-id (:version-id sample)
                                              :expected-sha256 (:sha256 sample)
                                              :sha256 (:sha256 resp)})
                  (assoc op :type :fail :error {:reason :version-sha256-mismatch
                                                :key (:key sample)
                                                :version-id (:version-id sample)
                                                :expected (:sha256 sample)
                                                :actual (:sha256 resp)})))
              (catch Throwable e
                (handle-read-err op e))))
          (assoc op :type :fail :error :no-versions-recorded))

        :final-verify
        (try
          (let [{:keys [versions delete-markers]} (s3/list-versions! conn bucket)
                listed-vids (set (map (juxt :key :version-id) versions))
                listed-mids (set (map (juxt :key :version-id) delete-markers))
                recorded-vs (:versions @state)
                recorded-ms (:markers @state)
                missing-vs (vec (remove #(contains? listed-vids [(:key %) (:version-id %)]) recorded-vs))
                missing-ms (vec (remove #(contains? listed-mids [(:key %) (:version-id %)]) recorded-ms))
                corrupt-vs (vec
                            (for [v recorded-vs
                                  :let [ssec-k (resolve-ssec-key (:ssec-key-id v))
                                        actual (try
                                                 (apply s3/get-object! conn bucket (:key v)
                                                        (cond-> [:version-id (:version-id v)]
                                                          ssec-k (into [:ssec-key ssec-k])))
                                                 (catch Throwable e
                                                   {:error (s3/classify-exception e)}))]
                                  :when (not= (:sha256 v) (:sha256 actual))]
                              {:key (:key v) :version-id (:version-id v)
                               :expected (:sha256 v) :actual actual}))
                latest-dm-keys (set (map :key (filter :latest? delete-markers)))
                resurrected (vec
                             (for [k latest-dm-keys
                                   :let [probe (try
                                                 {:status (:status (s3/get-object! conn bucket k))}
                                                 (catch Throwable e
                                                   (s3/classify-exception e)))]
                                   :when (= 200 (:status probe))]
                               {:key k :probe probe}))
                ok? (and (empty? missing-vs)
                         (empty? missing-ms)
                         (empty? corrupt-vs)
                         (empty? resurrected))]
            (if ok?
              (assoc op :type :ok :value {:verified-versions (count recorded-vs)
                                          :verified-markers (count recorded-ms)
                                          :latest-dm-keys (count latest-dm-keys)})
              (assoc op :type :fail :error {:missing-versions missing-vs
                                            :missing-markers missing-ms
                                            :corrupt-versions corrupt-vs
                                            :resurrected-delete-markers resurrected})))
          (catch Throwable e
            (handle-read-err op e))))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn ssec-mpu-versions-checker
  "Checker for `:ephyra-ssec-mpu-versions` verifying SSE-C Put/MPU cross-part
  range integrity, 0-byte suffix range 416, wrong-key rejection, and
  post-heal version + DeleteMarker durability."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [client-ops (vec (h/filter #(not= :nemesis (:process %)) history))
            oks (filter #(= :ok (:type %)) client-ops)
            fails (filter #(= :fail (:type %)) client-ops)
            put-oks (count (filter #(#{:ssec-put :ssec-mpu-complete} (:f %)) oks))
            range-oks (count (filter #(= :ssec-range-get (:f %)) oks))
            final-oks (filter #(= :final-verify (:f %)) oks)
            final-fails (filter #(= :final-verify (:f %)) fails)
            range-fails (filter #(= :ssec-range-get (:f %)) fails)
            version-fails (filter #(= :get-version (:f %)) fails)]
        (cond
          (empty? client-ops)
          {:valid? :unknown :reason :empty-history}

          (or (zero? put-oks) (zero? range-oks) (empty? final-oks))
          {:valid? false
           :reason :vacuous-coverage
           :put-oks put-oks
           :range-oks range-oks
           :final-verify-oks (count final-oks)}

          (or (seq final-fails) (seq range-fails) (seq version-fails))
          {:valid? false
           :reason :ssec-mpu-version-invariant-violation
           :final-verify-fails (mapv #(select-keys % [:node :error]) final-fails)
           :range-fails (mapv #(select-keys % [:node :error]) range-fails)
           :version-fails (mapv #(select-keys % [:node :error]) version-fails)}

          :else
          {:valid? true
           :put-oks put-oks
           :range-oks range-oks
           :final-verify-nodes (count final-oks)})))))

(defn ssec-mpu-versions-workload
  "Jepsen workload exercising SSE-C Put, SSE-C+Checksum MPU (including keyless
  400 gate), cross-part Range GET, 0-byte suffix Range 416, and versioned
  DeleteMarker durability under nemesis faults."
  [opts]
  (let [state (atom {:versions [] :markers []})
        plan (resolve-ephyra-plan opts 16)
        seq-id (atom 0)
        key-count (max 2 (long (:key-count opts 4)))
        part1-bytes (max s3/s3-min-part-size (:multipart-part-bytes opts s3/s3-min-part-size))
        part2-bytes 4096
        zero-key "ephyra-zero-byte"
        warmup (gen/phases
                (gen/once {:type :invoke :f :ssec-put
                           :value {:key zero-key :payload-seed 0 :size 0 :ssec-key-id :k1}})
                (gen/once {:type :invoke :f :ssec-range-get
                           :value {:mode :zero-byte-suffix-416 :key zero-key}})
                (gen/once {:type :invoke :f :ssec-mpu-complete
                           :value {:key "ephyra-mpu-keyless-400" :payload-seed 9 :ssec-key-id :k1
                                   :checksum-algorithm "CRC32" :complete-with-ssec? false}})
                (gen/once {:type :invoke :f :ssec-mpu-complete
                           :value {:key "ephyra-mpu-seam-0" :payload-seed (:seed plan)
                                   :ssec-key-id :k1 :checksum-algorithm "SHA256"
                                   :complete-with-ssec? true :reverse-order? true}}))
        put-gen (fn [_ _]
                  (let [n (swap! seq-id inc)]
                    {:type :invoke :f :ssec-put
                     :value {:key (str "ephyra-ssec-" (mod n key-count))
                             :payload-seed (+ (:seed plan) n)
                             :size (+ 1024 (* 256 (mod n 5)))
                             :ssec-key-id (if (even? n) :k1 :k2)}}))
        mpu-gen (fn [_ _]
                  (let [n (swap! seq-id inc)]
                    {:type :invoke :f :ssec-mpu-complete
                     :value {:key (str "ephyra-mpu-" (mod n key-count))
                             :payload-seed (+ (:seed plan) n)
                             :ssec-key-id :k1
                             :reverse-order? (odd? n)}}))
        range-gen (fn [_ _]
                    {:type :invoke :f :ssec-range-get
                     :value {:mode :cross-part-seam}})
        wrong-key-gen (fn [_ _]
                        {:type :invoke :f :ssec-range-get
                         :value {:mode :wrong-ssec-key}})
        get-ver-gen (fn [_ _] {:type :invoke :f :get-version})
        del-gen (fn [_ _]
                  (let [k (str "ephyra-ssec-" (rand-int key-count))]
                    {:type :invoke :f :delete-marker :value {:key k}}))]
    {:client (SsecMpuVersionsClient. nil (:bucket opts "jepsen") state part1-bytes part2-bytes)
     :warmup-generator warmup
     :generator (gen/mix [put-gen put-gen mpu-gen range-gen wrong-key-gen get-ver-gen del-gen])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :final-verify}))
     :checker (ssec-mpu-versions-checker)}))

;; ---------------------------------------------------------------------------
;; 2. :ephyra-batch-delete-folded-list
;; ---------------------------------------------------------------------------

(def ^:private folded-fixture-keys
  ["dir2/a/leaf"
   "dir2/a/b/c/deep1"
   "dir2/a/b/c/deep2"
   "dir2/a/z/item"
   "dir2/b/item"])

(defn- folded-fixture-model
  []
  (reduce (fn [m k]
            (first (eprop/step-model m {:op :put :key k :body (str "val-" k)})))
          (eprop/initial-model :versioned? false)
          folded-fixture-keys))

(defrecord BatchDeleteFoldedListClient [conn bucket max-batch-ms state]
  client/Client
  (open! [this test node]
    (assoc this :conn (make-node-client test node) :node node))

  (setup! [_ test]
    (let [c (make-node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (finally (s3/close-client! c)))))

  (invoke! [this _test op]
    (let [op (assoc op :node (:node this))]
      (case (:f op)
        :seed-tree
        (try
          (doseq [k folded-fixture-keys]
            (s3/put-object! conn bucket k (str "val-" k)))
          (assoc op :type :ok :value {:seeded (count folded-fixture-keys)})
          (catch Throwable e
            (handle-write-err op e)))

        :put-batch-key
        (let [{:keys [key body]} (:value op)]
          (try
            (let [{:keys [etag]} (s3/put-object! conn bucket key (or body (str "batch-" key)))]
              (swap! state assoc-in [:live-batch-keys key] etag)
              (assoc op :type :ok :value {:key key :etag etag}))
            (catch Throwable e
              (handle-write-err op e))))

        :duplicate-batch-delete
        (let [entries (:entries (:value op))
              t0 (System/nanoTime)]
          (try
            (let [res (s3/delete-objects! conn bucket entries :timeout-ms (long max-batch-ms))
                  dur-ms (quot (- (System/nanoTime) t0) 1000000)
                  deadlock? (>= dur-ms (long max-batch-ms))
                  target-keys (set (map :key entries))]
              (doseq [k target-keys]
                (swap! state update :deleted-batch-keys conj k)
                (swap! state update :live-batch-keys dissoc k))
              (if (or deadlock? (seq (:errors res)))
                (assoc op :type :fail
                       :error {:reason (if deadlock? :batch-lock-deadlock-timeout :batch-delete-errors)
                               :duration-ms dur-ms
                               :errors (:errors res)})
                (assoc op :type :ok
                       :value {:duration-ms dur-ms
                               :deleted-count (count (:deleted res))
                               :target-keys (vec (sort target-keys))})))
            (catch Throwable e
              (let [dur-ms (quot (- (System/nanoTime) t0) 1000000)
                    classified (s3/classify-exception e)]
                (assoc op :type (if (#{:definite-fail :precondition} (:class classified)) :fail :info)
                       :error {:duration-ms dur-ms
                               :deadlock-suspected? (>= dur-ms (long max-batch-ms))
                               :classified classified})))))

        :folded-list
        (let [{:keys [prefix delimiter start-after max-keys]
               :or {prefix "dir2/a/" delimiter "/" start-after "dir2/a/b/c/deep"}} (:value op)
              expected (eprop/expected-list-v2 (folded-fixture-model)
                                               {:prefix prefix
                                                :delimiter delimiter
                                                :start-after start-after
                                                :max-keys max-keys})]
          (try
            (let [actual (s3/list-objects! conn bucket
                                           :prefix prefix
                                           :delimiter delimiter
                                           :start-after start-after
                                           :max-keys max-keys
                                           :structured? true)
                  match? (and (= (:keys expected) (vec (:keys actual)))
                              (= (:common-prefixes expected) (vec (:common-prefixes actual))))]
              (if match?
                (assoc op :type :ok :value {:prefix prefix
                                            :start-after start-after
                                            :keys (vec (:keys actual))
                                            :common-prefixes (vec (:common-prefixes actual))})
                (assoc op :type :fail :error {:reason :folded-list-oracle-mismatch
                                              :prefix prefix
                                              :start-after start-after
                                              :expected (select-keys expected [:keys :common-prefixes])
                                              :actual (select-keys actual [:keys :common-prefixes])})))
            (catch Throwable e
              (handle-read-err op e))))

        :final-verify
        (try
          (let [ref-model (folded-fixture-model)
                queries [{:prefix "dir2/a/" :delimiter "/" :start-after nil}
                         {:prefix "dir2/a/" :delimiter "/" :start-after "dir2/a/b/c/deep"}
                         {:prefix "dir2/a/" :delimiter "/" :start-after "dir2/a/a"}]
                list-mismatches
                (vec
                 (for [q queries
                       :let [exp (eprop/expected-list-v2 ref-model q)
                             act (s3/list-objects! conn bucket
                                                    :prefix (:prefix q)
                                                    :delimiter (:delimiter q)
                                                    :start-after (:start-after q)
                                                    :structured? true)]
                       :when (or (not= (:keys exp) (vec (:keys act)))
                                 (not= (:common-prefixes exp) (vec (:common-prefixes act))))]
                   {:query q
                    :expected (select-keys exp [:keys :common-prefixes])
                    :actual (select-keys act [:keys :common-prefixes])}))
                batch-present (into #{} (map :key) (s3/list-objects! conn bucket :prefix "batch/"))
                ghost-keys (vec (filter batch-present (:deleted-batch-keys @state)))]
            (if (and (empty? list-mismatches) (empty? ghost-keys))
              (assoc op :type :ok :value {:queries-verified (count queries)
                                          :deleted-checked (count (:deleted-batch-keys @state))})
              (assoc op :type :fail :error {:list-mismatches list-mismatches
                                            :ghost-deleted-keys ghost-keys})))
          (catch Throwable e
            (handle-read-err op e))))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn batch-delete-folded-list-checker
  "Checker for `:ephyra-batch-delete-folded-list` ensuring duplicate/unordered
  `DeleteObjects` never hits the 10s `BUG-NEW-1` lock self-deadlock and
  `ListObjectsV2(delimiter=\"/\", start-after=...)` matches the folded-prefix oracle."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [client-ops (vec (h/filter #(not= :nemesis (:process %)) history))
            oks (filter #(= :ok (:type %)) client-ops)
            fails (filter #(= :fail (:type %)) client-ops)
            batch-oks (filter #(= :duplicate-batch-delete (:f %)) oks)
            batch-fails (filter #(= :duplicate-batch-delete (:f %)) fails)
            list-oks (filter #(= :folded-list (:f %)) oks)
            list-fails (filter #(= :folded-list (:f %)) fails)
            final-oks (filter #(= :final-verify (:f %)) oks)
            final-fails (filter #(= :final-verify (:f %)) fails)
            max-dur (if (seq batch-oks)
                      (apply max (map #(long (get-in % [:value :duration-ms] 0)) batch-oks))
                      0)]
        (cond
          (empty? client-ops)
          {:valid? :unknown :reason :empty-history}

          (or (empty? batch-oks) (empty? list-oks) (empty? final-oks))
          {:valid? false
           :reason :vacuous-coverage
           :batch-delete-oks (count batch-oks)
           :folded-list-oks (count list-oks)
           :final-verify-oks (count final-oks)}

          (or (seq batch-fails) (seq list-fails) (seq final-fails))
          {:valid? false
           :reason :batch-delete-or-folded-list-failure
           :batch-fails (mapv #(select-keys % [:node :error]) batch-fails)
           :list-fails (mapv #(select-keys % [:node :error]) list-fails)
           :final-fails (mapv #(select-keys % [:node :error]) final-fails)}

          :else
          {:valid? true
           :batch-delete-oks (count batch-oks)
           :max-batch-delete-ms max-dur
           :folded-list-oks (count list-oks)
           :final-verify-nodes (count final-oks)})))))

(defn batch-delete-folded-list-workload
  "Jepsen workload testing concurrent duplicate/unordered `DeleteObjects` (`BUG-NEW-1`)
  and `ListObjectsV2` folded-prefix + `StartAfter` convergence."
  [opts]
  (let [state (atom {:live-batch-keys {} :deleted-batch-keys #{}})
        plan (resolve-ephyra-plan opts 12)
        seq-id (atom 0)
        key-count (max 4 (long (:key-count opts 6)))
        max-batch-ms (long (or (:max-batch-delete-ms opts) 8000))
        batch-key (fn [idx] (str "batch/k-" (mod idx key-count)))
        put-gen (fn [_ _]
                  (let [n (swap! seq-id inc)]
                    {:type :invoke :f :put-batch-key :value {:key (batch-key n)}}))
        del-gen (fn [_ _]
                  (let [i (rand-int key-count)
                        j (mod (inc i) key-count)]
                    {:type :invoke :f :duplicate-batch-delete
                     :value {:entries [{:key (batch-key j)}
                                       {:key (batch-key i)}
                                       {:key (batch-key j)}
                                       {:key "batch/nonexistent-key"}
                                       {:key (batch-key i)}]}}))
        list-gen (fn [_ _]
                   (let [sa (rand-nth [nil "dir2/a/b/c/deep" "dir2/a/a" "dir2/a/z"])]
                     {:type :invoke :f :folded-list
                      :value {:prefix "dir2/a/" :delimiter "/" :start-after sa}}))]
    {:client (BatchDeleteFoldedListClient. nil (:bucket opts "jepsen") max-batch-ms state)
     :warmup-generator (gen/phases
                        (gen/once {:type :invoke :f :seed-tree})
                        (gen/once {:type :invoke :f :folded-list
                                   :value {:prefix "dir2/a/"
                                           :delimiter "/"
                                           :start-after "dir2/a/b/c/deep"
                                           :seed (:seed plan)}}))
     :generator (gen/mix [put-gen put-gen del-gen list-gen])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :final-verify}))
     :checker (batch-delete-folded-list-checker)}))

;; ---------------------------------------------------------------------------
;; 3. :ephyra-obs-restart-gate
;; ---------------------------------------------------------------------------

(def ^:private compression-lock-timeout-re
  #"(?i)(?:Lock acquisition timeout.*\.compression\.json|\.compression\.json.*Lock acquisition timeout)")

(def ^:private namespace-lock-quorum-re
  #"(?i)(?:NamespaceLockQuorumUnavailable|Namespace lock quorum unavailable)")

(def ^:private compression-persist-error-re
  #"(?i)Failed to persist compression total to backend")

(defn scan-compression-lock-errors
  "Pure log scanner detecting `BUG-NEW-2` `.compression.json` lock-timeout and
  `NamespaceLockQuorumUnavailable` signatures in RustFS logs."
  [log-text]
  (let [lines (if (string? log-text) (str/split-lines log-text) [])]
    (reduce (fn [acc line]
              (let [timeout? (boolean (re-find compression-lock-timeout-re line))
                    quorum? (boolean (re-find namespace-lock-quorum-re line))
                    persist? (boolean (re-find compression-persist-error-re line))
                    hit? (or timeout? quorum? persist?)]
                (cond-> acc
                  timeout? (update :lock-timeout-count inc)
                  quorum? (update :quorum-unavailable-count inc)
                  persist? (update :persist-failed-count inc)
                  hit? (-> (update :total-errors inc)
                           (update :samples #(if (< (count %) 10) (conj % line) %))))))
            {:total-errors 0
             :lock-timeout-count 0
             :quorum-unavailable-count 0
             :persist-failed-count 0
             :samples []}
            lines)))

(def ^:private seconds-bucket-re
  #"^(rustfs_.+_seconds)_bucket$")

(defn audit-seconds-histograms
  "Pure Prometheus exposition analyzer verifying `BUG-NEW-3`: every
  `rustfs_*_seconds_bucket` histogram must expose sub-second bucket boundaries
  (`le <= 0.005`), rather than falling back to OTel's default `[5, 10, ...]`."
  [prom-text]
  (let [samples (metrics/parse-prometheus-text prom-text)
        by-family (reduce (fn [acc {:keys [name labels]}]
                            (if-let [[_ family] (re-matches seconds-bucket-re (str name))]
                              (let [le-raw (get labels "le")
                                    le-val (when (and le-raw (not= "+Inf" le-raw))
                                             (try (Double/parseDouble le-raw) (catch NumberFormatException _ nil)))]
                                (update acc family (fnil conj #{}) le-val))
                              acc))
                          (sorted-map)
                          samples)
        missing (vec
                 (for [[family les] by-family
                       :let [finite (remove nil? les)]
                       :when (not-any? #(<= (double %) 0.005) finite)]
                   {:metric family
                    :min-le (when (seq finite) (apply min finite))
                    :bucket-count (count finite)}))]
    {:histogram-count (count by-family)
     :histograms (vec (keys by-family))
     :missing-subsecond-buckets missing
     :ok? (and (pos? (count by-family)) (empty? missing))}))

(defn inspect-compression-logs!
  "Scan active cluster nodes' RustFS log file (and systemd journald if present)
  for `BUG-NEW-2` `.compression.json` lock-timeout / quorum-unavailable errors."
  [test]
  (let [nodes (vec (:nodes test))]
    (if (empty? nodes)
      {:logs-inspected? false}
      (try
        (let [per-node
              (c/on-nodes test nodes
                          (fn [_ _]
                            (let [cmd (str "cat " rdb/log-file " 2>/dev/null; "
                                           "if command -v journalctl >/dev/null 2>&1; then "
                                           "journalctl -u rustfs --no-pager -n 5000 2>/dev/null || true; fi")
                                  raw (c/su (c/exec :sh :-c cmd))]
                              (scan-compression-lock-errors (str raw)))))]
          {:logs-inspected? true
           :nodes-inspected (count per-node)
           :total-errors (reduce + 0 (map :total-errors (vals per-node)))
           :lock-timeout-count (reduce + 0 (map :lock-timeout-count (vals per-node)))
           :quorum-unavailable-count (reduce + 0 (map :quorum-unavailable-count (vals per-node)))
           :persist-failed-count (reduce + 0 (map :persist-failed-count (vals per-node)))
           :per-node per-node})
        (catch Throwable e
          {:logs-inspected? false :error (.getMessage e)})))))

(defrecord ObsRestartGateClient [conn http endpoint bucket state]
  client/Client
  (open! [this test node]
    (let [ep (topo/endpoint-url node (:s3-port test 9000))]
      (assoc this
             :node node
             :endpoint ep
             :conn (make-node-client test node)
             :http (admin/make-http-client (:request-timeout-ms test 5000)))))

  (setup! [_ test]
    (let [c (make-node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (finally (s3/close-client! c)))))

  (invoke! [this test op]
    (let [op (assoc op :node (:node this))]
      (case (:f op)
        :obs-put
        (let [{:keys [key seed]} (:value op)
              payload (str/join "\n" (repeat 64 (str "rustfs-obs-compressible-" seed "-" key)))]
          (try
            (let [{:keys [sha256]} (s3/put-object! conn bucket key payload)]
              (swap! state assoc-in [:objects key] sha256)
              (assoc op :type :ok :value {:key key :sha256 sha256}))
            (catch Throwable e
              (handle-write-err op e))))

        :obs-get
        (let [k (or (get-in op [:value :key]) (first (keys (:objects @state))))]
          (if-not k
            (assoc op :type :fail :error :no-obs-objects-yet)
            (try
              (let [{:keys [sha256]} (s3/get-object! conn bucket k)
                    expected (get-in @state [:objects k])]
                (if (or (nil? expected) (= expected sha256))
                  (assoc op :type :ok :value {:key k :sha256 sha256})
                  (assoc op :type :fail :error {:reason :obs-payload-mismatch
                                                :key k :expected expected :actual sha256})))
              (catch Throwable e
                (handle-read-err op e)))))

        :obs-restart-audit
        (try
          (let [expected-map (:objects @state)
                corrupt-keys
                (vec
                 (for [[k exp-sha] expected-map
                       :let [res (try
                                   (s3/get-object! conn bucket k)
                                   (catch Throwable e
                                     {:error (s3/classify-exception e)}))]
                       :when (not= exp-sha (:sha256 res))]
                   {:key k :expected exp-sha :actual res}))
                log-audit (inspect-compression-logs! test)
                m-resp (admin/scrape-prometheus-metrics {:http http
                                                       :endpoint endpoint
                                                       :path (:metrics-path test "/metrics")
                                                       :access-key (:access-key test "rustfsadmin")
                                                       :secret-key (:secret-key test "rustfsadmin")})
                hist-audit (if (:ok? m-resp)
                             (audit-seconds-histograms (:body m-resp))
                             {:ok? false :histogram-count 0 :scrape-status (:status m-resp)})
                ok? (and (empty? corrupt-keys)
                         (true? (:logs-inspected? log-audit))
                         (zero? (long (:total-errors log-audit 0)))
                         (true? (:ok? hist-audit)))]
            (if ok?
              (assoc op :type :ok :value {:verified-objects (count expected-map)
                                          :log-audit (dissoc log-audit :per-node)
                                          :histogram-audit hist-audit})
              (assoc op :type :fail :error {:corrupt-keys corrupt-keys
                                            :log-audit log-audit
                                            :histogram-audit hist-audit})))
          (catch Throwable e
            (handle-read-err op e))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn obs-restart-gate-checker
  "Checker for `:ephyra-obs-restart-gate` enforcing post-restart data survival,
  zero `.compression.json` lock-timeout / quorum-unavailable errors (`BUG-NEW-2`),
  and sub-second `rustfs_*_seconds_bucket` Prometheus boundaries (`BUG-NEW-3`)."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [client-ops (vec (h/filter #(not= :nemesis (:process %)) history))
            oks (filter #(= :ok (:type %)) client-ops)
            fails (filter #(= :fail (:type %)) client-ops)
            put-oks (count (filter #(= :obs-put (:f %)) oks))
            audit-oks (filter #(= :obs-restart-audit (:f %)) oks)
            audit-fails (filter #(= :obs-restart-audit (:f %)) fails)
            get-fails (filter #(= :obs-get (:f %)) fails)]
        (cond
          (empty? client-ops)
          {:valid? :unknown :reason :empty-history}

          (or (zero? put-oks) (empty? audit-oks))
          {:valid? false
           :reason :vacuous-coverage
           :obs-put-oks put-oks
           :audit-oks (count audit-oks)
           :audit-fails (mapv #(select-keys % [:node :error]) audit-fails)}

          (or (seq audit-fails) (seq get-fails))
          {:valid? false
           :reason :obs-restart-gate-failure
           :audit-fails (mapv #(select-keys % [:node :error]) audit-fails)
           :get-fails (mapv #(select-keys % [:node :error]) get-fails)}

          :else
          {:valid? true
           :obs-put-oks put-oks
           :audit-nodes (count audit-oks)})))))

(defn obs-restart-gate-workload
  "Jepsen workload exercising rolling/simultaneous restarts with OTLP/Prometheus
  metrics enabled to gate `BUG-NEW-2` (`.compression.json` lock storm) and
  `BUG-NEW-3` (sub-second `rustfs_*_seconds_bucket` boundaries)."
  [opts]
  (let [state (atom {:objects {}})
        seq-id (atom 0)
        key-count (max 4 (long (:key-count opts 6)))
        put-gen (fn [_ _]
                  (let [n (swap! seq-id inc)]
                    {:type :invoke :f :obs-put
                     :value {:key (str "obs-k-" (mod n key-count)) :seed n}}))
        get-gen (fn [_ _]
                  {:type :invoke :f :obs-get
                   :value {:key (str "obs-k-" (rand-int key-count))}})]
    {:client (ObsRestartGateClient. nil nil nil (:bucket opts "jepsen") state)
     :db-env {:RUSTFS_OBS_METRIC_INTERVAL_MS "5000"}
     :warmup-generator (gen/once {:type :invoke :f :obs-put :value {:key "obs-k-0" :seed 0}})
     :generator (gen/mix [put-gen put-gen get-gen])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :obs-restart-audit}))
     :checker (obs-restart-gate-checker)}))

(def ephyra-workloads
  {:ephyra-ssec-mpu-versions ssec-mpu-versions-workload
   :ephyra-batch-delete-folded-list batch-delete-folded-list-workload
   :ephyra-obs-restart-gate obs-restart-gate-workload})
