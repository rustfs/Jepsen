(ns rustfs.jepsen.advanced-checkers
  "Dedicated Jepsen checkers for the 10 advanced chaos & upgrade workloads:
    1. rolling-upgrade-rollback-checker      (#6747, #5922, #8003, #9815)
    2. cross-pool-lock-and-dual-commit-checker (#9081)
    3. ec1-rejoin-and-double-fault-checker   (#9480, #8953, #9474, #9815)
    4. donor-shard-provenance-checker
    5. quota-v2-sharded-chaos-checker        (#9807)
    6. slow-lock-rpc-h2-chaos-checker        (#7962, #9811, #8843)
    7. s3-tables-rename-chaos-checker        (#9421, #8993)
    8. versioned-site-repl-bulk-purge-checker (#9068, #9670)
    9. worm-adversarial-chaos-checker
   10. fresh-cluster-mrf-no-legacy-storm-checker (#9810, #9790)

  Every checker fails closed (`:valid? false`) on any observed invariant
  violation and returns `:valid? :unknown` (never a vacuous `true`) whenever
  required transitions, probes, or post-heal verifications were not observed."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [rustfs.jepsen.checker :as rcheck]))

(defn- ok-ops [history f]
  (filter #(and (= :ok (:type %)) (= f (:f %))) history))

(defn- completed-ops [history f]
  (filter #(and (#{:ok :fail :info} (:type %)) (= f (:f %))) history))

(defn- error-status-code [op]
  (let [err (:error op)]
    (when (sequential? err)
      (second err))))

(defn- error-code-str [op]
  (let [err (:error op)]
    (when (sequential? err)
      (nth err 2 nil))))

(defn- http-503? [op]
  (let [v (:value op)
        status (or (when (map? v) (:status v)) (error-status-code op))
        code (or (when (map? v) (:code v)) (error-code-str op))]
    (boolean
     (or (and (map? v) (true? (:http-503? v)))
         (= 503 status)
         (contains? #{"ServiceUnavailable" "SlowDown"} code)))))

(defn- http-500? [op]
  (let [v (:value op)
        status (or (when (map? v) (:status v)) (error-status-code op))
        code (or (when (map? v) (:code v)) (error-code-str op))]
    (boolean
     (or (= 500 status)
         (= "InternalError" code)))))

;; ---------------------------------------------------------------------------
;; 1. Rolling Upgrade & Rollback Checker (#6747, #5922, #8003, #9815)
;; ---------------------------------------------------------------------------

(defn rolling-upgrade-rollback-checker
  "Verifies mixed-version rolling upgrade (`old -> new`) and rolling rollback
  (`new -> old`):
    1. Both upgrade (`:upgrade-node`) and rollback (`:rollback-node`) transitions
       must be observed (otherwise `:valid? :unknown`).
    2. Zero HTTP 503 GET responses on surviving nodes across all mixed-version windows.
    3. `/minio/health/cluster` returns HTTP 200 whenever quorum holds.
    4. 100% bit-exact SHA-256 preservation of all live acknowledged objects across
       mid-run reads and post-heal verification on every node."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [upgrade-ops (filter #(and (= :nemesis (:process %))
                                      (= :upgrade-node (:f %))
                                      (= :info (:type %))
                                      (map? (:value %))
                                      (not (:skipped? (:value %))))
                                history)
            rollback-ops (filter #(and (= :nemesis (:process %))
                                       (= :rollback-node (:f %))
                                       (= :info (:type %))
                                       (map? (:value %))
                                       (not (:skipped? (:value %))))
                                 history)
            by-key (rcheck/mutation-intervals history #{:upgrade-put :upgrade-delete})
            ok-puts (ok-ops history :upgrade-put)
            get-503-errors
            (for [op (completed-ops history :upgrade-get)
                  :when (http-503? op)]
              {:type :mixed-version-get-503
               :index (:index op)
               :key (get-in op [:value :key])
               :error (:error op)})
            mid-read-errors
            (for [op (rcheck/paired-ok-ops history #{:upgrade-get})
                  :let [{:keys [key found? sha256]} (:value op)
                        key-intervals (get by-key key)
                        put-intervals (filterv #(= :upgrade-put (:f %)) key-intervals)
                        has-del? (some #(= :upgrade-delete (:f %)) key-intervals)]
                  :when (seq key-intervals)
                  :let [{:keys [valid-shas must-exist? unknown-write?]}
                        (rcheck/visible-write-shas put-intervals (:start op) (:index op))
                        err (cond
                              (and (not found?) must-exist? (not has-del?))
                              {:type :upgrade-acknowledged-key-lost :key key :index (:index op)}

                              (and found? (not unknown-write?) (seq valid-shas)
                                   (not (contains? valid-shas sha256)))
                              {:type :upgrade-payload-corrupted
                               :key key :index (:index op) :expected valid-shas :actual sha256})]
                  :when err]
              err)
            health-probes (ok-ops history :cluster-health-probe)
            health-errors
            (for [op health-probes
                  :let [{:keys [endpoint cluster-status quorum-holds?]} (:value op)]
                  :when (and (not (false? quorum-holds?))
                             (not= 200 cluster-status))]
              {:type :cluster-health-not-200-with-quorum
               :endpoint endpoint :status cluster-status :index (:index op)})
            verifies (ok-ops history :upgrade-final-verify)
            final-errors
            (concat
             (for [op verifies
                   :let [{:keys [endpoint objects cluster-health-status]} (:value op)]
                   err (concat
                        (when (and (some? cluster-health-status) (not= 200 cluster-health-status))
                          [{:type :cluster-health-not-200-with-quorum
                            :endpoint endpoint :status cluster-health-status}])
                        (for [[k intervals] by-key
                              :let [{:keys [acked candidates]} (rcheck/terminal-candidates intervals)
                                    put-cands (filter #(= :upgrade-put (:f %)) candidates)
                                    valid-shas (set (keep rcheck/candidate-sha256 put-cands))
                                    can-be-absent? (or (empty? acked)
                                                       (some #(= :upgrade-delete (:f %)) candidates))
                                    obs (get objects k)
                                    found? (boolean (:found? obs))]
                              :let [e (cond
                                        (and (not found?) (not can-be-absent?))
                                        {:type :upgrade-acknowledged-key-lost :endpoint endpoint :key k}

                                        (and found? (empty? put-cands) (seq acked))
                                        {:type :upgrade-deleted-key-resurrected :endpoint endpoint :key k}

                                        (and found? (seq valid-shas) (not (contains? valid-shas (:sha256 obs))))
                                        {:type :upgrade-payload-corrupted
                                         :endpoint endpoint :key k :expected valid-shas :actual (:sha256 obs)})]
                              :when e]
                          e))]
               err)
             (when (> (count verifies) 1)
               (let [obs (mapv #(get-in % [:value :objects]) verifies)]
                 (when-not (apply = obs)
                   [{:type :upgrade-cross-node-divergence
                     :endpoints (mapv #(get-in % [:value :endpoint]) verifies)}]))))
            upgrade-observed? (or (seq upgrade-ops)
                                  (some #(true? (get-in % [:value :upgrade-observed?])) verifies))
            rollback-observed? (or (seq rollback-ops)
                                   (some #(true? (get-in % [:value :rollback-observed?])) verifies))
            errors (vec (concat get-503-errors mid-read-errors health-errors final-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (not upgrade-observed?)
                       (not rollback-observed?)
                       (empty? ok-puts)
                       (empty? health-probes)
                       (empty? verifies)) :unknown
                   :else true)
         :upgrade-transitions (count upgrade-ops)
         :rollback-transitions (count rollback-ops)
         :ok-puts (count ok-puts)
         :health-probes (count health-probes)
         :verified-endpoints (count verifies)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 2. Cross-Pool Lock Hygiene & Dual-Commit Checker (#9081, #9821)
;; ---------------------------------------------------------------------------

(defn- lock-entry-field [entry ks]
  (when (map? entry)
    (some (fn [k]
            (let [s (name k)]
              (cond
                (contains? entry k) (get entry k)
                (contains? entry s) (get entry s)
                :else nil)))
          ks)))

(defn- parse-opt-double [v]
  (cond
    (number? v) (double v)
    (string? v) (try (Double/parseDouble (str/trim v)) (catch Throwable _ nil))
    :else nil))

(defn read-lock-entry?
  "Return true when a `/rustfs/admin/v3/top/locks` entry represents a READ lock."
  [entry]
  (when (map? entry)
    (let [raw (lock-entry-field entry [:type :lockType :lock_type :mode])
          lt (when (some? raw) (str/upper-case (str/trim (str raw))))]
      (boolean (contains? #{"READ" "R" "RLOCK" "SHARED"} lt)))))

(defn expired-read-lock?
  "Return true when a `/rustfs/admin/v3/top/locks` entry is a READ lock that
  persists past its TTL (`elapsed_secs > ttl_secs`, including RustFS saturated
  remaining `ttl_secs == 0`, covering `rustfs#9821`)."
  [entry]
  (boolean
   (when (read-lock-entry? entry)
     (let [elapsed (parse-opt-double
                    (lock-entry-field entry [:elapsed_secs :elapsedSecs :elapsed_seconds
                                             :elapsed :age_secs :ageSecs]))
           ttl (parse-opt-double
                (lock-entry-field entry [:ttl_secs :ttlSecs :ttl_seconds
                                         :ttl :lease_secs :leaseSecs]))]
       (and (some? elapsed) (some? ttl) (not (neg? ttl)) (> elapsed ttl))))))

(defn cross-pool-lock-and-dual-commit-checker
  "Verifies multi-pool lock hygiene, cross-pool `If-Match` Multipart Complete,
  concurrent reads, and WORM + Rebalance invariants (`#9081`, `#9821`):
    1. Multi-pool cluster (`pool-count >= 2`) must be verified (never passes on
       single-pool default `--pools 1`).
    2. Post-recovery `/rustfs/admin/v3/top/locks` reports 0 orphan WRITE/READ
       locks and 0 READ locks persisting past TTL (`elapsed_secs > ttl_secs`).
    3. No `(key, version-id)` appears duplicated across pools or in `ListObjectVersions`.
    4. WORM objects cannot be deleted during cross-pool movement and remain intact.
    5. All verified nodes agree on final `ListObjectVersions`."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [writes (concat (ok-ops history :xpool-put)
                           (ok-ops history :xpool-ifmatch-mpu)
                           (ok-ops history :xpool-worm-rebalance-probe))
            reads (ok-ops history :xpool-get)
            worm-breaches
            (for [op (ok-ops history :xpool-worm-rebalance-probe)
                  :when (true? (get-in op [:value :worm-delete-succeeded?]))]
              {:type :xpool-worm-unauthorized-delete
               :key (get-in op [:value :key]) :index (:index op)})
            verifies (ok-ops history :xpool-final-verify)
            unconfigured? (boolean (some #(true? (get-in % [:value :unconfigured?])) verifies))
            live-verifies (remove #(get-in % [:value :unconfigured?]) verifies)
            locks-checked? (boolean (some #(true? (get-in % [:value :top-locks-checked?])) live-verifies))
            test-pools (when (and (map? test) (number? (:pools test))) (long (:pools test)))
            observed-pool-counts (keep #(let [pc (get-in % [:value :pool-count])]
                                          (when (number? pc) (long pc)))
                                       live-verifies)
            effective-pool-count (cond
                                   (seq observed-pool-counts) (apply min observed-pool-counts)
                                   (some? test-pools) test-pools
                                   :else nil)
            multi-pool-ok? (boolean
                            (and (or (nil? test-pools) (>= test-pools 2))
                                 (seq observed-pool-counts)
                                 (every? #(>= % 2) observed-pool-counts)))
            placement-unverified? (boolean
                                   (some #(and (seq (get-in % [:value :listed-versions]))
                                               (false? (get-in % [:value :pool-placement-checked?])))
                                         live-verifies))
            final-errors
            (concat
             (for [op live-verifies
                   :let [{:keys [endpoint leaked-locks expired-read-locks active-locks
                                 dual-pool-versions listed-versions worm-checks]} (:value op)
                         expired-reads (vec (distinct
                                             (concat (or expired-read-locks [])
                                                     (filter expired-read-lock? (or leaked-locks []))
                                                     (filter expired-read-lock? (or active-locks [])))))
                         non-expired-leaked (vec (remove expired-read-lock? (or leaked-locks [])))
                         dp-keys (set (map (juxt :key :version-id) (or dual-pool-versions [])))
                         ver-freqs (frequencies (map (juxt :key :version-id) (or listed-versions [])))
                         list-dups (for [[[k vid] n] ver-freqs
                                         :when (and (> n 1) (not (contains? dp-keys [k vid])))]
                                     {:type :duplicate-version-across-pools
                                      :endpoint endpoint :key k :version-id vid :count n})]
                   err (concat
                        (when (seq expired-reads)
                          [{:type :orphaned-read-lock-past-ttl
                            :endpoint endpoint :count (count expired-reads)
                            :locks (vec (take 8 expired-reads))}])
                        (when (seq non-expired-leaked)
                          [{:type :orphan-cross-pool-locks
                            :endpoint endpoint :count (count non-expired-leaked)
                            :locks (vec (take 8 non-expired-leaked))}])
                        (when (seq dual-pool-versions)
                          [{:type :duplicate-version-across-pools
                            :endpoint endpoint :duplicates (vec (take 8 dual-pool-versions))}])
                        list-dups
                        (for [wc (or worm-checks [])
                              :when (or (not (:found? wc)) (false? (:sha-ok? wc)))]
                          {:type :xpool-worm-object-lost-or-corrupt
                           :endpoint endpoint :key (:key wc) :details wc}))]
               err)
             (when (> (count live-verifies) 1)
               (let [vsets (mapv #(set (map (juxt :key :version-id)
                                            (or (get-in % [:value :listed-versions]) [])))
                                 live-verifies)]
                 (when-not (apply = vsets)
                   [{:type :xpool-cross-node-divergence
                     :endpoints (mapv #(get-in % [:value :endpoint]) live-verifies)}]))))
            errors (vec (concat worm-breaches final-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or unconfigured?
                       (not multi-pool-ok?)
                       placement-unverified?
                       (empty? writes)
                       (empty? reads)
                       (empty? live-verifies)
                       (not locks-checked?)) :unknown
                   :else true)
         :pool-count effective-pool-count
         :multi-pool-verified? multi-pool-ok?
         :pool-placement-verified? (not placement-unverified?)
         :cross-pool-writes (count writes)
         :cross-pool-reads (count reads)
         :verified-endpoints (count live-verifies)
         :top-locks-checked? locks-checked?
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 3. EC:1 (3x1) Degraded Delete, Health & Stale-Rejoin Double-Fault Checker
;;    (#9480, #8953, #9474, #9815)
;; ---------------------------------------------------------------------------

(defn ec1-rejoin-and-double-fault-checker
  "Verifies `3x1` EC:1 resilience across single-node degradation, stale `pool.bin`
  rejoin, and second-drive replacement recovery:
    1. Non-existent `DELETE` while degraded never returns HTTP 500 (`#9474`).
    2. `/minio/health/cluster` returns HTTP 200 during 1-node loss (`#9815`).
    3. Stale-disk rejoin transition was observed (`:rejoin-stale-node` or `:rejoin-observed?`).
    4. All acknowledged keys read back bit-exact SHA-256 across all nodes post-heal."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [by-key (rcheck/mutation-intervals history #{:ec1-put})
            ok-puts (ok-ops history :ec1-put)
            del-ops (completed-ops history :ec1-delete-nonexistent)
            del-500-errors
            (for [op del-ops
                  :when (http-500? op)]
              {:type :degraded-delete-nonexistent-500
               :index (:index op)
               :key (get-in op [:value :key])
               :status (or (get-in op [:value :status]) (error-status-code op))
               :error (:error op)})
            health-probes (ok-ops history :ec1-health-probe)
            health-errors
            (for [op health-probes
                  :let [{:keys [endpoint cluster-status quorum-holds?]} (:value op)]
                  :when (and (not (false? quorum-holds?)) (not= 200 cluster-status))]
              {:type :ec1-cluster-health-not-200
               :endpoint endpoint :status cluster-status :index (:index op)})
            rejoin-ops (filter #(and (= :nemesis (:process %))
                                     (= :rejoin-stale-node (:f %))
                                     (= :info (:type %))
                                     (some? (get-in % [:value :rejoined-node])))
                               history)
            verifies (ok-ops history :ec1-final-verify)
            rejoin-observed? (or (seq rejoin-ops)
                                 (some #(true? (get-in % [:value :rejoin-observed?])) verifies))
            final-errors
            (concat
             (for [op verifies
                   :let [{:keys [endpoint objects cluster-health-status]} (:value op)]
                   err (concat
                        (when (and (some? cluster-health-status) (not= 200 cluster-health-status))
                          [{:type :ec1-cluster-health-not-200
                            :endpoint endpoint :status cluster-health-status}])
                        (for [[k intervals] by-key
                              :let [{:keys [acked candidates]} (rcheck/terminal-candidates intervals)
                                    valid-shas (set (keep rcheck/candidate-sha256 candidates))
                                    obs (get objects k)
                                    found? (boolean (:found? obs))]
                              :when (seq acked)
                              :let [e (cond
                                        (not found?)
                                        {:type :ec1-acknowledged-key-lost :endpoint endpoint :key k}

                                        (and (seq valid-shas) (not (contains? valid-shas (:sha256 obs))))
                                        {:type :ec1-payload-corrupted
                                         :endpoint endpoint :key k :expected valid-shas :actual (:sha256 obs)})]
                              :when e]
                          e))]
               err)
             (when (> (count verifies) 1)
               (let [obs (mapv #(get-in % [:value :objects]) verifies)]
                 (when-not (apply = obs)
                   [{:type :ec1-cross-node-divergence
                     :endpoints (mapv #(get-in % [:value :endpoint]) verifies)}]))))
            errors (vec (concat del-500-errors health-errors final-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? ok-puts)
                       (empty? del-ops)
                       (empty? health-probes)
                       (not rejoin-observed?)
                       (empty? verifies)) :unknown
                   :else true)
         :ok-puts (count ok-puts)
         :degraded-delete-probes (count del-ops)
         :health-probes (count health-probes)
         :rejoin-observed? (boolean rejoin-observed?)
         :verified-endpoints (count verifies)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 4. Equal-Length Donor Shard Provenance Checker
;; ---------------------------------------------------------------------------

(defn donor-shard-provenance-checker
  "Verifies shard-level object provenance under equal-length intact donor `part.1`
  substitution (`:donor-shard-swap`):
    1. `GetObject` NEVER returns HTTP 200 with donor SHA-256 (or any corrupted digest).
    2. Deep heal (`POST /rustfs/admin/v3/heal/{bucket}`, `scanMode=2`) NEVER marks
       a swapped shard `verified_healthy` without repairing it.
    3. Physical on-disk verification (`sha256sum` on `target-node`) MUST prove the
       swapped `part.1` shard no longer contains donor bytes and was physically
       repaired to original target shard bytes — even if S3 `GetObject` succeeded
       via EC parity reconstruction."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [pairs (reduce (fn [acc op]
                            (let [{:keys [target-key target-sha256 donor-key donor-sha256]} (:value op)]
                              (if (and target-key target-sha256 donor-sha256)
                                (assoc acc target-key {:target-sha256 target-sha256
                                                       :donor-key donor-key
                                                       :donor-sha256 donor-sha256})
                                acc)))
                          {}
                          (ok-ops history :seed-target-donor-pair))
            swap-ops (filter #(and (= :nemesis (:process %))
                                   (= :swap-donor-shard (:f %))
                                   (= :info (:type %))
                                   (true? (get-in % [:value :swapped?])))
                             history)
            gets (ok-ops history :provenance-get)
            heals (ok-ops history :provenance-deep-heal)
            swap-observed? (or (seq swap-ops)
                               (some #(true? (get-in % [:value :swap-observed?])) heals))
            get-errors
            (for [op gets
                  :let [{:keys [key status found? sha256 matches-donor?]} (:value op)
                        pair (get pairs key)
                        target-sha (:target-sha256 pair)
                        donor-sha (:donor-sha256 pair)
                        status-200? (or (nil? status) (= 200 status))
                        err (cond
                              (and found? status-200?
                                   (or matches-donor? (and donor-sha (= sha256 donor-sha))))
                              {:type :donor-shard-bytes-served-as-200
                               :key key :donor-sha256 donor-sha :actual-sha256 sha256 :index (:index op)}

                              (and found? status-200? target-sha (not= sha256 target-sha))
                              {:type :provenance-get-corrupt-200
                               :key key :expected target-sha :actual sha256 :index (:index op)})]
                  :when err]
              err)
            heal-errors
            (for [op heals
                  :let [{:keys [marked-verified-healthy-unrepaired?
                                donor-bytes-returned?
                                repaired-or-rejected?
                                physical-shard-checked?
                                physical-shard-still-donor?
                                physical-shard-repaired?
                                physical-shard-check]} (:value op)
                        op-swapped? (or (true? (get-in op [:value :swap-observed?]))
                                        (boolean (seq swap-ops)))]
                  err (cond-> []
                        (true? marked-verified-healthy-unrepaired?)
                        (conj {:type :deep-heal-false-verified-healthy-on-swapped-shard
                               :index (:index op)})

                        (true? donor-bytes-returned?)
                        (conj {:type :donor-shard-bytes-served-as-200
                               :index (:index op)})

                        (false? repaired-or-rejected?)
                        (conj {:type :swapped-shard-unrepaired-after-deep-heal
                               :index (:index op)})

                        (and op-swapped? (true? physical-shard-still-donor?))
                        (conj {:type :swapped-shard-still-contains-donor-bytes
                               :index (:index op)
                               :details physical-shard-check})

                        (and op-swapped?
                             (not (true? physical-shard-still-donor?))
                             (or (false? physical-shard-repaired?)
                                 (and (true? physical-shard-checked?)
                                      (not (true? physical-shard-repaired?)))))
                        (conj {:type :swapped-shard-not-physically-repaired
                               :index (:index op)
                               :details physical-shard-check}))]
              err)
            physical-verified? (boolean (some #(and (true? (get-in % [:value :physical-shard-checked?]))
                                                    (true? (get-in % [:value :physical-shard-repaired?])))
                                              heals))
            errors (vec (concat get-errors heal-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? pairs)
                       (not swap-observed?)
                       (empty? gets)
                       (empty? heals)
                       (not physical-verified?)) :unknown
                   :else true)
         :seeded-pairs (count pairs)
         :swap-observed? (boolean swap-observed?)
         :physical-shard-verified? physical-verified?
         :provenance-gets (count gets)
         :deep-heal-checks (count heals)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 5. Quota v2 Sharded Reclamation & Enforcement Chaos Checker (#9807)
;; ---------------------------------------------------------------------------

(defn- quota-exceeded-op? [op]
  (let [v (:value op)
        code (or (when (map? v) (:code v)) (error-code-str op))
        msg (str (when (map? v) (:message v)) " " (when (sequential? (:error op)) (last (:error op))))]
    (boolean
     (or (and (map? v) (true? (:quota-exceeded? v)))
         (and (string? code) (str/includes? (str/lower-case code) "quota"))
         (str/includes? (str/lower-case msg) "quota")))))

(defn quota-drift-bound-bytes
  "Explicit maximum allowed `|reported - live|` drift (and cross-node spread)
  in bytes for `quota-v2-sharded-chaos-checker`: configurable via
  `:max-quota-drift-bytes`, defaulting to `min(256 KiB, max(4 KiB, 5% of limit))`."
  [limit-bytes opts]
  (if-let [explicit (:max-quota-drift-bytes opts)]
    (long explicit)
    (let [lim (long (or limit-bytes 0))]
      (if (pos? lim)
        (min (* 256 1024) (max 4096 (quot lim 20)))
        (* 256 1024)))))

(defn quota-v2-sharded-chaos-checker
  "Verifies sharded v2 hard bucket quota under high-concurrency PUT, `UploadPart`,
  trailing-slash keys, over-quota probes, deletes, and faults (`#9807`):
    1. Zero false `QuotaExceeded` rejections when live committed bytes + write size
       are strictly below 50% of the configured quota limit.
    2. Explicit `:over-quota-probe? true` writes exceeding hard quota MUST be
       rejected (zero over-quota writes admitted above the hard limit).
    3. Post-heal verification across ALL nodes asserts reported and live bytes
       stay within the hard limit, `|reported - live|` drift stays within an
       explicit bound, and all nodes converge."
  []
  (reify checker/Checker
    (check [_ test history opts]
      (let [write-fs #{:qv2-put :qv2-upload-part :qv2-trailing-slash-put}
            write-ops (filter #(and (#{:ok :fail :info} (:type %))
                                    (contains? write-fs (:f %)))
                              history)
            ok-writes (filter #(= :ok (:type %)) write-ops)
            over-quota-probes (filter #(true? (get-in % [:value :over-quota-probe?])) write-ops)
            over-quota-rejections (filter #(and (not= :ok (:type %)) (quota-exceeded-op? %))
                                          over-quota-probes)
            false-quota-errors
            (for [op write-ops
                  :let [{:keys [key over-quota-probe? limit-bytes live-bytes-before write-bytes]} (:value op)]
                  :when (and (not (true? over-quota-probe?))
                             (quota-exceeded-op? op)
                             (number? limit-bytes) (pos? limit-bytes)
                             (number? live-bytes-before)
                             (< (+ live-bytes-before (long (or write-bytes 0)))
                                (* 0.5 limit-bytes)))]
              {:type :false-quota-exceeded-below-half-limit
               :f (:f op) :key key :index (:index op)
               :live-bytes live-bytes-before :write-bytes (or write-bytes 0) :limit-bytes limit-bytes})
            over-quota-write-errors
            (for [op ok-writes
                  :let [{:keys [key over-quota-probe? limit-bytes live-bytes-after]} (:value op)]
                  :when (or (true? over-quota-probe?)
                            (and (number? limit-bytes) (pos? limit-bytes)
                                 (number? live-bytes-after)
                                 (> live-bytes-after limit-bytes)))]
              {:type :over-quota-write-admitted
               :f (:f op) :key key :index (:index op)
               :live-bytes-after live-bytes-after :limit-bytes limit-bytes})
            verifies (ok-ops history :qv2-final-verify)
            unconfigured? (boolean (some #(true? (get-in % [:value :unconfigured?])) verifies))
            live-verifies (remove #(get-in % [:value :unconfigured?]) verifies)
            effective-limit (some #(let [l (get-in % [:value :limit-bytes])]
                                     (when (and (number? l) (pos? l)) (long l)))
                                  live-verifies)
            drift-bound (quota-drift-bound-bytes effective-limit (merge (when (map? test) test) opts))
            drifts (vec (keep (fn [op]
                                (let [{:keys [reported-used-bytes live-committed-bytes]} (:value op)]
                                  (when (and (number? reported-used-bytes) (number? live-committed-bytes))
                                    (Math/abs (- (long reported-used-bytes) (long live-committed-bytes))))))
                              live-verifies))
            max-observed-drift (when (seq drifts) (apply max drifts))
            verify-errors
            (concat
             (for [op live-verifies
                   :let [{:keys [endpoint limit-bytes reported-used-bytes live-committed-bytes
                                 over-quota-admitted-count false-quota-exceeded-count]} (:value op)
                         op-bound (quota-drift-bound-bytes (or limit-bytes effective-limit)
                                                           (merge (when (map? test) test) opts))
                         drift (when (and (number? reported-used-bytes) (number? live-committed-bytes))
                                 (Math/abs (- (long reported-used-bytes) (long live-committed-bytes))))]
                   err (cond-> []
                         (and (number? limit-bytes) (pos? limit-bytes)
                              (or (and (number? reported-used-bytes) (> reported-used-bytes limit-bytes))
                                  (and (number? live-committed-bytes) (> live-committed-bytes limit-bytes))))
                         (conj {:type :post-heal-usage-exceeds-hard-quota
                                :endpoint endpoint :reported reported-used-bytes
                                :live live-committed-bytes :limit limit-bytes})

                         (and (some? drift) (> drift op-bound))
                         (conj {:type :quota-reported-live-drift-exceeded
                                :endpoint endpoint :reported reported-used-bytes
                                :live live-committed-bytes :drift-bytes drift :max-drift-bytes op-bound})

                         (pos? (long (or over-quota-admitted-count 0)))
                         (conj {:type :over-quota-write-admitted
                                :endpoint endpoint :count over-quota-admitted-count})

                         (pos? (long (or false-quota-exceeded-count 0)))
                         (conj {:type :false-quota-exceeded-below-half-limit
                                :endpoint endpoint :count false-quota-exceeded-count}))]
               err)
             (when (> (count live-verifies) 1)
               (let [eps (mapv #(get-in % [:value :endpoint]) live-verifies)
                     live-vals (vec (keep #(let [v (get-in % [:value :live-committed-bytes])]
                                             (when (number? v) (long v)))
                                          live-verifies))
                     rep-vals (vec (keep #(let [v (get-in % [:value :reported-used-bytes])]
                                            (when (number? v) (long v)))
                                         live-verifies))
                     rep-spread (when (> (count rep-vals) 1)
                                  (- (apply max rep-vals) (apply min rep-vals)))]
                 (cond-> []
                   (and (> (count live-vals) 1) (not (apply = live-vals)))
                   (conj {:type :quota-cross-node-live-divergence
                          :endpoints eps :live-bytes live-vals})

                   (and (some? rep-spread) (> rep-spread drift-bound))
                   (conj {:type :quota-cross-node-reported-divergence
                          :endpoints eps :reported-bytes rep-vals
                          :spread-bytes rep-spread :max-drift-bytes drift-bound})))))
            has-limit? (boolean (some? effective-limit))
            has-reported? (and (seq live-verifies)
                               (every? #(and (number? (get-in % [:value :reported-used-bytes]))
                                             (number? (get-in % [:value :live-committed-bytes])))
                                       live-verifies))
            expected-node-count (when (and (map? test) (seq (:nodes test))) (count (:nodes test)))
            verified-eps (set (keep #(get-in % [:value :endpoint]) live-verifies))
            all-nodes-verified? (if (and expected-node-count (> expected-node-count 1))
                                  (>= (count verified-eps) expected-node-count)
                                  (boolean (seq live-verifies)))
            errors (vec (concat false-quota-errors over-quota-write-errors verify-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or unconfigured?
                       (empty? ok-writes)
                       (empty? over-quota-rejections)
                       (empty? live-verifies)
                       (not has-limit?)
                       (not has-reported?)
                       (not all-nodes-verified?)) :unknown
                   :else true)
         :ok-writes (count ok-writes)
         :over-quota-probes (count over-quota-probes)
         :over-quota-rejections (count over-quota-rejections)
         :verified-snapshots (count live-verifies)
         :verified-endpoints (count verified-eps)
         :max-observed-drift-bytes max-observed-drift
         :drift-bound-bytes drift-bound
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 6. Slow Lock RPC & HTTP/2 Streaming Chaos Checker (#7962, #9811, #8843)
;; ---------------------------------------------------------------------------

(defn slow-lock-rpc-h2-chaos-checker
  "Verifies cluster resilience under `:slow-lock-peer` (exceeding 3s lock RPC
  deadline) combined with small PUTs and 16 MiB streaming GETs:
    1. Zero `ENHANCE_YOUR_CALM` HTTP/2 GOAWAY storms.
    2. Zero `internode body stalled` streaming read failures.
    3. No `namespace_lock_timeout` avalanche (bounded <= 5 timeouts).
    4. Zero corrupted 16 MiB streaming GET payloads.
    5. Quorum forward progress maintained for both small PUTs and streaming GETs."
  []
  (reify checker/Checker
    (check [_ _test history opts]
      (let [max-lock-timeouts (long (or (:max-lock-timeouts opts) 5))
            small-puts (ok-ops history :h2-small-put)
            stream-gets (ok-ops history :h2-stream-get)
            verifies (ok-ops history :h2-log-metrics-verify)
            logs-inspected? (boolean (some #(true? (get-in % [:value :logs-inspected?])) verifies))
            stream-errors
            (for [op stream-gets
                  :let [{:keys [key found? expected-sha256 actual-sha256]} (:value op)]
                  :when (and expected-sha256 (or (not found?) (not= expected-sha256 actual-sha256)))]
              {:type :streaming-get-payload-corrupted
               :key key :expected expected-sha256 :actual actual-sha256 :index (:index op)})
            verify-errors
            (for [op verifies
                  :let [{:keys [goaway-calm-count internode-body-stalled-count
                                namespace-lock-timeout-count namespace-lock-avalanche?
                                quorum-progress-ok?]} (:value op)]
                  err (cond-> []
                        (pos? (long (or goaway-calm-count 0)))
                        (conj {:type :http2-enhance-your-calm-goaway-storm
                               :count goaway-calm-count})

                        (pos? (long (or internode-body-stalled-count 0)))
                        (conj {:type :internode-body-stalled
                               :count internode-body-stalled-count})

                        (or (true? namespace-lock-avalanche?)
                            (> (long (or namespace-lock-timeout-count 0)) max-lock-timeouts))
                        (conj {:type :namespace-lock-timeout-avalanche
                               :count namespace-lock-timeout-count :max-allowed max-lock-timeouts})

                        (false? quorum-progress-ok?)
                        (conj {:type :quorum-progress-stalled-under-slow-lock-peer}))]
              err)
            errors (vec (concat stream-errors verify-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? small-puts)
                       (empty? stream-gets)
                       (empty? verifies)
                       (not logs-inspected?)) :unknown
                   :else true)
         :ok-small-puts (count small-puts)
         :ok-stream-gets (count stream-gets)
         :logs-inspected? logs-inspected?
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 7. S3 Tables Cross-Namespace Rename Crash-Recovery Checker (#9421, #8993)
;; ---------------------------------------------------------------------------

(defn s3-tables-rename-chaos-checker
  "Verifies concurrent cross-namespace `RenameTable` + snapshot commits under
  kills/disconnects (`#9421`, `#8993`):
    1. Warehouse recovers cleanly across restart (zero permanent HTTP 503
       `active_rename_id` wedge).
    2. Cross-node Iceberg catalog metadata matches across all verified nodes.
    3. Renamed table is never lost or duplicated across namespaces, and zero
       double-commits occur on the same `versionToken`."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [renames (completed-ops history :table-rename)
            commits (ok-ops history :table-snapshot-commit)
            by-base (group-by #(get-in % [:value :base-token]) commits)
            double-commits
            (for [[tok ops] by-base
                  :when (and (some? tok) (> (count ops) 1))]
              {:type :s3-tables-double-commit
               :base-token tok
               :winners (count ops)
               :snapshot-ids (mapv #(get-in % [:value :snapshot-id]) ops)})
            verifies (ok-ops history :table-rename-final-verify)
            unconfigured? (boolean (some #(true? (get-in % [:value :unconfigured?])) verifies))
            live-verifies (remove #(get-in % [:value :unconfigured?]) verifies)
            verify-errors
            (concat
             (for [op live-verifies
                   :let [{:keys [endpoint active-rename-id-stuck? post-heal-rename-503?
                                 table-lost? table-duplicated?]} (:value op)]
                   err (cond-> []
                         (or (true? active-rename-id-stuck?) (true? post-heal-rename-503?))
                         (conj {:type :permanent-503-active-rename-id-wedge :endpoint endpoint})

                         (true? table-lost?)
                         (conj {:type :table-lost-during-rename :endpoint endpoint})

                         (true? table-duplicated?)
                         (conj {:type :table-duplicated-after-rename :endpoint endpoint}))]
               err)
             (when (> (count live-verifies) 1)
               (let [catalogs (mapv #(get-in % [:value :catalog-tables]) live-verifies)]
                 (when-not (apply = catalogs)
                   [{:type :cross-node-table-catalog-divergence
                     :endpoints (mapv #(get-in % [:value :endpoint]) live-verifies)}]))))
            rename-observed? (or (seq renames)
                                 (some #(true? (get-in % [:value :rename-attempts-observed?])) live-verifies))
            errors (vec (concat double-commits verify-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or unconfigured?
                       (empty? live-verifies)
                       (not rename-observed?)
                       (empty? commits)) :unknown
                   :else true)
         :rename-ops (count renames)
         :snapshot-commits (count commits)
         :verified-endpoints (count live-verifies)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 8. Versioned Site-Replication Bulk Purge Checker (#9068, #9670)
;; ---------------------------------------------------------------------------

(defn versioned-site-repl-bulk-purge-checker
  "Verifies versioned `dual-3x2` bulk `DeleteObjects` (up to 1,000 keys, with and
  without `VersionId`) and force-delete under WAN partitions/clog:
    1. Zero `ServiceUnavailable` batch delete failures.
    2. Identical `ListObjectVersions` (versions and delete markers) on Site A & Site B.
    3. Site B disk usage reclaims space after bulk hard-delete purge."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [batches (completed-ops history :site-bulk-delete-objects)
            batch-503-errors
            (for [op batches
                  :let [su-errs (get-in op [:value :service-unavailable-errors])]
                  :when (or (http-503? op) (seq su-errs))]
              {:type :bulk-delete-service-unavailable
               :index (:index op)
               :count (max 1 (count su-errs))
               :details (vec (take 8 su-errs))})
            verifies (ok-ops history :site-bulk-purge-verify)
            unconfigured? (boolean (some #(true? (get-in % [:value :unconfigured?])) verifies))
            live-verifies (remove #(get-in % [:value :unconfigured?]) verifies)
            final-snap (last live-verifies)
            fv (:value final-snap)
            norm-versions (fn [m]
                            (when (map? m)
                              {:versions (set (map (juxt :key :version-id) (or (:versions m) [])))
                               :delete-markers (set (map (juxt :key :version-id) (or (:delete-markers m) [])))}))
            site-a-set (norm-versions (:site-a-versions fv))
            site-b-set (norm-versions (:site-b-versions fv))
            verify-errors
            (when fv
              (cond-> []
                (and site-a-set site-b-set (not= site-a-set site-b-set))
                (conj {:type :site-list-object-versions-divergence
                       :site-a-count (+ (count (:versions site-a-set)) (count (:delete-markers site-a-set)))
                       :site-b-count (+ (count (:versions site-b-set)) (count (:delete-markers site-b-set)))})

                (and (number? (:peak-site-b-bytes fv))
                     (pos? (:peak-site-b-bytes fv))
                     (number? (:post-purge-site-b-bytes fv))
                     (>= (:post-purge-site-b-bytes fv) (:peak-site-b-bytes fv)))
                (conj {:type :site-b-disk-usage-not-reclaimed
                       :peak-bytes (:peak-site-b-bytes fv)
                       :post-purge-bytes (:post-purge-site-b-bytes fv)})))
            errors (vec (concat batch-503-errors verify-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or unconfigured?
                       (empty? batches)
                       (nil? final-snap)
                       (nil? site-a-set)
                       (nil? site-b-set)) :unknown
                   :else true)
         :bulk-delete-batches (count batches)
         :site-a-entries (when site-a-set (+ (count (:versions site-a-set)) (count (:delete-markers site-a-set))))
         :site-b-entries (when site-b-set (+ (count (:versions site-b-set)) (count (:delete-markers site-b-set))))
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 9. WORM / Object Lock Adversarial Contract Checker
;; ---------------------------------------------------------------------------

(def ^:private worm-adversarial-fs
  #{:worm-forged-repl-put
    :worm-forged-repl-delete
    :worm-mpu-overwrite
    :worm-self-copy
    :worm-batch-delete-null
    :worm-retention-downgrade})

(defn worm-adversarial-chaos-checker
  "Verifies S3 Object Lock / WORM immutability under adversarial contract probes
  and cluster chaos faults:
    1. Zero unauthorized mutations, deletes, or retention downgrades succeed
       (forged replication headers, multipart overwrite, self-CopyObject,
       batch delete of null/locked versions, PutObjectRetention downgrade).
    2. All protected COMPLIANCE, GOVERNANCE, and LegalHold objects remain intact
       with bit-exact SHA-256 and unaltered retention/hold metadata post-heal."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [probe-ops (filter #(and (#{:ok :fail :info} (:type %))
                                    (contains? worm-adversarial-fs (:f %)))
                              history)
            probe-categories (set (map :f probe-ops))
            breach-errors
            (for [op probe-ops
                  :when (and (= :ok (:type op))
                             (true? (get-in op [:value :breach?])))]
              {:type (keyword (str (name (:f op)) "-breach"))
               :key (get-in op [:value :key])
               :status (get-in op [:value :status])
               :index (:index op)})
            verifies (ok-ops history :worm-adversarial-verify)
            all-checks (mapcat #(or (get-in % [:value :checks]) []) verifies)
            integrity-errors
            (for [c all-checks
                  :let [{:keys [key found? sha-ok? expected-mode actual-mode
                                expected-retain-until-ms actual-retain-until-ms
                                expected-legal-hold? actual-legal-hold?]} c
                        err (cond
                              (not found?)
                              {:type :worm-protected-object-lost :key key}

                              (false? sha-ok?)
                              {:type :worm-protected-payload-corrupted :key key}

                              (and expected-mode (not= expected-mode actual-mode))
                              {:type :worm-retention-mode-altered
                               :key key :expected expected-mode :actual actual-mode}

                              (and expected-retain-until-ms actual-retain-until-ms
                                   (< actual-retain-until-ms (- expected-retain-until-ms 2000)))
                              {:type :worm-retention-date-shortened
                               :key key :expected expected-retain-until-ms :actual actual-retain-until-ms}

                              (and expected-legal-hold? (false? actual-legal-hold?))
                              {:type :worm-legal-hold-cleared :key key})]
                  :when err]
              err)
            errors (vec (concat breach-errors integrity-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (< (count probe-categories) 2)
                       (empty? all-checks)) :unknown
                   :else true)
         :probe-categories (count probe-categories)
         :verified-protected-objects (count all-checks)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 10. Fresh-Cluster MRF & Usage Backup Checkpoint Resilience Checker (#9810, #9790)
;; ---------------------------------------------------------------------------

(defn fresh-cluster-mrf-no-legacy-storm-checker
  "Verifies that a freshly initialized cluster experiencing transient write
  stalls (`:slow-disk` + `:packet`) and `.usage-cache.bin.bkp` corruption:
    1. Reports `held_unverified_legacy == 0` in MRF responsibilities (`#9810`).
    2. Completes scanner cycles cleanly despite unreadable `.usage-cache.bin.bkp`
       without stalling in `RetryBucket` loops (`#9790`)."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [verifies (ok-ops history :fresh-mrf-verify)
            final-op (last verifies)
            v (:value final-op)
            admin-unavail? (or (nil? v) (true? (:admin-unavailable? v)))
            held (:held-unverified-legacy v)
            cycles-ok? (:scanner-cycles-completed? v)
            bkp-stalled? (:bkp-quorum-stalled? v)
            retry-storm? (:retry-bucket-storm? v)
            errors
            (if admin-unavail?
              []
              (cond-> []
                (and (number? held) (pos? held))
                (conj {:type :fresh-cluster-held-unverified-legacy-nonzero :count held})

                (or (false? cycles-ok?) (true? bkp-stalled?))
                (conj {:type :scanner-stalled-by-unreadable-usage-bkp
                       :scanner-cycles-completed? cycles-ok?
                       :bkp-quorum-stalled? bkp-stalled?})

                (true? retry-storm?)
                (conj {:type :usage-bkp-retry-bucket-storm})))]
        {:valid? (cond
                   (seq errors) false
                   (or admin-unavail?
                       (not (number? held))
                       (not (boolean? cycles-ok?))) :unknown
                   :else true)
         :held-unverified-legacy held
         :scanner-cycles-completed? cycles-ok?
         :errors errors}))))
