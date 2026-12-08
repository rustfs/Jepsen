(ns rustfs.jepsen.ephyra-prop-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [clojure.tools.cli :as tools-cli]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.ephyra-prop :as eprop]
            [rustfs.jepsen.ephyra-workloads :as ework]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.workloads :as workloads])
  (:import [com.sun.net.httpserver HttpExchange HttpHandler HttpServer]
           [java.net InetSocketAddress]
           [java.nio.charset StandardCharsets]
           [java.security MessageDigest]
           [java.util Base64]
           [software.amazon.awssdk.services.s3.model S3Exception]))

(defn- mk-history [ops]
  (h/history (map-indexed (fn [i op] (merge {:index i :time (* i 1000000)} op)) ops)))

(defn- with-mock-s3
  [handler-fn test-fn]
  (let [server (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)
        requests (atom [])]
    (.createContext server "/"
                    (reify HttpHandler
                      (handle [_ exchange]
                        (with-open [^HttpExchange exchange exchange]
                          (let [req-body (with-open [in (.getRequestBody exchange)]
                                           (.readAllBytes in))
                                req {:method (.getRequestMethod exchange)
                                     :path (.getPath (.getRequestURI exchange))
                                     :query (.getQuery (.getRequestURI exchange))
                                     :body req-body
                                     :headers (into {} (map (fn [[k v]] [(str/lower-case k) (vec v)])
                                                            (.getRequestHeaders exchange)))}
                                attempt (count (swap! requests conj req))]
                            (handler-fn exchange req attempt))))))
    (.start server)
    (try
      (with-open [client (s3/make-client {:endpoint (str "http://127.0.0.1:" (.getPort (.getAddress server)))
                                          :access-key "test-ak"
                                          :secret-key "test-sk"
                                          :timeout-ms 3000})]
        (test-fn client requests))
      (finally
        (.stop server 0)))))

(defn- send-response!
  [^HttpExchange exchange status content-type ^bytes body & [extra-headers]]
  (let [hdrs (.getResponseHeaders exchange)]
    (when content-type
      (.set hdrs "Content-Type" content-type))
    (doseq [[k v] extra-headers]
      (.set hdrs (str k) (str v)))
    (.sendResponseHeaders exchange (int status) (long (alength body)))
    (with-open [out (.getResponseBody exchange)]
      (.write out body))))

;; ---------------------------------------------------------------------------
;; 1. SSE-C Header Derivation & Wire Verification (s3.clj)
;; ---------------------------------------------------------------------------

(deftest ssec-header-derivation-and-wire-test
  (testing "ssec-params computes exact AES256 base64 key and base64 MD5"
    (let [raw-key (s3/deterministic-ssec-key 42)
          params (s3/ssec-params raw-key)
          enc (Base64/getEncoder)
          expected-b64 (.encodeToString enc raw-key)
          expected-md5 (.encodeToString enc (.digest (MessageDigest/getInstance "MD5") raw-key))]
      (is (= 32 (alength raw-key)))
      (is (= "AES256" (:algorithm params)))
      (is (= expected-b64 (:key-b64 params)))
      (is (= expected-md5 (:key-md5 params)))
      ;; String base64 key round-trips identically
      (is (= params (s3/ssec-params expected-b64)))))

  (testing "put-object!, get-object! (range), create-multipart-upload!, upload-part!, complete-multipart-upload! send SSE-C and checksum headers"
    (let [key-bytes (s3/deterministic-ssec-key 7)
          expected-ssec (s3/ssec-params key-bytes)
          payload (.getBytes "ephyra-ssec-payload-0123456789" StandardCharsets/UTF_8)]
      (with-mock-s3
        (fn [exchange {:keys [method query headers]} _]
          (cond
            (and (= "PUT" method) (str/includes? (str query) "partNumber=1"))
            (send-response! exchange 200 "application/xml" (byte-array 0)
                            {"ETag" "\"part1-etag\""
                             "x-amz-checksum-crc32" (first (get headers "x-amz-checksum-crc32"))})

            (= "PUT" method)
            (send-response! exchange 200 "application/xml" (byte-array 0)
                            {"ETag" "\"put-etag\""
                             "x-amz-version-id" "v-ssec-1"
                             "x-amz-server-side-encryption-customer-algorithm" "AES256"
                             "x-amz-server-side-encryption-customer-key-MD5" (:key-md5 expected-ssec)})

            (= "GET" method)
            (let [slice (java.util.Arrays/copyOfRange payload 7 15)]
              (send-response! exchange 206 "application/octet-stream" slice
                              {"ETag" "\"put-etag\""
                               "Content-Range" "bytes 7-14/30"
                               "x-amz-server-side-encryption-customer-algorithm" "AES256"
                               "x-amz-server-side-encryption-customer-key-MD5" (:key-md5 expected-ssec)}))

            (and (= "POST" method) (str/includes? (str query) "uploads"))
            (send-response! exchange 200 "application/xml"
                            (.getBytes "<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><UploadId>uid-1</UploadId></InitiateMultipartUploadResult>"
                                       StandardCharsets/UTF_8))

            (and (= "POST" method) (str/includes? (str query) "uploadId=uid-1"))
            (if (contains? headers "x-amz-server-side-encryption-customer-algorithm")
              (send-response! exchange 200 "application/xml"
                              (.getBytes "<CompleteMultipartUploadResult><ETag>\"mpu-etag\"</ETag></CompleteMultipartUploadResult>"
                                         StandardCharsets/UTF_8)
                              {"x-amz-version-id" "v-mpu-1"})
              (send-response! exchange 400 "application/xml"
                              (.getBytes "<Error><Code>InvalidRequest</Code><Message>SSE-C multipart uploads with additional checksums require the customer key for completion.</Message></Error>"
                                         StandardCharsets/UTF_8)))

            :else
            (send-response! exchange 404 "application/xml"
                            (.getBytes "<Error><Code>NoSuchKey</Code></Error>" StandardCharsets/UTF_8))))
        (fn [client requests]
          (let [put-res (s3/put-object! client "b" "k" payload :ssec-key key-bytes)
                get-res (s3/get-object! client "b" "k" :range [7 14] :ssec-key key-bytes)
                uid (s3/create-multipart-upload! client "b" "mpu-k" :ssec-key key-bytes :checksum-algorithm "CRC32")
                part (s3/upload-part! client "b" "mpu-k" uid 1 payload :ssec-key key-bytes :checksum-crc32 :auto)
                keyless-err (try
                              (s3/complete-multipart-upload! client "b" "mpu-k" uid [part]
                                                             :checksum-crc32 (:checksum-crc32 part))
                              nil
                              (catch S3Exception e (s3/classify-exception e)))
                ok-complete (s3/complete-multipart-upload! client "b" "mpu-k" uid [part] :ssec-key key-bytes)]
            (is (= "v-ssec-1" (:version-id put-res)))
            (is (= "AES256" (:ssec-algorithm put-res)))
            (is (= 206 (:status get-res)))
            (is (= "bytes 7-14/30" (:content-range get-res)))
            (is (= "ssec-pay" (:body get-res)))
            (is (= "uid-1" uid))
            (is (= (s3/crc32-base64 payload) (:checksum-crc32 part)))
            (is (= 400 (:status keyless-err)))
            (is (= "InvalidRequest" (:code keyless-err)))
            (is (= "mpu-etag" (:etag ok-complete)))
            (is (= 6 (count @requests)))
            (doseq [idx [0 1 2 3 5]]
              (let [hdrs (:headers (nth @requests idx))]
                (is (= ["AES256"] (get hdrs "x-amz-server-side-encryption-customer-algorithm")))
                (is (= [(:key-b64 expected-ssec)] (get hdrs "x-amz-server-side-encryption-customer-key")))
                (is (= [(:key-md5 expected-ssec)] (get hdrs "x-amz-server-side-encryption-customer-key-md5")))))
            (is (= ["bytes=7-14"] (get-in (nth @requests 1) [:headers "range"])))))))))

(deftest list-objects-delimiter-and-start-after-wire-test
  (testing "list-objects! forwards delimiter and start-after and parses :common-prefixes alongside :keys"
    (with-mock-s3
      (fn [exchange {:keys [query]} attempt]
        (cond
          (= 1 attempt)
          (send-response! exchange 200 "application/xml"
                          (.getBytes (str "<ListBucketResult><IsTruncated>true</IsTruncated>"
                                          "<NextContinuationToken>tok-2</NextContinuationToken>"
                                          "<Contents><Key>dir2/a/leaf</Key><Size>12</Size></Contents>"
                                          "<CommonPrefixes><Prefix>dir2/a/b/</Prefix></CommonPrefixes>"
                                          "</ListBucketResult>")
                                     StandardCharsets/UTF_8))

          (= 2 attempt)
          (send-response! exchange 200 "application/xml"
                          (.getBytes (str "<ListBucketResult><IsTruncated>false</IsTruncated>"
                                          "<CommonPrefixes><Prefix>dir2/a/z/</Prefix></CommonPrefixes>"
                                          "</ListBucketResult>")
                                     StandardCharsets/UTF_8))))
      (fn [client requests]
        (let [res (s3/list-objects! client "bkt"
                                    :prefix "dir2/a/"
                                    :delimiter "/"
                                    :start-after "dir2/a/a"
                                    :max-keys 2)]
          (is (= ["dir2/a/leaf"] (:keys res)))
          (is (= ["dir2/a/b/" "dir2/a/z/"] (:common-prefixes res)))
          (is (= 2 (:pages res)))
          (is (str/includes? (:query (first @requests)) "delimiter=/"))
          (is (str/includes? (:query (first @requests)) "start-after=dir2/a/a"))
          (is (not (str/includes? (:query (second @requests)) "start-after="))))))))

;; ---------------------------------------------------------------------------
;; 2. Seed Determinism, Oracle Semantics & ddmin Shrinker (ephyra_prop.clj)
;; ---------------------------------------------------------------------------

(deftest deterministic-generator-and-replay-test
  (let [ops-a (eprop/generate-ops 20261208 :iteration 0 :length 24)
        ops-b (eprop/generate-ops 20261208 :iteration 0 :length 24)
        ops-c (eprop/generate-ops 20261208 :iteration 1 :length 24)]
    (is (= 24 (count ops-a)))
    (is (= ops-a ops-b))
    (is (not= ops-a ops-c))
    (is (= {:mode :seed :seed 4728111709203348496 :iteration 0}
           (eprop/parse-replay-spec "4728111709203348496:0")))
    (is (= {:mode :seed :seed 202612083 :iteration 56}
           (eprop/parse-replay-spec "202612083:56")))
    (is (= {:mode :ops :ops [{:op :put :key "k" :size 0}]}
           (eprop/parse-replay-spec "[{:op :put :key \"k\" :size 0}]")))))

(deftest s3-state-machine-oracle-test
  (testing "version stacks, DeleteMarkers, and hard-delete non-resurrection"
    (let [m0 (eprop/initial-model :versioned? true)
          [m1 p1] (eprop/step-model m0 {:op :put :key "k1" :payload-seed 1 :size 64})
          [m2 p2] (eprop/step-model m1 {:op :put :key "k1" :payload-seed 2 :size 64})
          [m3 dm] (eprop/step-model m2 {:op :delete :key "k1"})
          [_ g-latest] (eprop/step-model m3 {:op :get :key "k1"})
          [_ g-old] (eprop/step-model m3 {:op :get :key "k1" :version-id (:version-id p1)})
          [m4 _] (eprop/step-model m3 {:op :delete :key "k1" :version-id (:version-id dm)})
          [_ g-after-dm-del] (eprop/step-model m4 {:op :get :key "k1"})
          [m5 _] (eprop/step-model m4 {:op :delete :key "k1" :version-id (:version-id p1)})
          [_ g-purged] (eprop/step-model m5 {:op :get :key "k1" :version-id (:version-id p1)})]
      (is (= 404 (:status g-latest)))
      (is (= 200 (:status g-old)))
      (is (= (:sha256 p1) (:sha256 g-old)))
      (is (= 200 (:status g-after-dm-del)))
      (is (= (:sha256 p2) (:sha256 g-after-dm-del)))
      (is (= 404 (:status g-purged)))))

  (testing "0-byte suffix range returns 416 InvalidRange"
    (let [m0 (eprop/initial-model :versioned? false)
          [m1 _] (eprop/step-model m0 {:op :put :key "empty" :size 0})
          [_ r416] (eprop/step-model m1 {:op :get-range :key "empty" :suffix-bytes 16})]
      (is (= {:status 416 :code "InvalidRange"} r416))))

  (testing "SSE-C key validation, keyless SSE-C+checksum 400 gate, and cross-part MPU range slices"
    (let [m0 (eprop/initial-model :versioned? true)
          parts [{:part-number 1 :payload-seed 10 :size 100}
                 {:part-number 2 :payload-seed 20 :size 60}]
          [m1 rejected] (eprop/step-model m0 {:op :mpu-complete :key "mpu-bad" :parts parts
                                              :ssec-key-id :k1 :checksum-algorithm "CRC32"
                                              :complete-with-ssec? false})
          [m2 ok-mpu] (eprop/step-model m1 {:op :mpu-complete :key "mpu-ok" :parts parts
                                            :reverse-order? true :ssec-key-id :k1
                                            :checksum-algorithm "CRC32" :complete-with-ssec? true})
          [_ missing-k] (eprop/step-model m2 {:op :get :key "mpu-ok"})
          [_ wrong-k] (eprop/step-model m2 {:op :get :key "mpu-ok" :ssec-key-id :wrong-key})
          [_ seam-ok] (eprop/step-model m2 {:op :get-range :key "mpu-ok"
                                            :range-spec [90 109] :ssec-key-id :k1})
          expected-seam (java.util.Arrays/copyOfRange (eprop/mpu-assembled-bytes parts) 90 110)]
      (is (= {:status 400 :code "InvalidRequest"} rejected))
      (is (nil? (get-in m1 [:objects "mpu-bad"])))
      (is (= 200 (:status ok-mpu)))
      (is (= 160 (:size ok-mpu)))
      (is (= {:status 400 :code "InvalidRequest"} missing-k))
      (is (= {:status 403 :code "AccessDenied"} wrong-k))
      (is (= 206 (:status seam-ok)))
      (is (= "bytes 90-109/160" (:content-range seam-ok)))
      (is (= (s3/sha256-hex expected-seam) (:sha256 seam-ok)))))

  (testing "ListObjectsV2 folds CommonPrefixes BEFORE filtering by StartAfter (Round 5 Section 3.2)"
    (let [m0 (eprop/initial-model :versioned? false)
          m1 (reduce (fn [m k] (first (eprop/step-model m {:op :put :key k :body k})))
                     m0
                     ["dir2/a/leaf" "dir2/a/b/c/deep2" "dir2/a/z/item" "dir2/b/item"])
          res-deep (eprop/expected-list-v2 m1 {:prefix "dir2/a/" :delimiter "/" :start-after "dir2/a/b/c/deep"})
          res-a (eprop/expected-list-v2 m1 {:prefix "dir2/a/" :delimiter "/" :start-after "dir2/a/a"})
          res-all (eprop/expected-list-v2 m1 {:prefix "dir2/a/" :delimiter "/"})]
      ;; "dir2/a/b/" < "dir2/a/b/c/deep", so "dir2/a/b/" is skipped; "dir2/a/leaf" and "dir2/a/z/" remain!
      (is (= ["dir2/a/leaf"] (:keys res-deep)))
      (is (= ["dir2/a/z/"] (:common-prefixes res-deep)))
      (is (= ["dir2/a/leaf"] (:keys res-a)))
      (is (= ["dir2/a/b/" "dir2/a/z/"] (:common-prefixes res-a)))
      (is (= ["dir2/a/b/" "dir2/a/z/"] (:common-prefixes res-all)))))

  (testing "verify-trace detects model divergence and passes matching traces"
    (let [m0 (eprop/initial-model :versioned? false)
          trace-ok [{:op {:op :put :key "k1" :payload-seed 5 :size 0}
                     :observed {:status 200 :version-id "null"}}
                    {:op {:op :get-range :key "k1" :suffix-bytes 8}
                     :observed {:status 416 :code "InvalidRange"}}
                    {:op {:op :batch-delete :entries [{:key "k1"} {:key "k1"} {:key "absent"}]}
                     :observed {:status 200 :errors []}}]
          trace-bug (assoc-in trace-ok [1 :observed] {:status 200 :length 0})
          v-ok (eprop/verify-trace m0 trace-ok)
          v-bug (eprop/verify-trace m0 trace-bug)]
      (is (true? (:valid? v-ok)))
      (is (false? (:valid? v-bug)))
      (is (= :status-mismatch (:reason (first (:failures v-bug))))))))

(deftest ddmin-shrinker-minimality-test
  (testing "ddmin shrinks noisy 24-op trace with a 2-op zero-byte suffix range bug to exact 2 ops"
    (let [noise (vec (remove #(= :get-range (:op %)) (eprop/generate-ops 99 :length 40)))
          noise (subvec noise 0 22)
          trigger [{:op :put :key "zero-target" :size 0}
                   {:op :get-range :key "zero-target" :suffix-bytes 10}]
          full-ops (vec (concat (subvec noise 0 10)
                                [(first trigger)]
                                (subvec noise 10 18)
                                [(second trigger)]
                                (subvec noise 18)))
          bug-pred (fn [cand]
                     ;; Simulate buggy server returning 200 instead of 416 on 0-byte suffix range.
                     (loop [present #{} [op & more] cand]
                       (when op
                         (case (:op op)
                           :put (recur (if (zero? (long (:size op 0)))
                                         (conj present (:key op))
                                         (disj present (:key op)))
                                       more)
                           (:delete :batch-delete) (recur (disj present (:key op)) more)
                           :get-range (if (and (:suffix-bytes op) (contains? present (:key op)))
                                        true
                                        (recur present more))
                           (recur present more)))))
          res (eprop/shrink-ops-with-stats full-ops bug-pred)]
      (is (= 24 (:initial-count res)))
      (is (= 2 (:final-count res)))
      (is (= trigger (:minimal-ops res)))
      (is (> (:reduction-ratio res) 0.9))))

  (testing "ddmin shrinks duplicate batch-delete BUG-NEW-1 trace to single offending op"
    (let [noise (eprop/generate-ops 7 :length 19)
          dup-op {:op :batch-delete :entries [{:key "k1"} {:key "k2"} {:key "k1"}]}
          full-ops (vec (concat (subvec noise 0 8) [dup-op] (subvec noise 8)))
          has-dup-batch? (fn [cand]
                           (boolean
                            (some (fn [op]
                                    (and (= :batch-delete (:op op))
                                         (let [ks (map :key (:entries op))]
                                           (not= (count ks) (count (distinct ks))))))
                                  cand)))
          shrunk (eprop/shrink-ops full-ops has-dup-batch?)]
      (is (= [dup-op] shrunk)))))

;; ---------------------------------------------------------------------------
;; 3. Ephyra Workloads, CLI Options & Checkers (ephyra_workloads.clj / core.clj)
;; ---------------------------------------------------------------------------

(deftest ephyra-cli-and-128node-workload-construction-test
  (testing "--ephyra-seed and --ephyra-replay CLI options parse cleanly"
    (let [{:keys [options errors]} (tools-cli/parse-opts
                                    ["--topology" "128x4"
                                     "-w" "ephyra-ssec-mpu-versions"
                                     "--ephyra-seed" "12345"
                                     "--ephyra-replay" "12345:7"
                                     "--host-template" "n%03d"]
                                    core/cli-opts)]
      (is (nil? errors))
      (is (= :128x4 (:topology options)))
      (is (= 12345 (:ephyra-seed options)))
      (is (= "12345:7" (:ephyra-replay options)))))

  (testing "all 3 Ephyra workloads instantiate cleanly across :32x2, :64x2, :128x2, and :128x4"
    (doseq [[topo expected-n] [[:32x2 32] [:64x2 64] [:128x2 128] [:128x4 128]]
            w [:ephyra-ssec-mpu-versions
               :ephyra-batch-delete-folded-list
               :ephyra-obs-restart-gate]]
      (let [t (core/rustfs-test {:topology topo
                                 :workload w
                                 :nodes topo/default-jepsen-nodes
                                 :host-template "n%03d"
                                 :pools 1
                                 :rate 10
                                 :time-limit 10
                                 :faults #{:kill}
                                 :bucket "ephyra-bkt"
                                 :s3-port 9000
                                 :access-key "rustfsadmin"
                                 :secret-key "rustfsadmin"
                                 :ephyra-seed 20261208})]
        (is (= (str "rustfs-" (name topo) "-" (name w)) (:name t)))
        (is (= expected-n (count (:nodes t))))
        (is (= "n001" (first (:nodes t))))
        (is (some? (:client t)))
        (is (some? (:checker t)))
        (is (some? (:generator t))))))

  (testing "--suite ephyra includes all 3 Ephyra workloads"
    (is (= [:ephyra-batch-delete-folded-list
            :ephyra-obs-restart-gate
            :ephyra-ssec-mpu-versions]
           (core/suite-workloads :ephyra)))
    (is (every? #(contains? workloads/workloads %) (core/suite-workloads :ephyra)))))

(deftest ephyra-checkers-and-obs-auditors-test
  (testing "ssec-mpu-versions-checker positive, negative, and anti-vacuous"
    (let [chk (ework/ssec-mpu-versions-checker)]
      (is (= :unknown (:valid? (checker/check chk {} (mk-history []) {}))))
      (is (false? (:valid? (checker/check chk {} (mk-history [{:type :invoke :process 0 :f :ssec-put}
                                                              {:type :ok :process 0 :f :ssec-put}]) {}))))
      (is (true? (:valid? (checker/check chk {} (mk-history [{:type :ok :process 0 :f :ssec-put}
                                                             {:type :ok :process 0 :f :ssec-range-get}
                                                             {:type :ok :process 0 :f :final-verify}]) {}))))
      (is (false? (:valid? (checker/check chk {} (mk-history [{:type :ok :process 0 :f :ssec-put}
                                                              {:type :ok :process 0 :f :ssec-range-get}
                                                              {:type :fail :process 0 :f :final-verify :error :lost-marker}]) {}))))))

  (testing "batch-delete-folded-list-checker positive, BUG-NEW-1 deadlock rejection, and anti-vacuous"
    (let [chk (ework/batch-delete-folded-list-checker)]
      (is (= :unknown (:valid? (checker/check chk {} (mk-history []) {}))))
      (is (false? (:valid? (checker/check chk {} (mk-history [{:type :ok :process 0 :f :folded-list}]) {}))))
      (is (true? (:valid? (checker/check chk {} (mk-history [{:type :ok :process 0 :f :duplicate-batch-delete :value {:duration-ms 45}}
                                                             {:type :ok :process 0 :f :folded-list}
                                                             {:type :ok :process 0 :f :final-verify}]) {}))))
      (is (false? (:valid? (checker/check chk {} (mk-history [{:type :fail :process 0 :f :duplicate-batch-delete :error {:reason :batch-lock-deadlock-timeout :duration-ms 10002}}
                                                              {:type :ok :process 0 :f :folded-list}
                                                              {:type :ok :process 0 :f :final-verify}]) {}))))))

  (testing "BUG-NEW-2 log scanner and BUG-NEW-3 sub-second histogram bucket auditor"
    (let [bad-log (str "INFO startup ok\n"
                       "ERROR Failed to persist compression total to backend: Lock error: Lock acquisition timeout for resource '.rustfs.sys/buckets/.compression.json@latest' after 8s\n"
                       "ERROR Failed to persist compression total to backend: Namespace lock quorum unavailable for write lock on .rustfs.sys/buckets/.compression.json\n")
          clean-log "INFO startup ok\nINFO shutdown clean\n"
          good-prom (str "# TYPE rustfs_io_disk_permit_wait_duration_seconds histogram\n"
                         "rustfs_io_disk_permit_wait_duration_seconds_bucket{le=\"0.0001\"} 100\n"
                         "rustfs_io_disk_permit_wait_duration_seconds_bucket{le=\"0.005\"} 150\n"
                         "rustfs_io_disk_permit_wait_duration_seconds_bucket{le=\"+Inf\"} 150\n")
          bad-prom (str "# TYPE rustfs_io_disk_permit_wait_duration_seconds histogram\n"
                        "rustfs_io_disk_permit_wait_duration_seconds_bucket{le=\"5\"} 150\n"
                        "rustfs_io_disk_permit_wait_duration_seconds_bucket{le=\"10\"} 150\n"
                        "rustfs_io_disk_permit_wait_duration_seconds_bucket{le=\"+Inf\"} 150\n")]
      (let [bad-scan (ework/scan-compression-lock-errors bad-log)
            clean-scan (ework/scan-compression-lock-errors clean-log)
            good-hist (ework/audit-seconds-histograms good-prom)
            bad-hist (ework/audit-seconds-histograms bad-prom)]
        (is (= 2 (:total-errors bad-scan)))
        (is (= 1 (:lock-timeout-count bad-scan)))
        (is (= 1 (:quorum-unavailable-count bad-scan)))
        (is (zero? (:total-errors clean-scan)))
        (is (true? (:ok? good-hist)))
        (is (= 1 (:histogram-count good-hist)))
        (is (false? (:ok? bad-hist)))
        (is (= "rustfs_io_disk_permit_wait_duration_seconds"
               (:metric (first (:missing-subsecond-buckets bad-hist))))))))

  (testing "obs-restart-gate-checker positive, negative, and anti-vacuous"
    (let [chk (ework/obs-restart-gate-checker)]
      (is (= :unknown (:valid? (checker/check chk {} (mk-history []) {}))))
      (is (false? (:valid? (checker/check chk {} (mk-history [{:type :ok :process 0 :f :obs-put}]) {}))))
      (is (true? (:valid? (checker/check chk {} (mk-history [{:type :ok :process 0 :f :obs-put}
                                                             {:type :ok :process 0 :f :obs-restart-audit}]) {}))))
      (is (false? (:valid? (checker/check chk {} (mk-history [{:type :ok :process 0 :f :obs-put}
                                                              {:type :fail :process 0 :f :obs-restart-audit :error :missing-subsecond-buckets}]) {}))))))

  (testing "ObsRestartGateClient :obs-restart-audit fails closed on BUG-NEW-2 or BUG-NEW-3"
    (let [state (atom {:objects {"obs-k-0" (s3/sha256-hex "hello")}})
          c (ework/->ObsRestartGateClient nil nil "http://n001:9000" "jepsen" state)]
      (with-redefs [s3/get-object! (fn [_ _ _] {:sha256 (s3/sha256-hex "hello")})
                    ework/inspect-compression-logs! (fn [_] {:logs-inspected? true :total-errors 0})
                    admin/scrape-prometheus-metrics
                    (fn [_] {:ok? true
                              :body (str "rustfs_commit_lock_wait_seconds_bucket{le=\"0.0005\"} 5\n"
                                         "rustfs_commit_lock_wait_seconds_bucket{le=\"+Inf\"} 5\n")})]
        (let [res (client/invoke! c {:nodes ["n001"]} {:type :invoke :f :obs-restart-audit})]
          (is (= :ok (:type res)))))
      (with-redefs [s3/get-object! (fn [_ _ _] {:sha256 (s3/sha256-hex "hello")})
                    ework/inspect-compression-logs! (fn [_] {:logs-inspected? true :total-errors 3 :lock-timeout-count 3})
                    admin/scrape-prometheus-metrics
                    (fn [_] {:ok? true
                              :body "rustfs_commit_lock_wait_seconds_bucket{le=\"0.0005\"} 5\n"})]
        (let [res (client/invoke! c {:nodes ["n001"]} {:type :invoke :f :obs-restart-audit})]
          (is (= :fail (:type res))))))))
