(ns jdbc.duckdb.posix
  "Small POSIX staging boundary for DuckDB's file-only Parquet COPY API.

  The supported DuckDB native targets are Linux and macOS on amd64/arm64. This
  namespace keeps private paths out of errors, creates directories atomically
  with mode 0700, and reads an already-open regular file without following a
  symlink or allocating beyond the caller's byte cap."
  (:require [clojure.string :as str]
            [jolt.ffi :as ffi]))

;; Resolve libc from the running process. DuckDB itself is still loaded lazily
;; by jdbc.duckdb.native from the explicitly selected library path.
(ffi/load-library)

(ffi/defcfn c-mkdtemp "mkdtemp" [:pointer] :pointer :blocking)
(ffi/defcfn c-open "open" [:pointer :int] :int :blocking)
(ffi/defcfn c-fstat-linux "fstat" [:int :pointer] :int :blocking)
;; Apple headers apply __DARWIN_INODE64(fstat) at C preprocessing time. Direct
;; FFI must name the actual 64-bit-inode symbol explicitly; plain `fstat` has a
;; different legacy struct layout.
(ffi/defcfn c-fstat-darwin "fstat$INODE64" [:int :pointer] :int :blocking)
(ffi/defcfn c-lseek "lseek" [:int :int64 :int] :int64 :blocking)
(ffi/defcfn c-read "read" [:int :pointer :size_t] :ssize_t :blocking)
(ffi/defcfn c-close "close" [:int] :int :blocking)

(def ^:private seek-set 0)
(def ^:private eintr 4)
(def ^:private stat-buffer-bytes 256)
(def ^:private s-ifmt 61440)  ; 0170000
(def ^:private s-ifreg 32768) ; 0100000
(def ^:private read-chunk-bytes 65536)

;; Values and struct-stat offsets are ABI facts. Linux AArch64 uses the
;; asm-generic O_* values, including O_NOFOLLOW=00400000 (0x20000); it must not
;; be confused with another platform's flag table. The offsets are verified
;; against glibc/Linux and Darwin headers for these four published targets.
(def ^:private targets
  {[:linux "amd64"] {:fstat :linux
                      :open-flags (bit-or 524288 131072 2048)
                      :mode-type :uint32 :mode-offset 24 :size-offset 48}
   [:linux "arm64"] {:fstat :linux
                      :open-flags (bit-or 524288 131072 2048)
                      :mode-type :uint32 :mode-offset 16 :size-offset 48}
   [:darwin "amd64"] {:fstat :darwin-inode64
                       :open-flags (bit-or 16777216 256 4)
                       :mode-type :uint16 :mode-offset 4 :size-offset 96}
   [:darwin "arm64"] {:fstat :darwin-inode64
                       :open-flags (bit-or 16777216 256 4)
                       :mode-type :uint16 :mode-offset 4 :size-offset 96}})

(defn- target-key []
  (let [os-name (str/lower-case (or (System/getProperty "os.name") ""))
        arch-name (str/lower-case (or (System/getProperty "os.arch") ""))
        os (cond
             (str/includes? os-name "linux") :linux
             (or (str/includes? os-name "mac")
                 (str/includes? os-name "darwin")) :darwin
             :else nil)
        arch (cond
               (contains? #{"x86_64" "amd64" "x64"} arch-name) "amd64"
               (contains? #{"aarch64" "arm64"} arch-name) "arm64"
               :else nil)]
    [os arch]))

(defn target-descriptor []
  (or (get targets (target-key))
      (throw (ex-info "DuckDB private staging is unsupported on this target"
                      {:jdbc/sql-error true
                       :type ::unsupported-target
                       :target (target-key)}))))

(defn- posix-error [operation errno data]
  (ex-info (str "DuckDB private staging " (name operation) " failed")
           (merge {:jdbc/sql-error true
                   :type ::io-failed
                   :operation operation
                   :errno errno}
                  data)))

(defn- failed! [operation data]
  ;; errno belongs to the immediately preceding failed call. Capture it before
  ;; allocation, cleanup, formatting, or any other native boundary.
  (throw (posix-error operation (ffi/errno) data)))

(defn- temp-root []
  (let [value (System/getProperty "java.io.tmpdir")]
    (when (str/blank? value)
      (throw (ex-info "DuckDB private staging has no temporary directory"
                      {:jdbc/sql-error true :type ::missing-temp-root})))
    (if (str/ends-with? value "/") value (str value "/"))))

(defn atomic-private-directory
  "Atomically create and return a unique mode-0700 directory Path."
  []
  (target-descriptor)
  (ffi/with-c-string [template (str (temp-root) "jolt-duckdb-export-XXXXXX")]
    (let [result (c-mkdtemp template)]
      (when (ffi/null? result)
        (failed! :mkdtemp {:target :directory}))
      ;; mkdtemp mutates the caller-owned template. Copy it before the scoped
      ;; pointer is released.
      (java.nio.file.Paths/get (ffi/ptr->string result)
                               (make-array String 0)))))

(defn- open-no-follow! [path]
  (let [{:keys [open-flags]} (target-descriptor)]
    (ffi/with-c-string [encoded (str path)]
      (let [fd (c-open encoded open-flags)]
        (when (neg? fd)
          (failed! :open {:target :file}))
        fd))))

(defn- fstat-regular! [fd]
  (let [{:keys [fstat mode-type mode-offset size-offset]} (target-descriptor)
        stat-call (case fstat
                    :linux c-fstat-linux
                    :darwin-inode64 c-fstat-darwin)]
    (ffi/with-alloc [stat stat-buffer-bytes]
      (when (neg? (stat-call fd stat))
        (failed! :fstat {:target :file}))
      (let [mode (ffi/read stat mode-type mode-offset)
            size (ffi/read stat :int64 size-offset)]
        (when-not (= s-ifreg (bit-and mode s-ifmt))
          (throw (ex-info "DuckDB private staging output is not a regular file"
                          {:jdbc/sql-error true
                           :type ::not-regular-file
                           :target :file})))
        (when (neg? size)
          (throw (ex-info "DuckDB private staging output has a negative size"
                          {:jdbc/sql-error true
                           :type ::invalid-size
                           :target :file})))
        size))))

(defn- seek! [fd offset whence operation]
  (loop []
    (let [position (c-lseek fd offset whence)]
      (if (neg? position)
        (let [errno (ffi/errno)]
          (if (= eintr errno)
            (recur)
            (throw (posix-error operation errno {:target :file}))))
        position))))

(defn- read-once! [fd buffer length]
  (loop []
    (let [n (c-read fd buffer length)]
      (if (neg? n)
        (let [errno (ffi/errno)]
          (if (= eintr errno)
            (recur)
            (throw (posix-error :read errno {:target :file}))))
        n))))

;; Probe once, outside the read loop. Jolt 0.8.6 takes a byte array and
;; destination slice. Newer runtimes also need the type and source offset.
(def ^:private copy-bytes!
  (delay
    (ffi/with-alloc [p 1]
      (ffi/write p :uint8 0 0)
      (try
        (ffi/read-into! p :byte (byte-array 1) 0 0 1)
        (fn [buffer bytes offset n]
          (ffi/read-into! buffer :byte bytes 0 offset n))
        (catch clojure.lang.ArityException _
          ffi/read-into!)))))

(defn- read-exact-and-eof! [fd expected]
  (let [copy! @copy-bytes!
        bytes (byte-array expected)
        chunk-size (max 1 (min read-chunk-bytes (inc expected)))]
    (ffi/with-alloc [buffer chunk-size]
      (loop [offset 0]
        (if (< offset expected)
          (let [wanted (min chunk-size (- expected offset))
                n (read-once! fd buffer wanted)]
            (when (zero? n)
              (throw (ex-info "DuckDB private staging output changed while being read"
                              {:jdbc/sql-error true
                               :type ::file-changed
                               :expected-bytes expected
                               :actual-bytes offset})))
            (copy! buffer bytes offset n)
            (recur (+ offset n)))
          ;; One bounded extra-byte read proves EOF without allocating max+1.
          (let [extra (read-once! fd buffer 1)]
            (when (pos? extra)
              (throw (ex-info "DuckDB private staging output grew while being read"
                              {:jdbc/sql-error true
                               :type ::file-changed
                               :expected-bytes expected
                               :actual-bytes (inc expected)})))
            bytes))))))

(defn read-regular-file-bounded
  "Open `path` without following symlinks and return at most `maximum` bytes.

  The size and regular-file check use the opened descriptor. Allocation is
  exactly the descriptor size after it has passed the cap, reads tolerate short
  transfers/EINTR, one extra byte proves EOF, and a final descriptor stat proves
  the size stayed stable. No pathname is included in a failure."
  [path maximum]
  (let [fd (open-no-follow! path)
        outcome
        (try
          (let [initial-size (fstat-regular! fd)]
            (when (> initial-size maximum)
              (throw (ex-info "DuckDB Parquet export exceeds its byte cap"
                              {:jdbc/sql-error true
                               :type ::byte-limit
                               :actual-bytes initial-size
                               :maximum-bytes maximum})))
            (seek! fd 0 seek-set :seek-start)
            (let [bytes (read-exact-and-eof! fd initial-size)
                  final-size (fstat-regular! fd)]
              (when-not (= initial-size final-size)
                (throw (ex-info "DuckDB private staging output changed while being read"
                                {:jdbc/sql-error true
                                 :type ::file-changed
                                 :expected-bytes initial-size
                                 :actual-bytes final-size})))
              {:value bytes}))
          (catch Throwable error {:error error}))
        close-rc (c-close fd)
        close-errno (when (neg? close-rc) (ffi/errno))]
    (cond
      close-errno
      (throw (ex-info "DuckDB private staging close failed"
                      (cond-> {:jdbc/sql-error true
                               :type ::close-failed
                               :operation :close
                               :target :file
                               :errno close-errno}
                        (:error outcome)
                        (assoc :primary-type (:type (ex-data (:error outcome)))
                               :primary-message (ex-message (:error outcome))))))

      (:error outcome) (throw (:error outcome))
      :else (:value outcome))))
