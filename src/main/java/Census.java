import java.io.Closeable;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Finds the 3 most common ages across one or many geographic regions.
 *
 * Quick start:
 *
 *   Census census = new Census(region -> myDb.openIterator(region));
 *   String[] top3  = census.top3Ages("california");
 *
 *   CensusReport report = census.top3AgesReport(List.of("ca", "ny", "tx"));
 *   if (report.isPartial()) log.warn("Missing: " + report.failedRegions().keySet());
 *
 *
 * Design — Balanced Resilient Pipeline:
 *
 *   Fast where it counts (counting loop): ages are bounded 0..MAX_AGE-1 so a
 *   long[] replaces HashMap. No boxing, no hashing, no GC pressure. long
 *   prevents silent int overflow at billions of records.
 *
 *   Simple where it counts (concurrency): one virtual thread per region via a
 *   standard factory call. A Semaphore replaces a custom ThreadPoolExecutor.
 *   Retry is a plain for loop. Any engineer can read and debug this.
 *
 *   Observable where it counts (call boundary): top3Ages() keeps the original
 *   String[] contract. top3AgesReport() adds timing and a per-region failure
 *   map so alerts are actionable.
 *
 *
 * Key tradeoffs:
 *
 *   long[] not HashMap      - O(1) index, no boxing, no GC, no int overflow.
 *   Virtual threads         - JVM manages I/O blocking. No pool config needed.
 *   Semaphore               - one line of backpressure. Overflow waits, not throws.
 *   Sequential merge        - 150 plain additions beat 150 atomic CAS operations.
 *   Retry as a plain loop   - readable, no dependency, exponential+jitter built in.
 *   Separate report method  - adds observability without breaking the original API.
 *
 *
 * Scaling beyond one JVM:
 *
 *   For larger scale the same Map-Reduce pattern applies: workers process regions
 *   in parallel, each emitting a partial long[150] count array, a coordinator
 *   merges by element-wise addition, rank() runs once on the result.
 */
public class Census {

    private static final Logger LOG = Logger.getLogger(Census.class.getName());

    // Output format: position:age=count. Matches the original contract. */
    public static final String OUTPUT_FORMAT = "%d:%d=%d";

    /**
     * Upper bound on valid ages (exclusive). Ages in [0, MAX_AGE) are counted;
     * others are silently ignored. 150 covers the realistic human lifespan.
     * Increase if your dataset contains age-coded categories above 149.
     */
    private static final int MAX_AGE = 150;

    /**
     * Maximum retry attempts per region before recording a failure.
     * Backoff between attempts is exponential with jitter.
     * With MAX_RETRIES=3 and base delay 100ms, worst-case sleep before
     * giving up is ~300ms (100ms + 200ms). Increase for flakier networks.
     */
    private static final int MAX_RETRIES = 3;

    /**
     * Maximum regions whose I/O runs simultaneously. Regions beyond this
     * limit park their virtual thread until a permit is released — no tasks
     * are dropped, no exceptions are thrown.
     * Tune down for rate-limited APIs; tune up for local file reads.
     */
    private static final int MAX_CONCURRENT = 50;

    /**
     * Produces an AgeInputIterator for a given region name.
     * Called concurrently — one invocation per region per retry attempt.
     *
     * CONTRACT: must be thread-safe. If it wraps a shared resource (connection
     * pool, HTTP client, file system), that resource must support concurrent
     * access. Most standard clients (HikariCP, OkHttp, Apache HttpClient)
     * satisfy this automatically. If yours does not, fix it at the factory
     * level — do not add synchronization here, as that would serialize all
     * I/O and defeat parallelism.
     */
    private final Function<String, Census.AgeInputIterator> iteratorFactory;

    public Census(Function<String, Census.AgeInputIterator> iteratorFactory) {
        this.iteratorFactory = Objects.requireNonNull(iteratorFactory, "iteratorFactory");
    }

    // One age paired with its frequency count. Used internally during ranking. */
    private record AgeCount(int age, long count) {}

    /**
     * The full result of a top3AgesReport() call.
     *
     *   ranking        - the top-3 strings, same as top3Ages() returns.
     *   durationMillis - wall-clock time for the whole call, including retries.
     *   failedRegions  - region name to last exception after all retries.
     *                    Empty map means every region succeeded.
     *
     * Use isComplete() as a guard before trusting the ranking.
     * Use isPartial() to distinguish "some data" from "no data at all".
     */
    public record CensusReport(
        String[]               ranking,
        long                   durationMillis,
        Map<String, Exception> failedRegions
    ) {
        /**
         * Returns true if every region was processed successfully.
         * False means the ranking may be missing data — check failedRegions()
         * to see what was lost.
         */
        public boolean isComplete() {
            return failedRegions.isEmpty();
        }

        /**
         * Returns true if at least one region failed but at least one succeeded.
         *   isPartial()                          - show ranking, warn it is incomplete
         *   not isComplete() and not isPartial() - no data at all, do not display
         */
        public boolean isPartial() {
            return !failedRegions.isEmpty() && ranking.length > 0;
        }
    }

    /**
     * Returns the 3 most common ages in one region.
     * Returns an empty array if the region fails after all retries. Never throws.
     *
     * @param  region region name passed to the iterator factory
     * @return formatted strings per OUTPUT_FORMAT, or empty array on failure
     */
    public String[] top3Ages(String region) {
        return top3AgesReport(region).ranking();
    }

    /**
     * Returns the 3 most common ages across all regions, processed in parallel.
     * Failed regions contribute zero counts. Never throws.
     *
     * @param  regionNames list of region names; must not be null
     * @return formatted strings per OUTPUT_FORMAT
     * @throws NullPointerException if regionNames is null
     */
    public String[] top3Ages(List<String> regionNames) {
        return top3AgesReport(regionNames).ranking();
    }

    /**
     * Same as top3Ages(String) but returns a CensusReport with timing and
     * failure info.
     */
    public CensusReport top3AgesReport(String region) {
        return top3AgesReport(List.of(region));
    }

    /**
     * Same as top3Ages(List) but returns a CensusReport with timing and a
     * per-region failure map.
     *
     * Concurrency: one virtual thread per region. Virtual threads park during
     * I/O, freeing the platform thread immediately. No pool config needed.
     *
     * Backpressure: Semaphore(MAX_CONCURRENT) limits simultaneous I/O.
     * Excess regions park their virtual thread — no tasks dropped, no throws.
     *
     * Shutdown: the executor is in a try-with-resources block. future.get()
     * drains all tasks in the happy path. exec.close() is the safety net —
     * if an exception escapes the loop early, it ensures no virtual threads
     * are abandoned.
     *
     * Merge: sequential after all futures complete. 150 plain additions are
     * faster than 150 AtomicLongArray CAS operations at this array size.
     *
     * @param  regionNames list of region names; must not be null
     * @return full report including ranking, duration, and per-region failures
     * @throws NullPointerException if regionNames is null
     */
    public CensusReport top3AgesReport(List<String> regionNames) {
        Objects.requireNonNull(regionNames, "regionNames must not be null");
        long start = System.currentTimeMillis();

        Semaphore              semaphore = new Semaphore(MAX_CONCURRENT);
        Map<String, Exception> failures  = new ConcurrentHashMap<>();

        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {

            List<Future<long[]>> futures = regionNames.stream()
                .map(region -> exec.submit(() -> runWithRetry(region, semaphore, failures)))
                .toList();

            long[] combined = new long[MAX_AGE];
            for (Future<long[]> future : futures) {
                try {
                    long[] counts = future.get();
                    for (int age = 0; age < MAX_AGE; age++) {
                        combined[age] += counts[age];
                    }
                } catch (Exception e) {
                    LOG.log(Level.WARNING, "Unexpected error collecting future result", e);
                }
            }

            if (!failures.isEmpty()) {
                LOG.warning(String.format(
                    "Census incomplete — %d of %d regions failed: %s",
                    failures.size(), regionNames.size(), failures.keySet()));
            }

            long duration = System.currentTimeMillis() - start;
            return new CensusReport(
                rank(combined), duration, Collections.unmodifiableMap(failures));
        }
    }

    /**
     * Processes one region with up to MAX_RETRIES attempts.
     *
     * Backoff: exponential with jitter.
     *   attempt 1 fails - sleep  50-150ms  (base=100ms + 0-50ms jitter)
     *   attempt 2 fails - sleep 100-300ms  (base=200ms + 0-100ms jitter)
     *   attempt 3 fails - record failure, return empty counts
     *
     * Why exponential not linear: doubling gives the server progressively more
     * recovery time. Linear backoff gives a fixed increment.
     *
     * Why jitter: without it, regions that fail together retry together —
     * thundering herd. Jitter spreads retries across the backoff window.
     *
     * Why sleep is free: Thread.sleep() on a virtual thread parks it and
     * releases the platform thread immediately. 50 sleeping virtual threads
     * occupies zero platform threads.
     *
     * The semaphore permit is re-acquired per attempt, not held across sleep,
     * so a slow-to-retry region does not occupy a slot while waiting.
     *
     * @param region    region name for logging and failure recording
     * @param semaphore limits simultaneous I/O to MAX_CONCURRENT
     * @param failures  shared map; updated if all retries fail
     * @return age frequency array, or all-zeros on total failure
     */
    private long[] runWithRetry(String region, Semaphore semaphore,
                                Map<String, Exception> failures) {
        Exception lastException = null;

        for (int attempt = 1; attempt <= MAX_RETRIES; attempt++) {
            try {
                semaphore.acquire();
                try {
                    return countRegion(region);
                } finally {
                    semaphore.release();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                failures.put(region, e);
                return new long[MAX_AGE];
            } catch (Exception e) {
                lastException = e;
                LOG.log(Level.WARNING, String.format(
                    "Region '%s' attempt %d/%d failed: %s",
                    region, attempt, MAX_RETRIES, e.getMessage()));

                if (attempt < MAX_RETRIES) {
                    long base   = (1L << (attempt - 1)) * 100; // 100ms, 200ms, 400ms...
                    long jitter = ThreadLocalRandom.current().nextLong(base / 2 + 1);
                    try {
                        Thread.sleep(Duration.ofMillis(base + jitter));
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        failures.put(region, ie);
                        return new long[MAX_AGE];
                    }
                }
            }
        }

        failures.put(region, lastException);
        return new long[MAX_AGE];
    }

    /**
     * Opens the iterator for one region, counts all valid ages, closes it.
     *
     * Ages in [0, MAX_AGE) are counted. Ages outside this range are silently
     * ignored — one bad record must not abort a census of 500 million people.
     * null from next() is skipped safely (no NullPointerException on unboxing).
     *
     * The iterator is always closed in a finally block, even if hasNext() or
     * next() throws. Close failures are logged but not propagated — they must
     * not hide the real cause of a processing failure.
     *
     * Why long[] not int[]: a region with 3 billion people at one age would
     * silently overflow int and wrap to a negative number. long handles up
     * to 9.2 x 10^18.
     *
     * @param  region region name; used only for error messages
     * @return age frequency array of length MAX_AGE
     * @throws IllegalStateException if the factory returns a null iterator
     */
    private long[] countRegion(String region) {
        AgeInputIterator iterator = iteratorFactory.apply(region);
        if (iterator == null) {
            throw new IllegalStateException("Factory returned null iterator for region: " + region);
        }
        try {
            long[] counts = new long[MAX_AGE];
            while (iterator.hasNext()) {
                Integer raw = iterator.next();
                if (raw == null) continue;
                int age = raw;
                if (age >= 0 && age < MAX_AGE) {
                    counts[age]++;
                }
            }
            return counts;
        } finally {
            closeQuietly(iterator, region);
        }
    }

    /**
     * Converts a frequency array into ranked output strings.
     *
     * Algorithm:
     *   1. Scan counts[], build an AgeCount for every age that appeared. O(MAX_AGE).
     *   2. Sort by count descending, then age ascending. O(k log k), k <= MAX_AGE.
     *   3. Walk the sorted list, incrementing position when count changes.
     *
     * Ties: positions 1 and 2 include all tied ages. Position 3 keeps only the
     * lowest age — a deliberate product decision to bound output size. The secondary
     * sort by age ascending ensures the first entry at position 3 is always the
     * lowest tied age.
     *
     * Example:
     *   counts[0]=2500, counts[1]=2500, counts[2]=2500, counts[3]=2499
     *   result: ["1:0=2500", "1:1=2500", "1:2=2500", "2:3=2499"]
     *
     * @param  counts frequency array of length MAX_AGE
     * @return formatted ranking strings, empty array if all counts are zero
     */
    private static String[] rank(long[] counts) {
        List<AgeCount> ranked = new ArrayList<>();
        for (int age = 0; age < MAX_AGE; age++) {
            if (counts[age] > 0) ranked.add(new AgeCount(age, counts[age]));
        }
        if (ranked.isEmpty()) return new String[0];

        ranked.sort(Comparator
            .comparingLong(AgeCount::count).reversed()
            .thenComparingInt(AgeCount::age));

        List<String> result     = new ArrayList<>();
        int          position   = 0;
        long         lastCount  = -1;
        boolean      thirdFilled = false;

        for (AgeCount ac : ranked) {
            if (ac.count() != lastCount) {
                position++;
                lastCount   = ac.count();
                thirdFilled = false;
                if (position > 3) break;
            }
            if (position == 3) {
                if (thirdFilled) continue;
                thirdFilled = true;
            }
            result.add(String.format(OUTPUT_FORMAT, position, ac.age(), ac.count()));
        }

        return result.toArray(new String[0]);
    }

    /**
     * Closes the iterator, logging but not propagating any exception.
     * Suppressed because: if processing succeeded a close failure should not
     * retroactively fail the result; if processing failed a close exception
     * would hide the real cause.
     */
    private static void closeQuietly(AgeInputIterator iterator, String region) {
        try {
            iterator.close();
        } catch (Exception e) {
            LOG.log(Level.WARNING, "Failed to close iterator for region: " + region, e);
        }
    }

    public interface AgeInputIterator extends Iterator<Integer>, Closeable {}
}
