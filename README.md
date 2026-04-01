# Census

## Author

| | |
|---|---|
| **Name** | Thushar Sabu |
| **Email** | thushar.rey@gmail.com |

---

Finds the 3 most common ages across one or many geographic regions.

## Quick start

```java
Census census = new Census(region -> myDatabase.openIterator(region));

// Returns String[] — original contract
String[] top3 = census.top3Ages("california");

// Parallel across regions
String[] top3 = census.top3Ages(List.of("ca", "ny", "tx"));

// With metrics
CensusReport report = census.top3AgesReport(List.of("ca", "ny", "tx"));
if (report.isPartial()) {
    log.warn("Missing data from: " + report.failedRegions().keySet());
}
```

## Output format

Each string is `position:age=count`. Ties share the same position — if three
ages all have count 2500 they're all at position 1 and the next distinct count
becomes position 2, not position 4.

```
["1:0=2500", "1:1=2500", "1:2=2500", "2:3=2499"]
```

At position 3, ties are broken by keeping only the lowest age.

## Key decisions

**`long[]` not `HashMap`** — 150 array slots, zero boxing, zero hashing.
`long` specifically prevents silent int overflow at billions of records.

**Virtual threads** — I/O bound work. One thread per region, JVM handles the
rest. Replaces a full `ThreadPoolExecutor` configuration with one factory call.

**Semaphore for backpressure** — caps concurrent I/O at 50. Overflow parks the
virtual thread rather than throwing or dropping tasks.

**Exponential backoff + jitter on retry** — 3 attempts per region. Exponential
gives the server room to recover. Jitter prevents all failed regions retrying
at the same instant (thundering herd).

**Sequential merge** — 150 additions after all futures complete. Cheaper than
`AtomicLongArray` — the CAS overhead exceeds the actual work at this array size.

**`top3AgesReport` alongside `top3Ages`** — adds observability without breaking
the original `String[]` contract.

## Tuning

| Constant | Default | Change when |
|---|---|---|
| `MAX_AGE` | 150 | Your data has ages above 149 |
| `MAX_RETRIES` | 3 | Network is flakier / latency SLA is tighter |
| `MAX_CONCURRENT` | 50 | Hitting API rate limits (lower) or doing local file reads (raise) |

## Reading CensusReport

```java
report.ranking()         // String[] — same as top3Ages()
report.durationMillis()  // how long the whole call took
report.failedRegions()   // Map<String, Exception> — what failed and why
report.isComplete()      // true if every region succeeded
report.isPartial()       // true if some succeeded, some failed
```

## AgeInputIterator contract

- `close()` is always called — release your connections and file handles there.
- Throwing from `hasNext()` or `next()` is fine — the region will be retried.
- Returning `null` from `next()` is fine — skipped safely.
- Your factory must be thread-safe — it's called from multiple threads at once.

## Scaling up

This class handles millions of people across hundreds of regions on one machine.
For larger scale the structure is the same workers process regions in parallel,
each emitting a `long[150]` partial count, a coordinator merges them by addition,
`rank()` runs once on the result. The array design makes distributed merge
element-wise addition, which is both trivially correct and fast.