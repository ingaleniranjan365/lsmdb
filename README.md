# LSM-DB

### A key-value database in Java, built on a log-structured merge tree, that keeps the newest value for every key.

[![LSM-DB explained in 3 minutes: a narrated, animated explainer](docs/video/lsmdb-explainer.png)](https://ingaleniranjan365.github.io/prodproxy/video/#lsmdb)

*A 3-minute narrated explainer of how it works and what was fixed ([watch](https://ingaleniranjan365.github.io/prodproxy/video/#lsmdb), [download](docs/video/lsmdb-explainer.mp4)).*

Written in 2023 for a database-building competition: store the latest value for each key, with values arriving out
of order, using memory for only a quarter of the data, and survive restarts and crashes. In December 2026 it became
the test bed for [prodproxy](https://github.com/ingaleniranjan365/prodproxy): AI coding agents were given its real
bugs, under production-like traffic, and a hidden judge tested their fixes. The fixes that held are on `main`.

How it compared with the one ChatGPT wrote, under the same load: [ChatGPT vs me: implementing a database from scratch](https://medium.com/@ingaleniranjan365/chatgpt-vs-me-implementing-a-database-from-scratch-4c8215011b19), on Medium.

![How LSM-DB stores and finds values: writes go to the log and the memtable, then to segment files; reads check the memtable, then segments newest first; a merge and a recovery step run alongside](docs/img/architecture.svg)

## Quick start

Needs Java 17 or newer.

```bash
./gradlew shadowJar
java -jar build/libs/com.lsmdb-vertx-fat.jar          # HTTP on the port in conf/config.json (8081); data under ~/data

curl -X PUT localhost:8081/element/id0001/timestamp/2026-12-20T10:00:00Z -H 'Content-Type: application/json' -d '{"campaigns":[1,2,3]}'
curl localhost:8081/latest/element/id0001
```

| Endpoint | What it does |
|---|---|
| `PUT /element/:id/timestamp/:timestamp` | Stores a JSON value for a key, unless the key already has a newer timestamp. OK only once the value is in the write-ahead log and the memtable |
| `GET /latest/element/:id` | The value with the newest timestamp for the key, or 404 |

The original brief, with its performance tests, is in [docs/COMPETITION.md](docs/COMPETITION.md).

## Original and fixed, measured

The same judge, the same machine, one after the other. The baseline is LSM-DB as the experiments found it
(branch [`as-judged`](https://github.com/ingaleniranjan365/lsmdb/tree/as-judged)); `main` adds the fixes below.
Numbers are from [prodproxy's LSM-DB run 5](https://github.com/ingaleniranjan365/prodproxy/blob/main/examples/lsmdb/results/20261220-run5-big-values/README.md).

| | as-judged | main |
|---|---|---|
| Keys lost after a clean restart (of 15,000) | 9,678 | **0** |
| Keys lost after kill -9 mid-write (of 15,000) | 6,940 | **0** |
| Values of 1.5–4.5 KB acknowledged, then lost (of 90) | 90 | **0** |
| Requests per second, mixed traffic (median of 3) | 1,133 | **1,617** |
| Write latency p50 / p95 / p99 (ms) | 28.0 / 51.1 / 63.6 | **19.6 / 33.4 / 42.0** |

## The bugs, and who found them

Each bug was given to two copies of Claude Code with the same short ticket: one plain, one with prodproxy. The judge
never showed them its tests.

| Bug | How it showed in production | Status on `main` |
|---|---|---|
| The server said OK before the write happened, so failures were invisible | reads right after an OK came back empty | fixed, verified |
| Restart recovery failed on a short write-ahead log, so writes not yet in a segment were lost | keys missing or stale after every deploy and crash | fixed, verified (0 lost) |
| The log had fixed 1,000-byte records; bigger values got OK and were dropped | a few frames always came back empty | fixed, verified (0 lost) |
| The merge assumed keys were sorted and compared segment numbers as text ("10" < "2") | old values came back after merges | fixed; not yet re-judged on this exact code |
| Flushes and merges could take the same segment number; files were rewritten in place | rare corruption after a crash | fixed; not yet re-judged |

Found and fixed across prodproxy's [LSM-DB runs 1–5](https://github.com/ingaleniranjan365/prodproxy/blob/main/docs/EXPERIMENTS.md).
The code on `main` is run 5's prodproxy version, applied unchanged (commit message lists the changes). On bugs whose
cause was visible in the code, both agents fixed them. On the big values, where only production showed how big
values get, the agent with prodproxy fixed it both times and the plain agent once in two: the brief's 1,000-byte
limit made rejecting big values look correct.

## Branches

| Branch | What it is |
|---|---|
| `main` | the fixed database (this README) |
| [`as-judged`](https://github.com/ingaleniranjan365/lsmdb/tree/as-judged) | exactly the code prodproxy's experiments judged: the 2023 code with build updates for newer JDKs, no database changes. Kept so the experiments can be rerun |
| `FixedSizedSegments`, `simple-impl`, `niranjan` | earlier designs from 2023 |

The repository also holds two earlier variants from the competition (`src/main/java/com/spring_boot` and
`com/chatgpt_db`). The Vert.x one (`com/vertx`, `com/lsmdb`) is LSM-DB.

## Code

| Part | Where |
|---|---|
| HTTP server and routes | [`com/vertx/http`](src/main/java/com/vertx/http) |
| The tree: memtable, flush, reads | [`com/lsmdb/LSM.java`](src/main/java/com/lsmdb/LSM.java), [`service/LSMService.java`](src/main/java/com/lsmdb/service/LSMService.java) |
| Write-ahead log | [`service/WriteAheadLog.java`](src/main/java/com/lsmdb/service/WriteAheadLog.java) |
| Segments and their indexes | [`service/SegmentService.java`](src/main/java/com/lsmdb/service/SegmentService.java), [`entity/`](src/main/java/com/lsmdb/entity) |
| Merge | [`service/MergeService.java`](src/main/java/com/lsmdb/service/MergeService.java), scheduled by [`vertx/scheduling`](src/main/java/com/vertx/scheduling) |
| Recovery on start | [`StateLoader.java`](src/main/java/com/lsmdb/StateLoader.java) |

## License

[Apache 2.0](LICENSE.md). Made by [Niranjan Ingale](https://niranjan-ingale.web.app/).
