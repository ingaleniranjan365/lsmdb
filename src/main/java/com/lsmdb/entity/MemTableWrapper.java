package com.lsmdb.entity;

import com.lsmdb.service.FileIOService;
import com.lsmdb.service.SegmentService;
import com.lsmdb.service.WriteAheadLog;
import io.vertx.core.buffer.Buffer;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.tuple.ImmutablePair;

import java.io.File;
import java.io.IOException;
import java.time.Instant;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Memtable + WAL + segment lookup.
 * <p>
 * Invariants:
 * <ul>
 *   <li>A write is acknowledged only after it is in the WAL and in the memtable ({@link #persist} is synchronous).</li>
 *   <li>WAL append + memtable put happen under the read side of {@code swapLock}; swapping the memtable and rotating
 *   the WAL happen under the write side. So every write is either in the memtable being flushed (and its WAL
 *   generation) or in the new one, never written into a memtable that has already been flushed.</li>
 *   <li>Sealed WAL files are deleted only after their memtable is persisted and its index is visible to readers.</li>
 * </ul>
 */
@Getter
@Slf4j
public class MemTableWrapper {

        private static final Map<String, ImmutablePair<Instant, Buffer>> EMPTY = Collections.emptyMap();

        public static volatile boolean hardLimitBreached = false;
        private final ReentrantReadWriteLock swapLock = new ReentrantReadWriteLock();
        /** Held while a memtable is being flushed, and while a merge allocates its segment / snapshots indices. */
        private final ReentrantLock flushLock = new ReentrantLock();
        private final ExecutorService flushExecutor = Executors.newSingleThreadExecutor(r -> {
                var t = new Thread(r, "memtable-flush");
                t.setDaemon(true);
                return t;
        });
        private final int memTableSoftLimit;
        private final int memTableHardLimit;
        private final Deque<SegmentIndex> segmentIndices;
        private final FileIOService fileIOService;
        private final SegmentService segmentService;
        private final WriteAheadLog wal;
        private volatile ConcurrentSkipListMap<String, ImmutablePair<Instant, Buffer>> memTable;
        private volatile Map<String, ImmutablePair<Instant, Buffer>> readOnlyMemTable = EMPTY;
        /** Bumped by merges after they swap segments, so readers that raced with a merge retry. */
        private volatile long segmentsVersion = 0;

        public MemTableWrapper(
                Deque<SegmentIndex> indices,
                FileIOService fileIOService,
                SegmentService segmentService,
                WriteAheadLog wal,
                int inMemoryRecordCntSoftLimit, int inMemoryRecordCntHardLimit) {
                this.segmentIndices = indices;
                this.fileIOService = fileIOService;
                this.memTable = new ConcurrentSkipListMap<>();
                this.segmentService = segmentService;
                this.wal = wal;
                this.memTableSoftLimit = inMemoryRecordCntSoftLimit;
                this.memTableHardLimit = inMemoryRecordCntHardLimit;
        }

        /**
         * Rebuild the memtable from log entries that were not yet persisted as segments. Applied with the same
         * newest-timestamp-wins rule as live writes, so an old (rejected) write in the log never shadows a newer one.
         */
        public void recover(final List<WriteAheadLog.Entry> entries) {
                for (var e : entries) {
                        put(e.id(), e.timestamp(), Buffer.buffer(e.payload()));
                }
                log.info("Recovered {} WAL entries into a memtable of {} keys", entries.size(), memTable.size());
                maybeFlush();
        }

        public void persist(final String id, final Instant timestamp, final Buffer payload) throws IOException {
                swapLock.readLock().lock();
                try {
                        wal.append(id, timestamp, payload.getBytes());
                        put(id, timestamp, payload);
                } finally {
                        swapLock.readLock().unlock();
                }
                maybeFlush();
        }

        private void maybeFlush() {
                if (memTable.size() >= memTableSoftLimit && !flushLock.isLocked()) {
                        flushExecutor.execute(this::update);
                }
        }

        private void update() {
                if (!flushLock.tryLock()) {
                        return;
                }
                try {
                        if (memTable.size() < memTableSoftLimit) {
                                return;
                        }
                        final Map<String, ImmutablePair<Instant, Buffer>> frozen;
                        final List<File> obsoleteWal;
                        swapLock.writeLock().lock();
                        try {
                                frozen = memTable;
                                hardLimitBreached = frozen.size() >= memTableHardLimit;
                                // readOnly first, then memTable: a reader that sees the new memtable sees the frozen one
                                readOnlyMemTable = frozen;
                                memTable = new ConcurrentSkipListMap<>();
                                obsoleteWal = wal.rotate();
                        } finally {
                                swapLock.writeLock().unlock();
                        }
                        var segment = segmentService.getNewSegment();
                        var index = fileIOService.persist(segment, frozen);
                        segmentIndices.addFirst(index);
                        readOnlyMemTable = EMPTY;
                        hardLimitBreached = false;
                        obsoleteWal.forEach(f -> {
                                if (!f.delete() && f.exists()) {
                                        log.warn("Could not delete obsolete WAL file {}", f);
                                }
                        });
                } catch (Exception ex) {
                        // readOnlyMemTable keeps serving the frozen data and the WAL files are kept for recovery
                        log.error("Memtable flush failed", ex);
                } finally {
                        flushLock.unlock();
                }
        }

        private void put(final String id, final Instant timestamp, final Buffer payload) {
                var candidate = ImmutablePair.of(timestamp, payload);
                memTable.compute(id, (k, current) -> {
                        Instant prev = current != null ? current.left : olderTimestamp(k).orElse(null);
                        return prev == null || !timestamp.isBefore(prev) ? candidate : current;
                });
        }

        /** Timestamp of the newest version outside the active memtable, without reading payloads from disk. */
        private Optional<Instant> olderTimestamp(final String id) {
                var ro = readOnlyMemTable.get(id);
                if (ro != null) {
                        return Optional.of(ro.left);
                }
                for (var segmentIndex : segmentIndices) {
                        var metadata = segmentIndex.getIndex().get(id);
                        if (metadata != null) {
                                return Optional.of(metadata.getInstant());
                        }
                }
                return Optional.empty();
        }

        private Optional<ImmutablePair<Instant, Buffer>> get(final String id) {
                var active = memTable.get(id);
                if (active != null) {
                        return Optional.of(active);
                }
                var ro = readOnlyMemTable.get(id);
                if (ro != null) {
                        return Optional.of(ro);
                }
                return getDataFromSegments(id);
        }

        private Optional<ImmutablePair<Instant, Buffer>> getDataFromSegments(final String id) {
                for (int attempt = 0; attempt < 5; attempt++) {
                        final long version = segmentsVersion;
                        boolean raced = false;
                        for (var segmentIndex : segmentIndices) {
                                var metadata = segmentIndex.getIndex().get(id);
                                if (metadata == null) {
                                        continue;
                                }
                                try {
                                        var bytes = fileIOService.readBytes(segmentIndex.getSegment().getSegmentPath(),
                                                metadata);
                                        return Optional.of(ImmutablePair.of(metadata.getInstant(), Buffer.buffer(bytes)));
                                } catch (IOException e) {
                                        // the segment was merged away and deleted while we were reading: retry
                                        raced = true;
                                        break;
                                }
                        }
                        if (!raced && version == segmentsVersion) {
                                return Optional.empty();
                        }
                }
                return Optional.empty();
        }

        public void segmentsChanged() {
                segmentsVersion++;
        }

        public Optional<String> getData(String id) {
                var data = get(id);
                return data.map(instantBufferImmutablePair -> instantBufferImmutablePair.right.toString());
        }
}
