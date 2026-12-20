package com.lsmdb.service;

import com.lsmdb.entity.MemTableWrapper;
import com.lsmdb.entity.Segment;
import com.lsmdb.entity.SegmentIndex;
import com.lsmdb.exception.ElementNotFoundException;
import com.lsmdb.exception.HardLimitBreachedException;
import com.lsmdb.exception.PayloadTooLargeException;
import io.vertx.core.buffer.Buffer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.util.SerializationUtils;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Deque;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

@Slf4j
public class LSMService {

        private static final int MERGE_THRESHOLD = 10;

        public static boolean hardLimitBreached = false;
        private final FileIOService fileIOService;
        private final SegmentService segmentService;
        private final MergeService mergeService;
        private final Deque<SegmentIndex> indices;
        private final MemTableWrapper memTable;

        public LSMService(MemTableWrapper memTableWrapper,
                          Deque<SegmentIndex> indices, FileIOService fileIOService,
                          SegmentService segmentService, MergeService mergeService
        ) {
                this.fileIOService = fileIOService;
                this.segmentService = segmentService;
                this.mergeService = mergeService;
                this.indices = indices;
                this.memTable = memTableWrapper;
        }

        public void merge() throws IOException {
                log.info("Starting scheduled merging");
                final List<SegmentIndex> snapshot;
                final Segment mergedSegment;
                // Under the flush lock no flush is between allocating its segment number and publishing its index,
                // so every segment not in the snapshot has a higher number (is newer) than the merged segment.
                memTable.getFlushLock().lock();
                try {
                        if (indices.size() <= MERGE_THRESHOLD) {
                                return;
                        }
                        snapshot = new ArrayList<>(indices); // newest first
                        mergedSegment = segmentService.getNewSegment();
                } finally {
                        memTable.getFlushLock().unlock();
                }
                final var valid = snapshot.stream()
                        .filter(i -> new File(i.getSegment().getSegmentPath()).exists())
                        .toList();

                var mergedIndex = mergeService.merge(valid, mergedSegment.getSegmentPath());
                var mergedSegmentIndex = new SegmentIndex(mergedSegment, mergedIndex);
                fileIOService.persistIndex(mergedSegment.getIndexPath(), SerializationUtils.serialize(mergedSegmentIndex));

                // Publish the merged segment (as the oldest) before removing what it replaces.
                indices.addLast(mergedSegmentIndex);
                Set<SegmentIndex> merged = Collections.newSetFromMap(new IdentityHashMap<>());
                merged.addAll(snapshot);
                indices.removeIf(merged::contains);
                memTable.segmentsChanged();

                for (var segmentIndex : snapshot) {
                        new File(segmentIndex.getSegment().getIndexPath()).delete();
                        new File(segmentIndex.getSegment().getSegmentPath()).delete();
                }
                log.info("Merged {} segments into {} ({} keys)", snapshot.size(), mergedSegment.getSegmentName(),
                        mergedIndex.size());
        }

        /**
         * Durably applies the write (WAL + memtable) before returning; failures are thrown, never swallowed.
         */
        public CompletableFuture<Void> insert(final String id, final Instant timestamp, final Buffer payload) {
                if (hardLimitBreached || MemTableWrapper.hardLimitBreached) {
                        throw new HardLimitBreachedException("All write requests will be ignored " +
                                "until memory becomes available!");
                }
                if (payload == null) {
                        throw new IllegalArgumentException("Missing request body");
                }
                if (payload.length() > WriteAheadLog.MAX_PAYLOAD_BYTES) {
                        throw new PayloadTooLargeException("Payload larger than " + WriteAheadLog.MAX_PAYLOAD_BYTES
                                + " bytes");
                }
                try {
                        memTable.persist(id, timestamp, payload);
                } catch (IOException e) {
                        throw new UncheckedIOException("Write ahead log failed for id: " + id, e);
                }
                return CompletableFuture.completedFuture(null);
        }

        public String getData(String id) throws ElementNotFoundException {
                var data = memTable.getData(id);
                return data.orElseThrow(() -> new ElementNotFoundException(String.format("id - %s not found!", id)));
        }
}
