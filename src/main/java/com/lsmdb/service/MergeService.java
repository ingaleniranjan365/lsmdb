package com.lsmdb.service;

import com.lsmdb.entity.Metadata;
import com.lsmdb.entity.SegmentIndex;

import java.io.BufferedOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public class MergeService {

        private final FileIOService fileIOService;

        public MergeService(FileIOService fileIOService) {
                this.fileIOService = fileIOService;
        }

        private record Winner(int segment, Metadata metadata) {
        }

        /**
         * Merges segments into one, keeping the newest version of every key.
         *
         * @param newestFirst segment indices ordered newest first (the order of the in-memory deque)
         * @return the merged index, keys in sorted order
         */
        public Map<String, Metadata> merge(final List<SegmentIndex> newestFirst, final String mergeSegmentPath)
                throws IOException {
                final var winners = new TreeMap<String, Winner>();
                for (int s = 0; s < newestFirst.size(); s++) {
                        for (var e : newestFirst.get(s).getIndex().entrySet()) {
                                var current = winners.get(e.getKey());
                                // newer segment wins; an older segment only wins with a strictly newer timestamp
                                if (current == null || e.getValue().getInstant().isAfter(current.metadata.getInstant())) {
                                        winners.put(e.getKey(), new Winner(s, e.getValue()));
                                }
                        }
                }

                final Map<String, Metadata> mergedIndex = new LinkedHashMap<>();
                final Map<Integer, RandomAccessFile> sources = new HashMap<>();
                var mergeSegment = new File(mergeSegmentPath);
                try (var out = new BufferedOutputStream(new FileOutputStream(mergeSegment, false), 1 << 16)) {
                        long offset = 0;
                        for (var e : winners.entrySet()) {
                                var w = e.getValue();
                                var raf = sources.get(w.segment);
                                if (raf == null) {
                                        raf = new RandomAccessFile(newestFirst.get(w.segment).getSegment().getSegmentPath(), "r");
                                        sources.put(w.segment, raf);
                                }
                                var bytes = new byte[(int) w.metadata.getSize()];
                                raf.seek(w.metadata.getOffset());
                                raf.readFully(bytes);
                                out.write(bytes);
                                mergedIndex.put(e.getKey(), new Metadata(offset, bytes.length, w.metadata.getInstant()));
                                offset += bytes.length;
                        }
                } finally {
                        for (var raf : sources.values()) {
                                raf.close();
                        }
                }
                return mergedIndex;
        }
}
