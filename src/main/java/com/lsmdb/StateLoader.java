package com.lsmdb;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.lsmdb.entity.SegmentIndex;
import com.lsmdb.service.FileIOService;
import com.lsmdb.service.WriteAheadLog;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;

public class StateLoader {

        private final FileIOService fileIOService;
        private final String segmentsPath;
        private final String configPath;
        private final String walPath;
        private final ObjectMapper mapper = new ObjectMapper();

        public StateLoader(final FileIOService fileIOService, final String segmentsPath, final String configPath,
                           final String walPath) {
                this.fileIOService = fileIOService;
                this.segmentsPath = segmentsPath;
                this.configPath = configPath;
                this.walPath = walPath;
        }

        public SegmentConfig getSegmentConfig() {
                var segmentConfig = fileIOService.getSegmentConfig(configPath);
                if (segmentConfig.isPresent()) {
                        var config = segmentConfig.get();
                        config.setSegmentsPath(segmentsPath);
                        return config;
                }
                var scratchSegmentConf = new SegmentConfig(segmentsPath, -1);
                persistScratchSegmentConf(scratchSegmentConf);
                return scratchSegmentConf;
        }

        private void persistScratchSegmentConf(SegmentConfig scratchSegmentConf) {
                var configFile = new File(configPath);
                if (!configFile.getParentFile().exists() && !configFile.getParentFile().mkdirs()) {
                        throw new RuntimeException("Failed to create data directory!");
                }
                fileIOService.persistConfig(configPath, scratchSegmentConf);
        }

        public Deque<SegmentIndex> getIndices() {
                var segmentConfig = fileIOService.getSegmentConfig(configPath);
                var indices = new ConcurrentLinkedDeque<SegmentIndex>();
                if (segmentConfig.isPresent()) {
                        var counter = segmentConfig.get().getCount();
                        while (counter >= 0) {
                                var index = fileIOService.getIndex(segmentsPath + "/indices/index-" + counter);
                                index.ifPresent(indices::addLast);
                                counter--;
                        }
                }
                return indices;
        }

        /**
         * Reads the legacy fixed-slot WAL ({@code data/wal}, written by earlier versions): its newest records, up to
         * the in-memory hard limit, in log order. Handles logs shorter than the window (the old reader threw
         * EOFException there and recovered nothing) and skips incomplete or unparsable slots.
         */
        public List<WriteAheadLog.Entry> readLegacyWal() {
                var file = new File(walPath);
                if (!file.exists()) {
                        return List.of();
                }
                var entries = new ArrayList<WriteAheadLog.Entry>();
                try (var wal = new RandomAccessFile(file, "r")) {
                        var recordSize = fileIOService.getRecordSize();
                        long records = wal.length() / recordSize;
                        long first = Math.max(0, records - fileIOService.getInMemoryRecordCntHardLimit());
                        var slot = new byte[recordSize];
                        wal.seek(first * recordSize);
                        for (long r = first; r < records; r++) {
                                wal.readFully(slot);
                                try {
                                        var payloadLen = ByteBuffer.wrap(slot, 0, Integer.BYTES).getInt();
                                        if (payloadLen <= 0 || payloadLen > recordSize - Integer.BYTES) {
                                                continue;
                                        }
                                        var payloadBytes = Arrays.copyOfRange(slot, Integer.BYTES,
                                                payloadLen + Integer.BYTES);
                                        var json = mapper.readTree(payloadBytes);
                                        var timestamp = Instant.parse(json.get("timestamp").asText());
                                        var id = json.get("id").asText();
                                        entries.add(new WriteAheadLog.Entry(id, timestamp, payloadBytes));
                                } catch (IOException | RuntimeException e) {
                                        // unparsable slot: skip it
                                }
                        }
                } catch (IOException e) {
                        e.printStackTrace();
                }
                return entries;
        }

}
