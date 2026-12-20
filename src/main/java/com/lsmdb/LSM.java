package com.lsmdb;

import com.lsmdb.entity.MemTableWrapper;
import com.lsmdb.service.FileIOService;
import com.lsmdb.service.LSMService;
import com.lsmdb.service.MergeService;
import com.lsmdb.service.SegmentService;
import com.lsmdb.service.WriteAheadLog;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

public class LSM {

        private static final String PATH_TO_HOME = System.getProperty("user.home");
        private static final String DB_DIR = PATH_TO_HOME + "/data";
        /** Legacy fixed-slot WAL (read once on upgrade, deleted after its contents are flushed). */
        private static final String WAL_PATH = DB_DIR + "/wal";
        private static final String WAL_DIR = DB_DIR + "/wal.d";
        private static final Integer BUFFER_SIZE = 1000;
        private static final String SEGMENTS_PATH = PATH_TO_HOME + "/data/segments";
        private static final String CONFIG_PATH = PATH_TO_HOME + "/data/segmentState.json";
        private static final int IN_MEMORY_RECORD_CNT_SOFT_LIMIT = 7000;
        private static final int IN_MEMORY_RECORD_CNT_HARD_LIMIT = 30000;

        public static LSMService getLsmService() {
                final var fileIOService = new FileIOService(WAL_PATH, BUFFER_SIZE,
                        IN_MEMORY_RECORD_CNT_HARD_LIMIT);
                final var stateLoader = new StateLoader(fileIOService, SEGMENTS_PATH, CONFIG_PATH, WAL_PATH);
                final var segmentConfig = stateLoader.getSegmentConfig();
                final var indices = stateLoader.getIndices();
                final var mergeService = new MergeService(fileIOService);
                final var segmentService = new SegmentService(segmentConfig, fileIOService, CONFIG_PATH);
                final var legacyWal = new File(WAL_PATH);
                final List<WriteAheadLog.Entry> recovered = new ArrayList<>(stateLoader.readLegacyWal());
                final WriteAheadLog wal;
                try {
                        wal = new WriteAheadLog(new File(WAL_DIR),
                                legacyWal.exists() ? List.of(legacyWal) : List.of());
                } catch (IOException e) {
                        throw new UncheckedIOException("Failed to open the write-ahead log", e);
                }
                for (var file : wal.sealedFiles()) {
                        if (!file.equals(legacyWal)) {
                                recovered.addAll(WriteAheadLog.read(file));
                        }
                }
                final var memTableWrapper = new MemTableWrapper(indices, fileIOService, segmentService, wal,
                        IN_MEMORY_RECORD_CNT_SOFT_LIMIT, IN_MEMORY_RECORD_CNT_HARD_LIMIT);
                memTableWrapper.recover(recovered);
                return new LSMService(memTableWrapper, indices, fileIOService, segmentService, mergeService);
        }


}
