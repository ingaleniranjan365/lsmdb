package com.lsmdb.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.lsmdb.SegmentConfig;
import com.lsmdb.entity.Metadata;
import com.lsmdb.entity.Segment;
import com.lsmdb.entity.SegmentIndex;
import io.vertx.core.buffer.Buffer;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.springframework.util.SerializationUtils;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

@Slf4j
@Data
public class FileIOService {

        private final ObjectMapper mapper = new ObjectMapper();
        private final File wal_file;
        private final Integer buffer_size;
        private final int metadataSize;
        private final int inMemoryRecordCntHardLimit;

        /**
         * @param walPath the legacy fixed-slot WAL file (read once on upgrade, see StateLoader)
         */
        public FileIOService(final String walPath, final int buffer_size,
                             int inMemoryRecordCntHardLimit) {
                wal_file = new File(walPath);
                this.buffer_size = buffer_size;
                this.metadataSize = Integer.BYTES;
                this.inMemoryRecordCntHardLimit = inMemoryRecordCntHardLimit;
        }

        /**
         * Writes the memtable as a segment plus its index. Throws if anything fails, so the caller keeps the WAL.
         */
        public SegmentIndex persist(
                final Segment segment,
                final Map<String, ImmutablePair<Instant, Buffer>> memTable
        ) throws IOException {
                final Map<String, Metadata> index = new HashMap<>();
                var segmentBuffer = Buffer.buffer();

                for (Map.Entry<String, ImmutablePair<Instant, Buffer>> entry : memTable.entrySet()) {
                        var id = entry.getKey();
                        var instant = entry.getValue().left;
                        var value = entry.getValue().right;
                        var metadata = new Metadata(segmentBuffer.length(), value.length(), instant);
                        segmentBuffer.appendBuffer(value);
                        index.put(id, metadata);
                }

                // Segment numbers are never reused, so overwrite (not append): offsets start at 0.
                writeAtomically(new File(segment.getSegmentPath()), segmentBuffer.getBytes());
                final var segmentIndex = new SegmentIndex(segment, index);
                writeAtomically(new File(segment.getIndexPath()), SerializationUtils.serialize(segmentIndex));
                return segmentIndex;
        }

        /**
         * Write to a temp file and rename over the target, so a crash never leaves a truncated file behind.
         */
        public static void writeAtomically(final File target, final byte[] bytes) throws IOException {
                var parent = target.getAbsoluteFile().getParentFile();
                if (!parent.exists() && !parent.mkdirs() && !parent.exists()) {
                        throw new IOException("Failed to create directory " + parent);
                }
                var tmp = new File(parent, target.getName() + ".tmp");
                FileUtils.writeByteArrayToFile(tmp, bytes);
                Files.move(tmp.toPath(), target.toPath(), StandardCopyOption.REPLACE_EXISTING,
                        StandardCopyOption.ATOMIC_MOVE);
        }

        public void persistConfig(final String configPath, final SegmentConfig config) {
                try {
                        writeAtomically(new File(configPath), mapper.writeValueAsBytes(config));
                } catch (IOException exception) {
                        throw new IllegalStateException("Failed to persist segment config", exception);
                }
        }

        public byte[] readBytes(final String path, final Metadata metadata) throws IOException {
                try (RandomAccessFile raf = new RandomAccessFile(path, "r")) {
                        raf.seek(metadata.getOffset());
                        byte[] in = new byte[(int) metadata.getSize()];
                        raf.readFully(in);
                        return in;
                }
        }

        public Optional<SegmentConfig> getSegmentConfig(final String path) {
                try {
                        return Optional.of(
                                mapper.readValue(new File(path), SegmentConfig.class));
                } catch (IOException e) {
                        e.printStackTrace();
                        return Optional.empty();
                }
        }

        public Optional<SegmentIndex> getIndex(String path) {
                var file = new File(path);
                if (!file.exists()) {
                        return Optional.empty();
                }
                try (var ois = new ObjectInputStream(new ByteArrayInputStream(FileUtils.readFileToByteArray(file)))) {
                        return Optional.of((SegmentIndex) ois.readObject());
                } catch (IOException | ClassNotFoundException e) {
                        log.error("Unreadable segment index {}", path, e);
                        return Optional.empty();
                }
        }

        public void persistIndex(final String newIndexPath, final byte[] indicesBytes) throws IOException {
                writeAtomically(new File(newIndexPath), indicesBytes);
        }

        public int getRecordSize() {
                return metadataSize + buffer_size;
        }
}
