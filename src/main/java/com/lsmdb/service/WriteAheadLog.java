package com.lsmdb.service;

import lombok.extern.slf4j.Slf4j;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.CRC32;

/**
 * Write-ahead log made of generations: {@code wal-<n>.log}. Every memtable has its own generation(s); when a
 * memtable is swapped out for flushing, the log is rotated, and the sealed generation files are deleted only after
 * the memtable has been persisted as a segment with its index.
 * <p>
 * Record layout: int idLen | id | long epochSecond | int nano | int payloadLen | payload | int crc32(all before).
 * Records are variable length, so payloads are not limited to a fixed slot size. A torn record at the tail of a
 * file (process killed mid-write) fails the length / CRC check and ends the replay of that file.
 */
@Slf4j
public class WriteAheadLog {

        public static final int MAX_PAYLOAD_BYTES = 16 * 1024 * 1024;
        private static final Pattern GEN_FILE = Pattern.compile("wal-(\\d+)\\.log");

        public record Entry(String id, Instant timestamp, byte[] payload) {
        }

        private final File dir;
        private final List<File> sealed = new ArrayList<>();
        private long generation;
        private File currentFile;
        private FileChannel channel;

        /**
         * Opens the log in {@code dir}. Existing generation files (and {@code extraSealed}, e.g. a legacy log) are kept
         * as sealed files belonging to the current memtable; a fresh generation is opened for new writes.
         */
        public WriteAheadLog(final File dir, final List<File> extraSealed) throws IOException {
                this.dir = dir;
                if (!dir.exists() && !dir.mkdirs()) {
                        throw new IOException("Failed to create WAL directory " + dir);
                }
                sealed.addAll(extraSealed);
                var existing = existingGenerations(dir);
                sealed.addAll(existing);
                generation = existing.isEmpty() ? 0 : generationOf(existing.get(existing.size() - 1)) + 1;
                openCurrent();
        }

        public synchronized List<File> sealedFiles() {
                return List.copyOf(sealed);
        }

        private void openCurrent() throws IOException {
                currentFile = new File(dir, "wal-" + generation + ".log");
                channel = FileChannel.open(currentFile.toPath(), StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                        StandardOpenOption.APPEND);
        }

        public synchronized void append(final String id, final Instant timestamp, final byte[] payload)
                throws IOException {
                var idBytes = id.getBytes(StandardCharsets.UTF_8);
                var buf = ByteBuffer.allocate(Integer.BYTES + idBytes.length + Long.BYTES + Integer.BYTES
                        + Integer.BYTES + payload.length + Integer.BYTES);
                buf.putInt(idBytes.length).put(idBytes)
                        .putLong(timestamp.getEpochSecond()).putInt(timestamp.getNano())
                        .putInt(payload.length).put(payload);
                var crc = new CRC32();
                crc.update(buf.array(), 0, buf.position());
                buf.putInt((int) crc.getValue());
                buf.flip();
                while (buf.hasRemaining()) {
                        channel.write(buf);
                }
        }

        /**
         * Seals the current generation and opens the next one. Returns every file that covered the memtable being
         * swapped out; the caller deletes them once that memtable is safely persisted.
         */
        public synchronized List<File> rotate() throws IOException {
                channel.close();
                var obsolete = new ArrayList<>(sealed);
                obsolete.add(currentFile);
                sealed.clear();
                generation++;
                openCurrent();
                return obsolete;
        }

        public static List<File> existingGenerations(final File dir) {
                var files = dir.listFiles((d, name) -> GEN_FILE.matcher(name).matches());
                if (files == null) {
                        return List.of();
                }
                return Arrays.stream(files).sorted(Comparator.comparingLong(WriteAheadLog::generationOf)).toList();
        }

        private static long generationOf(final File f) {
                Matcher m = GEN_FILE.matcher(f.getName());
                return m.matches() ? Long.parseLong(m.group(1)) : -1;
        }

        public static List<Entry> read(final File file) {
                var entries = new ArrayList<Entry>();
                try (var in = new DataInputStream(new BufferedInputStream(new FileInputStream(file), 1 << 16))) {
                        while (true) {
                                var crc = new CRC32();
                                int idLen = in.readInt();
                                if (idLen < 0 || idLen > 64 * 1024) {
                                        break;
                                }
                                var idBytes = in.readNBytes(idLen);
                                long sec = in.readLong();
                                int nano = in.readInt();
                                int len = in.readInt();
                                if (idBytes.length != idLen || len < 0 || len > MAX_PAYLOAD_BYTES) {
                                        break;
                                }
                                var payload = in.readNBytes(len);
                                if (payload.length != len) {
                                        break;
                                }
                                int storedCrc = in.readInt();
                                var header = ByteBuffer.allocate(Integer.BYTES + idLen + Long.BYTES + Integer.BYTES
                                        + Integer.BYTES);
                                header.putInt(idLen).put(idBytes).putLong(sec).putInt(nano).putInt(len);
                                crc.update(header.array());
                                crc.update(payload);
                                if ((int) crc.getValue() != storedCrc) {
                                        log.warn("WAL {}: checksum mismatch, ignoring the rest of the file", file);
                                        break;
                                }
                                entries.add(new Entry(new String(idBytes, StandardCharsets.UTF_8),
                                        Instant.ofEpochSecond(sec, nano), payload));
                        }
                } catch (EOFException ignored) {
                        // end of file, or a torn tail record
                } catch (IOException e) {
                        log.error("Failed to read WAL file {}", file, e);
                }
                return entries;
        }
}
