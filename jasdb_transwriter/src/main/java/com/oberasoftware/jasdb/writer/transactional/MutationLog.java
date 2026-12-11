package com.oberasoftware.jasdb.writer.transactional;

import com.oberasoftware.jasdb.api.exceptions.DatastoreException;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.zip.CRC32C;

/**
 * A small write-ahead log for record and primary-index mutations. Frames are
 * length delimited and checksummed so an incomplete final write can be safely
 * discarded. A prepared operation is rolled back during recovery; a committed
 * operation is redone. Both actions are idempotent at the writer boundary.
 */
public final class MutationLog implements AutoCloseable {
    static final int MAGIC = 0x4a57414c;
    static final int VERSION = 1;
    static final int FILE_HEADER_SIZE = Integer.BYTES * 2;
    private static final int FRAME_PREFIX_SIZE = Integer.BYTES * 2;
    private static final int FIXED_PAYLOAD_SIZE = Long.BYTES * 5 + Integer.BYTES * 3 + 2;
    private static final int MAX_FRAME_SIZE = 128 * 1024 * 1024;

    public enum FaultPoint {
        BEFORE_WRITE,
        AFTER_WRITE_BEFORE_FORCE,
        BEFORE_FORCE,
        BEFORE_CHECKPOINT
    }

    @FunctionalInterface
    public interface FaultInjector {
        void check(FaultPoint point) throws IOException;
    }

    enum FrameState {
        PREPARED((byte) 1),
        COMMITTED((byte) 2);

        private final byte id;

        FrameState(byte id) {
            this.id = id;
        }

        static FrameState byId(byte id) throws DatastoreException {
            for(FrameState state : values()) {
                if(state.id == id) {
                    return state;
                }
            }
            throw new DatastoreException("Unknown mutation log frame state");
        }
    }

    public record Mutation(UUID operationId, String documentId, String before, String after,
                           long schemaGeneration, long previousRevision, long newRevision) {
    }

    private final File location;
    private final FaultInjector faultInjector;
    private RandomAccessFile randomAccessFile;
    private FileChannel channel;

    public MutationLog(File location) {
        this(location, point -> { });
    }

    public MutationLog(File location, FaultInjector faultInjector) {
        this.location = location;
        this.faultInjector = faultInjector;
    }

    public void open() throws DatastoreException {
        try {
            randomAccessFile = new RandomAccessFile(location, "rw");
            channel = randomAccessFile.getChannel();
            if(channel.size() == 0) {
                ByteBuffer header = ByteBuffer.allocate(FILE_HEADER_SIZE);
                header.putInt(MAGIC).putInt(VERSION).flip();
                faultInjector.check(FaultPoint.BEFORE_WRITE);
                writeFully(header, 0);
                faultInjector.check(FaultPoint.BEFORE_FORCE);
                channel.force(true);
            } else {
                ByteBuffer header = ByteBuffer.allocate(FILE_HEADER_SIZE);
                if(!readFully(header, 0)) {
                    throw new DatastoreException("Mutation log header is truncated");
                }
                header.flip();
                if(header.getInt() != MAGIC || header.getInt() != VERSION) {
                    throw new DatastoreException("Unsupported mutation log format");
                }
            }
        } catch(IOException e) {
            closeQuietly();
            throw new DatastoreException("Unable to open mutation log", e);
        }
    }

    public synchronized void prepare(Mutation mutation) throws DatastoreException {
        append(mutation, FrameState.PREPARED);
    }

    public synchronized void commit(Mutation mutation) throws DatastoreException {
        append(mutation, FrameState.COMMITTED);
    }

    public synchronized void recover(BiConsumer<Mutation, Boolean> recoveryAction) throws DatastoreException {
        List<Mutation> prepared = new ArrayList<>();
        Set<UUID> committed = new HashSet<>();
        long position = FILE_HEADER_SIZE;
        try {
            while(position < channel.size()) {
                long frameStart = position;
                ByteBuffer prefix = ByteBuffer.allocate(FRAME_PREFIX_SIZE);
                if(!readFully(prefix, position)) {
                    truncateTail(frameStart);
                    break;
                }
                prefix.flip();
                int payloadLength = prefix.getInt();
                int expectedChecksum = prefix.getInt();
                position += FRAME_PREFIX_SIZE;
                if(payloadLength < FIXED_PAYLOAD_SIZE || payloadLength > MAX_FRAME_SIZE) {
                    throw new DatastoreException("Mutation log frame length is invalid");
                }
                if(position + payloadLength > channel.size()) {
                    truncateTail(frameStart);
                    break;
                }

                ByteBuffer payload = ByteBuffer.allocate(payloadLength);
                if(!readFully(payload, position)) {
                    truncateTail(frameStart);
                    break;
                }
                byte[] payloadBytes = payload.array();
                if(checksum(payloadBytes) != expectedChecksum) {
                    throw new DatastoreException("Mutation log frame checksum mismatch");
                }
                DecodedFrame decoded = decode(payloadBytes);
                if(decoded.state() == FrameState.PREPARED) {
                    prepared.add(decoded.mutation());
                } else {
                    committed.add(decoded.mutation().operationId());
                }
                position += payloadLength;
            }
        } catch(IOException e) {
            throw new DatastoreException("Unable to recover mutation log", e);
        }

        for(Mutation mutation : prepared) {
            recoveryAction.accept(mutation, committed.contains(mutation.operationId()));
        }
    }

    public synchronized void checkpoint() throws DatastoreException {
        try {
            faultInjector.check(FaultPoint.BEFORE_CHECKPOINT);
            channel.truncate(FILE_HEADER_SIZE);
            faultInjector.check(FaultPoint.BEFORE_FORCE);
            channel.force(true);
        } catch(IOException e) {
            throw new DatastoreException("Unable to checkpoint mutation log", e);
        }
    }

    private void append(Mutation mutation, FrameState state) throws DatastoreException {
        byte[] payload = encode(mutation, state);
        ByteBuffer frame = ByteBuffer.allocate(FRAME_PREFIX_SIZE + payload.length);
        frame.putInt(payload.length).putInt(checksum(payload)).put(payload).flip();
        try {
            faultInjector.check(FaultPoint.BEFORE_WRITE);
            writeFully(frame, channel.size());
            faultInjector.check(FaultPoint.AFTER_WRITE_BEFORE_FORCE);
            faultInjector.check(FaultPoint.BEFORE_FORCE);
            channel.force(true);
        } catch(IOException e) {
            throw new DatastoreException("Unable to append mutation log frame", e);
        }
    }

    private byte[] encode(Mutation mutation, FrameState state) throws DatastoreException {
        byte[] documentId = mutation.documentId().getBytes(StandardCharsets.UTF_8);
        byte[] before = bytes(mutation.before());
        byte[] after = bytes(mutation.after());
        long calculatedSize = (long) FIXED_PAYLOAD_SIZE + documentId.length + nullableSize(before) + nullableSize(after);
        if(calculatedSize > MAX_FRAME_SIZE) {
            throw new DatastoreException("Mutation log frame exceeds safety limit");
        }
        ByteBuffer payload = ByteBuffer.allocate((int) calculatedSize);
        payload.putLong(mutation.operationId().getMostSignificantBits());
        payload.putLong(mutation.operationId().getLeastSignificantBits());
        payload.put(state.id);
        payload.put((byte) 0);
        payload.putLong(mutation.schemaGeneration());
        payload.putLong(mutation.previousRevision());
        payload.putLong(mutation.newRevision());
        payload.putInt(documentId.length).putInt(length(before)).putInt(length(after));
        payload.put(documentId);
        putNullable(payload, before);
        putNullable(payload, after);
        return payload.array();
    }

    private DecodedFrame decode(byte[] bytes) throws DatastoreException {
        try {
            ByteBuffer payload = ByteBuffer.wrap(bytes);
            UUID operationId = new UUID(payload.getLong(), payload.getLong());
            FrameState state = FrameState.byId(payload.get());
            payload.get();
            long schemaGeneration = payload.getLong();
            long previousRevision = payload.getLong();
            long newRevision = payload.getLong();
            int idLength = payload.getInt();
            int beforeLength = payload.getInt();
            int afterLength = payload.getInt();
            validateLength(idLength, payload.remaining(), false);
            byte[] documentId = new byte[idLength];
            payload.get(documentId);
            String before = readNullable(payload, beforeLength);
            String after = readNullable(payload, afterLength);
            if(payload.hasRemaining()) {
                throw new DatastoreException("Mutation log frame has trailing bytes");
            }
            Mutation mutation = new Mutation(operationId, new String(documentId, StandardCharsets.UTF_8), before, after,
                    schemaGeneration, previousRevision, newRevision);
            return new DecodedFrame(mutation, state);
        } catch(RuntimeException e) {
            throw new DatastoreException("Invalid mutation log frame", e);
        }
    }

    private String readNullable(ByteBuffer payload, int length) throws DatastoreException {
        if(length == -1) {
            return null;
        }
        validateLength(length, payload.remaining(), false);
        byte[] value = new byte[length];
        payload.get(value);
        return new String(value, StandardCharsets.UTF_8);
    }

    private void validateLength(int length, int remaining, boolean nullable) throws DatastoreException {
        if((nullable && length == -1) || (length >= 0 && length <= remaining)) {
            return;
        }
        throw new DatastoreException("Invalid mutation log value length");
    }

    private byte[] bytes(String value) {
        return value == null ? null : value.getBytes(StandardCharsets.UTF_8);
    }

    private int length(byte[] value) {
        return value == null ? -1 : value.length;
    }

    private int nullableSize(byte[] value) {
        return value == null ? 0 : value.length;
    }

    private void putNullable(ByteBuffer buffer, byte[] value) {
        if(value != null) {
            buffer.put(value);
        }
    }

    private int checksum(byte[] payload) {
        CRC32C checksum = new CRC32C();
        checksum.update(payload, 0, payload.length);
        return (int) checksum.getValue();
    }

    private void truncateTail(long position) throws IOException {
        channel.truncate(position);
        channel.force(true);
    }

    private boolean readFully(ByteBuffer buffer, long position) throws IOException {
        int read = 0;
        while(buffer.hasRemaining()) {
            int current = channel.read(buffer, position + read);
            if(current < 0) {
                return false;
            }
            if(current == 0) {
                return false;
            }
            read += current;
        }
        return true;
    }

    private void writeFully(ByteBuffer buffer, long position) throws IOException {
        int written = 0;
        while(buffer.hasRemaining()) {
            int current = channel.write(buffer, position + written);
            if(current <= 0) {
                throw new IOException("Unable to make progress while writing mutation log");
            }
            written += current;
        }
    }

    @Override
    public synchronized void close() throws DatastoreException {
        try {
            if(channel != null) {
                channel.force(true);
                channel.close();
            }
            if(randomAccessFile != null) {
                randomAccessFile.close();
            }
        } catch(IOException e) {
            throw new DatastoreException("Unable to close mutation log", e);
        } finally {
            channel = null;
            randomAccessFile = null;
        }
    }

    private void closeQuietly() {
        try {
            if(channel != null) {
                channel.close();
            }
            if(randomAccessFile != null) {
                randomAccessFile.close();
            }
        } catch(IOException ignored) {
            // The original open failure is more useful to the caller.
        }
    }

    private record DecodedFrame(Mutation mutation, FrameState state) {
    }
}
