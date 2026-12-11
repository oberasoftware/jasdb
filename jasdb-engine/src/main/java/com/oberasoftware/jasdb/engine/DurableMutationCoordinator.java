package com.oberasoftware.jasdb.engine;

import com.oberasoftware.jasdb.api.exceptions.DatastoreException;
import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import com.oberasoftware.jasdb.api.exceptions.RuntimeJasDBException;
import com.oberasoftware.jasdb.writer.transactional.MutationLog;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.zip.CRC32C;

/**
 * Coordinates the authoritative bag mutation across the record store and all
 * derived indexes. The WAL establishes whether recovery rolls a prepared
 * operation back or redoes a committed one. The state file makes revisions and
 * completed operation identifiers durable across WAL checkpoints.
 */
final class DurableMutationCoordinator implements AutoCloseable {
    private static final int STATE_MAGIC = 0x4a4d5354;
    private static final int STATE_VERSION = 1;
    private static final int STATE_HEADER_SIZE = Integer.BYTES * 4;
    private static final int MAX_STATE_SIZE = 64 * 1024 * 1024;
    private static final int CHECKPOINT_INTERVAL = 1024;

    @FunctionalInterface
    interface MutationApplier {
        void apply(String documentId, String contents) throws JasDBStorageException;
    }

    private record Completion(String documentId, byte[] fingerprint, long revision) {
    }

    private final File stateFile;
    private final MutationLog mutationLog;
    private final boolean synchronousWrites;
    private final CheckpointFlusher checkpointFlusher;

    @FunctionalInterface
    interface CheckpointFlusher {
        void flush() throws JasDBStorageException;
    }

    private final Map<String, Long> revisions = new HashMap<>();
    private final Map<UUID, Completion> completedOperations = new HashMap<>();
    private boolean unhealthy;
    private boolean recoveryApplied;
    private boolean recoveryPending;
    private int mutationsSinceCheckpoint;

    DurableMutationCoordinator(File journalFile) {
        this(journalFile, new MutationLog(journalFile));
    }

    DurableMutationCoordinator(File journalFile, MutationLog mutationLog) {
        this(journalFile, mutationLog, true, () -> { });
    }

    DurableMutationCoordinator(File journalFile, MutationLog mutationLog, boolean synchronousWrites,
                               CheckpointFlusher checkpointFlusher) {
        this.synchronousWrites = synchronousWrites;
        this.checkpointFlusher = checkpointFlusher;
        this.mutationLog = mutationLog;
        this.stateFile = new File(journalFile + ".state");
    }

    synchronized void open(MutationApplier recoveryApplier) throws JasDBStorageException {
        loadState();
        mutationLog.open();
        try {
            mutationLog.recover((mutation, committed) -> {
                recoveryPending = true;
                Completion completion = completedOperations.get(mutation.operationId());
                if(committed && completion != null) {
                    validateRetry(completion, mutation.documentId(), mutation.after());
                    return;
                }
                try {
                    recoveryApplier.apply(mutation.documentId(), committed ? mutation.after() : mutation.before());
                    recoveryApplied = true;
                    if(committed) {
                        recordCompletion(mutation);
                    }
                } catch(JasDBStorageException e) {
                    throw new RuntimeJasDBException("Unable to recover bag mutation", e);
                }
            });
        } catch(RuntimeJasDBException | JasDBStorageException e) {
            unhealthy = true;
            if(e instanceof JasDBStorageException storageException) {
                throw storageException;
            }
            throw new DatastoreException("Unable to recover bag mutation coordinator", e.getCause());
        }
    }

    synchronized long execute(UUID operationId, String documentId, String before, String after,
                              MutationApplier applier) throws JasDBStorageException {
        ensureHealthy();
        Completion previous = completedOperations.get(operationId);
        if(previous != null) {
            validateRetry(previous, documentId, after);
            return previous.revision();
        }

        long previousRevision = revisions.getOrDefault(documentId, 0L);
        MutationLog.Mutation mutation = new MutationLog.Mutation(operationId, documentId, before, after,
                0, previousRevision, previousRevision + 1);
        try {
            if(synchronousWrites) {
                mutationLog.prepare(mutation);
            }
            applier.apply(documentId, after);
            if(synchronousWrites) {
                mutationLog.commit(mutation);
            }
            recordCompletion(mutation);
            mutationsSinceCheckpoint++;
            if(synchronousWrites && mutationsSinceCheckpoint >= CHECKPOINT_INTERVAL) {
                checkpoint();
            }
            return mutation.newRevision();
        } catch(JasDBStorageException | RuntimeException e) {
            unhealthy = true;
            if(e instanceof JasDBStorageException storageException) {
                throw storageException;
            }
            throw new DatastoreException("Bag mutation outcome is uncertain; reopen is required", e);
        }
    }

    synchronized long revision(String documentId) throws JasDBStorageException {
        ensureHealthy();
        return revisions.getOrDefault(documentId, 0L);
    }

    synchronized boolean isCompleted(UUID operationId, String documentId, String after) throws JasDBStorageException {
        ensureHealthy();
        Completion completion = completedOperations.get(operationId);
        if(completion == null) {
            return false;
        }
        validateRetry(completion, documentId, after);
        return true;
    }

    synchronized boolean isHealthy() {
        return !unhealthy;
    }

    synchronized void markUnhealthy() {
        unhealthy = true;
    }

    synchronized boolean wasRecoveryApplied() {
        return recoveryApplied;
    }

    synchronized boolean hasRecoveryPending() {
        return recoveryPending;
    }

    synchronized void finishRecovery() throws JasDBStorageException {
        ensureHealthy();
        if(recoveryPending) {
            checkpoint();
            recoveryPending = false;
        }
    }

    synchronized void flush() throws JasDBStorageException {
        ensureHealthy();
        try {
            checkpoint();
        } catch(JasDBStorageException | RuntimeException e) {
            unhealthy = true;
            throw e;
        }
    }

    private void checkpoint() throws JasDBStorageException {
        // Persist applied records and indexes before publishing revisions or discarding recovery frames.
        checkpointFlusher.flush();
        saveState();
        mutationLog.checkpoint();
        recoveryApplied = false;
        mutationsSinceCheckpoint = 0;
    }

    private void recordCompletion(MutationLog.Mutation mutation) {
        revisions.put(mutation.documentId(), mutation.newRevision());
        completedOperations.put(mutation.operationId(), new Completion(mutation.documentId(),
                fingerprint(mutation.documentId(), mutation.after()), mutation.newRevision()));
    }

    private void validateRetry(Completion completion, String documentId, String after) {
        if(!completion.documentId().equals(documentId)
                || !Arrays.equals(completion.fingerprint(), fingerprint(documentId, after))) {
            throw new IllegalArgumentException("Operation identifier was already used for a different mutation");
        }
    }

    private byte[] fingerprint(String documentId, String after) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update(documentId.getBytes(StandardCharsets.UTF_8));
            digest.update((byte) 0);
            if(after == null) {
                digest.update((byte) 0xff);
            } else {
                digest.update(after.getBytes(StandardCharsets.UTF_8));
            }
            return digest.digest();
        } catch(NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }

    private void loadState() throws JasDBStorageException {
        if(!stateFile.exists()) {
            return;
        }
        try(RandomAccessFile file = new RandomAccessFile(stateFile, "r")) {
            if(file.length() < STATE_HEADER_SIZE) {
                throw new DatastoreException("Mutation coordinator state is truncated");
            }
            int magic = file.readInt();
            int version = file.readInt();
            int length = file.readInt();
            int checksum = file.readInt();
            if(magic != STATE_MAGIC || version != STATE_VERSION || length < 0 || length > MAX_STATE_SIZE
                    || file.length() != STATE_HEADER_SIZE + (long) length) {
                throw new DatastoreException("Mutation coordinator state header is invalid");
            }
            byte[] payload = new byte[length];
            file.readFully(payload);
            if(checksum(payload) != checksum) {
                throw new DatastoreException("Mutation coordinator state checksum mismatch");
            }
            readStatePayload(payload);
        } catch(IOException e) {
            throw new DatastoreException("Unable to load mutation coordinator state", e);
        }
    }

    private void readStatePayload(byte[] payload) throws IOException, DatastoreException {
        try(DataInputStream input = new DataInputStream(new ByteArrayInputStream(payload))) {
            int revisionCount = readCount(input);
            for(int i = 0; i < revisionCount; i++) {
                revisions.put(readString(input), input.readLong());
            }
            int completionCount = readCount(input);
            for(int i = 0; i < completionCount; i++) {
                UUID operationId = new UUID(input.readLong(), input.readLong());
                String documentId = readString(input);
                long revision = input.readLong();
                int fingerprintLength = input.readInt();
                if(fingerprintLength != 32) {
                    throw new DatastoreException("Mutation completion fingerprint is invalid");
                }
                byte[] fingerprint = new byte[fingerprintLength];
                input.readFully(fingerprint);
                completedOperations.put(operationId, new Completion(documentId, fingerprint, revision));
            }
            if(input.read() != -1) {
                throw new DatastoreException("Mutation coordinator state has trailing bytes");
            }
        } catch(EOFException e) {
            throw new DatastoreException("Mutation coordinator state payload is truncated", e);
        }
    }

    private int readCount(DataInputStream input) throws IOException, DatastoreException {
        int count = input.readInt();
        if(count < 0 || count > 1_000_000) {
            throw new DatastoreException("Mutation coordinator state count is invalid");
        }
        return count;
    }

    private String readString(DataInputStream input) throws IOException, DatastoreException {
        int length = input.readInt();
        if(length < 0 || length > MAX_STATE_SIZE) {
            throw new DatastoreException("Mutation coordinator string length is invalid");
        }
        byte[] bytes = new byte[length];
        input.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private void saveState() throws JasDBStorageException {
        byte[] payload;
        try(ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream output = new DataOutputStream(bytes)) {
            output.writeInt(revisions.size());
            for(Map.Entry<String, Long> revision : revisions.entrySet()) {
                writeString(output, revision.getKey());
                output.writeLong(revision.getValue());
            }
            output.writeInt(completedOperations.size());
            for(Map.Entry<UUID, Completion> operation : completedOperations.entrySet()) {
                output.writeLong(operation.getKey().getMostSignificantBits());
                output.writeLong(operation.getKey().getLeastSignificantBits());
                writeString(output, operation.getValue().documentId());
                output.writeLong(operation.getValue().revision());
                output.writeInt(operation.getValue().fingerprint().length);
                output.write(operation.getValue().fingerprint());
            }
            output.flush();
            payload = bytes.toByteArray();
        } catch(IOException e) {
            throw new DatastoreException("Unable to serialize mutation coordinator state", e);
        }
        if(payload.length > MAX_STATE_SIZE) {
            throw new DatastoreException("Mutation coordinator state exceeds the safety limit");
        }

        File temporary = new File(stateFile + ".tmp");
        try(RandomAccessFile file = new RandomAccessFile(temporary, "rw"); FileChannel channel = file.getChannel()) {
            channel.truncate(0);
            ByteBuffer buffer = ByteBuffer.allocate(STATE_HEADER_SIZE + payload.length);
            buffer.putInt(STATE_MAGIC).putInt(STATE_VERSION).putInt(payload.length).putInt(checksum(payload)).put(payload).flip();
            while(buffer.hasRemaining()) {
                if(channel.write(buffer) <= 0) {
                    throw new IOException("Unable to make progress writing mutation coordinator state");
                }
            }
            channel.force(true);
        } catch(IOException e) {
            throw new DatastoreException("Unable to persist mutation coordinator state", e);
        }
        try {
            try {
                Files.move(temporary.toPath(), stateFile.toPath(), StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } catch(AtomicMoveNotSupportedException e) {
                Files.move(temporary.toPath(), stateFile.toPath(), StandardCopyOption.REPLACE_EXISTING);
            }
        } catch(IOException e) {
            throw new DatastoreException("Unable to publish mutation coordinator state", e);
        }
    }

    private void writeString(DataOutputStream output, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        output.writeInt(bytes.length);
        output.write(bytes);
    }

    private int checksum(byte[] payload) {
        CRC32C crc = new CRC32C();
        crc.update(payload, 0, payload.length);
        return (int) crc.getValue();
    }

    private void ensureHealthy() throws DatastoreException {
        if(unhealthy) {
            throw new DatastoreException("Bag storage is unhealthy after an uncertain mutation; reopen is required");
        }
    }

    @Override
    public synchronized void close() throws JasDBStorageException {
        JasDBStorageException failure = null;
        if(!unhealthy && (mutationsSinceCheckpoint > 0 || recoveryPending)) {
            try {
                checkpoint();
            } catch(JasDBStorageException e) {
                failure = e;
            }
        }
        try {
            mutationLog.close();
        } catch(JasDBStorageException e) {
            if(failure == null) {
                failure = e;
            } else {
                failure.addSuppressed(e);
            }
        }
        if(failure != null) {
            throw failure;
        }
    }
}
