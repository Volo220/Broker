package com.volo.broker.persistence.aol.state;

import com.volo.broker.persistence.aol.io.AolFile;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.stream.Stream;

/**
 * Manages the ordered collection of {@link StateJournalSegment} files for a single queue.
 */
public final class QueueStateJournal implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(QueueStateJournal.class);
    private static final String EXTENSION = ".state";

    public record StateWriteResult(
            long stateSeq,
            AolFile writtenFile,
            @Nullable AolFile sealedFile
    ) {}

    private final Path stateDir;
    private final StateJournalRolloverPolicy policy;
    private final StateRecordCodec codec;
    private final NavigableMap<Long, StateJournalSegment> segments = new TreeMap<>();
    private @Nullable StateJournalSegment activeSegment;
    private long nextStateSeq;

    private QueueStateJournal(Path stateDir, StateJournalRolloverPolicy policy, StateRecordCodec codec) {
        this.stateDir = stateDir;
        this.policy = policy;
        this.codec = codec;
    }

    public static QueueStateJournal open(
            Path stateDir,
            StateJournalRolloverPolicy policy,
            StateRecordCodec codec,
            StateTailValidator tailValidator
    ) throws IOException {
        Objects.requireNonNull(stateDir, "stateDir");
        Objects.requireNonNull(policy, "policy");
        Objects.requireNonNull(codec, "codec");
        Objects.requireNonNull(tailValidator, "tailValidator");
        Files.createDirectories(stateDir);

        QueueStateJournal journal = new QueueStateJournal(stateDir, policy, codec);
        List<Long> baseSeqs = listSegmentBaseSeqs(stateDir);
        if (baseSeqs.isEmpty()) {
            return journal;
        }

        try {
            journal.openSegments(baseSeqs, tailValidator);
            return journal;
        } catch (IOException | RuntimeException e) {
            journal.close();
            throw e;
        }
    }

    public StateWriteResult append(StateOpType opType, long queueOffset, long timestamp) throws IOException {
        Objects.requireNonNull(opType, "opType");
        long seq = nextStateSeq++;
        AolFile sealedFile = null;

        if (activeSegment == null) {
            openNewActiveSegment(seq);
        } else if (activeSegment.size() + StateRecordCodec.RECORD_SIZE > policy.targetSegmentBytes()) {
            sealedFile = sealActiveSegment();
            openNewActiveSegment(seq);
        }

        ByteBuffer encoded = codec.encode(new StateRecord(seq, opType, queueOffset, timestamp));
        StateJournalSegment target = activeSegment;
        target.append(encoded, seq);
        return new StateWriteResult(seq, target.file(), sealedFile);
    }

    public void replayAll(Consumer<StateRecord> visitor) throws IOException {
        Objects.requireNonNull(visitor, "visitor");
        for (StateJournalSegment segment : segments.values()) {
            segment.scanRecords(codec, visitor);
        }
    }

    public void replayAfter(long afterStateSeq, Consumer<StateRecord> visitor) throws IOException {
        Objects.requireNonNull(visitor, "visitor");
        List<StateJournalSegment> list = new ArrayList<>(segments.values());
        for (int i = 0; i < list.size(); i++) {
            StateJournalSegment segment = list.get(i);
            boolean canSkip = segment.isSealed()
                    && i + 1 < list.size()
                    && list.get(i + 1).baseStateSeq() <= afterStateSeq + 1L;
            if (canSkip) {
                continue;
            }
            segment.scanRecords(codec, rec -> {
                if (rec.stateSeq() > afterStateSeq) {
                    visitor.accept(rec);
                }
            });
        }
    }

    public List<StateJournalSegment> detachSegmentsUpTo(long maxAppliedStateSeq) {
        if (maxAppliedStateSeq < 0L || segments.size() <= 1) {
            return List.of();
        }
        List<StateJournalSegment> detached = new ArrayList<>();
        Iterator<Map.Entry<Long, StateJournalSegment>> it = segments.entrySet().iterator();
        StateJournalSegment current = it.next().getValue();
        while (it.hasNext()) {
            StateJournalSegment next = it.next().getValue();
            if (current.isSealed() && current != activeSegment && next.baseStateSeq() <= maxAppliedStateSeq + 1L) {
                detached.add(current);
            }
            current = next;
        }
        for (StateJournalSegment seg : detached) {
            segments.remove(seg.baseStateSeq());
        }
        return detached;
    }

    public int deleteSegmentsUpTo(long maxAppliedStateSeq) throws IOException {
        List<StateJournalSegment> detached = detachSegmentsUpTo(maxAppliedStateSeq);
        for (StateJournalSegment seg : detached) {
            seg.close();
            Files.deleteIfExists(seg.path());
        }
        return detached.size();
    }

    public long totalSizeBytes() {
        long total = 0L;
        for (StateJournalSegment segment : segments.values()) {
            total += segment.size();
        }
        return total;
    }

    public long lastWrittenStateSeq() {
        return nextStateSeq - 1L;
    }

    public long nextStateSeq() {
        return nextStateSeq;
    }

    public int segmentCount() {
        return segments.size();
    }

    @Override
    public void close() throws IOException {
        IOException first = null;
        for (StateJournalSegment segment : segments.values()) {
            try {
                segment.close();
            } catch (IOException e) {
                if (first == null) first = e;
            }
        }
        segments.clear();
        activeSegment = null;
        if (first != null) throw first;
    }

    private void openSegments(List<Long> baseSeqs, StateTailValidator tailValidator) throws IOException {
        for (int i = 0; i < baseSeqs.size(); i++) {
            long baseSeq = baseSeqs.get(i);
            boolean isLast = (i == baseSeqs.size() - 1);
            Path path = stateDir.resolve(StateJournalSegment.formatFileName(baseSeq));
            StateJournalSegment segment = StateJournalSegment.openExisting(path, baseSeq, !isLast);
            segments.put(baseSeq, segment);
            if (isLast) {
                StateTailValidator.ValidationResult tail =
                        tailValidator.validate(segment.file(), StateSegmentHeader.SIZE, baseSeq);
                if (tail.truncationNeeded()) {
                    log.warn("State segment '{}': truncating corrupt tail at {} (was {})",
                            segment.path(), tail.lastValidPosition(), segment.size());
                    segment.file().truncate(tail.lastValidPosition());
                }
                if (tail.recordsFound() > 0) {
                    segment.updateLastStateSeq(tail.lastStateSeq());
                    nextStateSeq = tail.lastStateSeq() + 1L;
                } else {
                    nextStateSeq = baseSeq;
                }
                activeSegment = segment;
            }
        }
    }

    private AolFile sealActiveSegment() {
        StateJournalSegment old = activeSegment;
        old.seal();
        activeSegment = null;
        return old.file();
    }

    private void openNewActiveSegment(long baseStateSeq) throws IOException {
        StateJournalSegment created = StateJournalSegment.create(stateDir, baseStateSeq);
        segments.put(baseStateSeq, created);
        activeSegment = created;
    }

    private static List<Long> listSegmentBaseSeqs(Path stateDir) throws IOException {
        try (Stream<Path> stream = Files.list(stateDir)) {
            return stream
                    .map(p -> p.getFileName().toString())
                    .filter(name -> name.endsWith(EXTENSION) && isNumericStem(name))
                    .map(name -> Long.parseLong(name.substring(0, name.length() - EXTENSION.length())))
                    .sorted()
                    .toList();
        }
    }

    private static boolean isNumericStem(String fileName) {
        String stem = fileName.substring(0, fileName.length() - EXTENSION.length());
        if (stem.isEmpty()) return false;
        for (int i = 0; i < stem.length(); i++) {
            if (!Character.isDigit(stem.charAt(i))) return false;
        }
        return true;
    }
}
