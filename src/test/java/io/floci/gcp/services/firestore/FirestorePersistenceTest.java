package io.floci.gcp.services.firestore;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.firestore.v1.CommitRequest;
import com.google.firestore.v1.CommitResponse;
import com.google.firestore.v1.Document;
import com.google.firestore.v1.DocumentTransform;
import com.google.firestore.v1.Precondition;
import com.google.firestore.v1.Value;
import com.google.firestore.v1.Write;
import com.google.protobuf.Timestamp;
import io.floci.gcp.core.common.GcpException;
import io.floci.gcp.core.storage.PersistentStorage;
import io.floci.gcp.services.firestore.model.StoredDocument;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.DateTimeException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class FirestorePersistenceTest {

    private static final String DB = "projects/p1/databases/(default)";
    private static final String PARENT = DB + "/documents/events/";
    private static final Instant NOW = Instant.parse("2026-10-14T12:05:00Z");

    @TempDir
    Path directory;
    private PersistentStorage<String, StoredDocument> storage;
    private FirestoreService service;
    private final AtomicInteger snapshotSerializations = new AtomicInteger();

    @BeforeEach
    void setUp() {
        storage = storage();
        service = new FirestoreService(storage);
        storage.put(PARENT + "sentinel", new CountingDocument(snapshotSerializations));
        snapshotSerializations.set(0);
    }

    private PersistentStorage<String, StoredDocument> storage() {
        return new PersistentStorage<>(directory.resolve("firestore-documents.json"), new TypeReference<>() {});
    }

    @Test
    void notificationSizedCommitsPersistExactlyTwiceAndReloadAll52Events() {
        for (int count : List.of(41, 11)) {
            List<Write> writes = IntStream.range(0, count)
                    .mapToObj(i -> update(count + "-" + i, "event"))
                    .toList();
            assertEquals(count, service.commit(writes, new byte[0], NOW).size());
        }

        assertEquals(2, snapshotSerializations.get(), "each commit must serialize the sentinel only once");
        var reloaded = storage();
        reloaded.load();
        assertEquals(53, reloaded.keys().size());
        assertTrue(reloaded.get(PARENT + "41-40").isPresent());
        assertTrue(reloaded.get(PARENT + "11-10").isPresent());
    }

    @Test
    void updatesTransformsAndDeletesShareOneDurableSnapshot() {
        service.applyWrite(update("deleted", "before"), NOW.minusSeconds(1));
        snapshotSerializations.set(0);
        Write transformed = update("transformed", "after").toBuilder()
                .addUpdateTransforms(DocumentTransform.FieldTransform.newBuilder()
                        .setFieldPath("written_at")
                        .setSetToServerValue(DocumentTransform.FieldTransform.ServerValue.REQUEST_TIME))
                .build();
        service.commit(List.of(transformed, Write.newBuilder().setDelete(PARENT + "deleted").build()),
                new byte[0], NOW);

        assertEquals(1, snapshotSerializations.get());
        var reloaded = storage();
        reloaded.load();
        assertTrue(reloaded.get(PARENT + "deleted").isEmpty());
        assertEquals(NOW.toString(), reloaded.get(PARENT + "transformed").orElseThrow()
                .getFields().get("written_at").getStringValue());
    }

    @Test
    void standaloneUpdateWithTransformAlsoPersistsOnce() {
        Write transformed = update("transformed", "after").toBuilder()
                .addUpdateTransforms(DocumentTransform.FieldTransform.newBuilder()
                        .setFieldPath("written_at")
                        .setSetToServerValue(DocumentTransform.FieldTransform.ServerValue.REQUEST_TIME))
                .build();
        service.applyWrite(transformed, NOW);
        assertEquals(1, snapshotSerializations.get());
    }

    @Test
    void failedPreconditionLeavesNoPartialMutationOrSnapshot() throws Exception {
        byte[] before = Files.readAllBytes(directory.resolve("firestore-documents.json"));
        Write invalid = update("missing", "after").toBuilder()
                .setCurrentDocument(Precondition.newBuilder().setExists(true))
                .build();
        assertThrows(GcpException.class, () -> service.commit(
                List.of(update("created", "new"), invalid), new byte[0], NOW));

        assertEquals(0, snapshotSerializations.get());
        assertTrue(service.getDocument(PARENT + "created").isEmpty());
        assertArrayEquals(before, Files.readAllBytes(directory.resolve("firestore-documents.json")));
    }

    @Test
    void invalidLaterValueRollsBackEarlierWritesBeforePersistence() throws Exception {
        byte[] before = Files.readAllBytes(directory.resolve("firestore-documents.json"));
        Write invalid = Write.newBuilder().setUpdate(Document.newBuilder()
                .setName(PARENT + "invalid")
                .putFields("timestamp", Value.newBuilder().setTimestampValue(
                        Timestamp.newBuilder().setSeconds(Long.MAX_VALUE)).build())).build();

        assertThrows(DateTimeException.class, () -> service.commit(
                List.of(update("created", "new"), invalid), new byte[0], NOW));
        assertEquals(0, snapshotSerializations.get());
        assertTrue(service.getDocument(PARENT + "created").isEmpty());
        assertTrue(service.getDocument(PARENT + "invalid").isEmpty());
        assertArrayEquals(before, Files.readAllBytes(directory.resolve("firestore-documents.json")));
    }

    @Test
    void failedPersistenceReturnsGrpcErrorAndPreservesSnapshotForRetry() throws Exception {
        byte[] before = Files.readAllBytes(directory.resolve("firestore-documents.json"));
        Path blockedTemp = Files.createDirectory(directory.resolve("firestore-documents.json.tmp"));
        var observer = new CommitObserver();
        new FirestoreController(service).commit(CommitRequest.newBuilder()
                .setDatabase(DB)
                .addWrites(update("one", "new"))
                .addWrites(update("two", "new"))
                .build(), observer);

        assertNotNull(observer.error);
        assertEquals(Status.Code.INTERNAL, Status.fromThrowable(observer.error).getCode());
        assertFalse(observer.completed);
        assertTrue(observer.messages.isEmpty());
        assertTrue(service.getDocument(PARENT + "one").isEmpty());
        assertTrue(service.getDocument(PARENT + "two").isEmpty());
        assertArrayEquals(before, Files.readAllBytes(directory.resolve("firestore-documents.json")));

        Files.delete(blockedTemp);
        service.commit(List.of(update("one", "new"), update("two", "new")), new byte[0], NOW);
        var reloaded = storage();
        reloaded.load();
        assertEquals(3, reloaded.keys().size());
    }

    private static Write update(String id, String value) {
        return Write.newBuilder().setUpdate(Document.newBuilder()
                .setName(PARENT + id)
                .putFields("value", Value.newBuilder().setStringValue(value).build())).build();
    }

    /** A sentinel counts real JSON serialization passes, rather than mocked storage calls. */
    public static final class CountingDocument extends StoredDocument {
        private final AtomicInteger serializations;

        CountingDocument(AtomicInteger serializations) {
            super(PARENT + "sentinel", NOW.toString(), NOW.toString(), Map.of());
            this.serializations = serializations;
        }

        @Override
        public String getName() {
            serializations.incrementAndGet();
            return super.getName();
        }
    }

    private static final class CommitObserver implements StreamObserver<CommitResponse> {
        final List<CommitResponse> messages = new ArrayList<>();
        Throwable error;
        boolean completed;

        public void onNext(CommitResponse value) { messages.add(value); }
        public void onError(Throwable error) { this.error = error; }
        public void onCompleted() { completed = true; }
    }
}
