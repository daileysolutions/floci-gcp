package io.floci.gcp.core.storage;

import com.fasterxml.jackson.core.type.TypeReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.*;

class PersistentStorageTest {

    @TempDir
    Path directory;

    private PersistentStorage<String, String> storage() {
        return new PersistentStorage<>(directory.resolve("store.json"), new TypeReference<>() {});
    }

    @Test
    void mixedBatchSurvivesReloadAndPreservesUntouchedValues() {
        var storage = storage();
        storage.put("untouched", "original");
        storage.put("deleted", "old");
        storage.writeBatch(() -> {
            storage.put("first", "one");
            storage.put("second", "two");
            storage.delete("deleted");
            return null;
        });

        var reloaded = storage();
        reloaded.load();
        assertEquals(Set.of("untouched", "first", "second"), reloaded.keys());
        assertEquals("original", reloaded.get("untouched").orElseThrow());
        assertEquals("one", reloaded.get("first").orElseThrow());
        assertEquals("two", reloaded.get("second").orElseThrow());
    }

    @Test
    void failedCallbackRollsBackAllMutationsWithoutReplacingSnapshot() throws Exception {
        var storage = storage();
        storage.put("existing", "before");
        byte[] snapshot = Files.readAllBytes(directory.resolve("store.json"));

        assertThrows(IllegalArgumentException.class, () -> storage.writeBatch(() -> {
            storage.put("created", "new");
            storage.delete("existing");
            throw new IllegalArgumentException("invalid later write");
        }));

        assertEquals(Set.of("existing"), storage.keys());
        assertEquals("before", storage.get("existing").orElseThrow());
        assertArrayEquals(snapshot, Files.readAllBytes(directory.resolve("store.json")));
    }

    @Test
    void failedSnapshotRollsBackBatchAndCanBeRetried() throws Exception {
        var storage = storage();
        storage.put("existing", "before");
        byte[] snapshot = Files.readAllBytes(directory.resolve("store.json"));
        Path blockedTemp = Files.createDirectory(directory.resolve("store.json.tmp"));

        assertThrows(UncheckedIOException.class, () -> storage.writeBatch(() -> {
            storage.put("existing", "after");
            storage.put("created", "new");
            return null;
        }));
        assertEquals(Set.of("existing"), storage.keys());
        assertEquals("before", storage.get("existing").orElseThrow());
        assertArrayEquals(snapshot, Files.readAllBytes(directory.resolve("store.json")));

        Files.delete(blockedTemp);
        storage.writeBatch(() -> {
            storage.put("existing", "after");
            storage.put("created", "new");
            return null;
        });
        var reloaded = storage();
        reloaded.load();
        assertEquals("after", reloaded.get("existing").orElseThrow());
        assertEquals("new", reloaded.get("created").orElseThrow());
    }

    @Test
    void failedStandaloneMutationsAlsoPreserveMemoryAndSnapshot() throws Exception {
        var storage = storage();
        storage.put("existing", "before");
        byte[] snapshot = Files.readAllBytes(directory.resolve("store.json"));
        Files.createDirectory(directory.resolve("store.json.tmp"));

        assertThrows(UncheckedIOException.class, () -> storage.put("existing", "after"));
        assertThrows(UncheckedIOException.class, () -> storage.delete("existing"));
        assertThrows(UncheckedIOException.class, storage::clear);
        assertEquals(Set.of("existing"), storage.keys());
        assertEquals("before", storage.get("existing").orElseThrow());
        assertArrayEquals(snapshot, Files.readAllBytes(directory.resolve("store.json")));
    }

    @Test
    void readersCannotObserveUncommittedBatch() throws Exception {
        var storage = storage();
        storage.put("existing", "before");
        var changed = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var readerStarted = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var writer = executor.submit(() -> storage.writeBatch(() -> {
                storage.put("existing", "after");
                storage.put("created", "new");
                changed.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("reader did not release batch");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
                return null;
            }));
            try {
                assertTrue(changed.await(5, TimeUnit.SECONDS));
                var reader = executor.submit(() -> {
                    readerStarted.countDown();
                    return storage.scan(key -> true);
                });
                assertTrue(readerStarted.await(5, TimeUnit.SECONDS));
                assertThrows(TimeoutException.class, () -> reader.get(100, TimeUnit.MILLISECONDS));
                release.countDown();
                writer.get(5, TimeUnit.SECONDS);
                assertEquals(Set.of("after", "new"), Set.copyOf(reader.get(5, TimeUnit.SECONDS)));
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void emptyBatchDoesNotCreateSnapshot() {
        var storage = storage();
        assertEquals(List.of(), storage.writeBatch(() -> List.of()));
        assertFalse(Files.exists(directory.resolve("store.json")));
    }
}
