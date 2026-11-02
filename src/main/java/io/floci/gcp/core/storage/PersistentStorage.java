package io.floci.gcp.core.storage;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.jboss.logging.Logger;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * JSON file-backed persistent storage.
 * Loads all data into memory on startup for fast reads.
 * Write-through on every put/delete, or once at the end of a write batch.
 * Uses atomic writes (temp file + rename) for safety.
 * Failed writes restore the previous key/value references and propagate the error.
 */
public class PersistentStorage<K, V> implements StorageBackend<K, V> {

    private static final Logger LOG = Logger.getLogger(PersistentStorage.class);

    private final ConcurrentHashMap<K, V> store = new ConcurrentHashMap<>();
    private final Path filePath;
    private final ObjectMapper objectMapper;
    private final TypeReference<Map<K, V>> typeReference;
    private boolean batching;
    private boolean batchDirty;

    public PersistentStorage(Path filePath, TypeReference<Map<K, V>> typeReference) {
        this.filePath = filePath;
        this.typeReference = typeReference;
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
        this.objectMapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        this.objectMapper.enable(SerializationFeature.INDENT_OUTPUT);
    }

    @Override
    public synchronized void put(K key, V value) {
        V previous = store.put(key, value);
        try {
            persistMutation();
        } catch (RuntimeException | Error e) {
            restore(key, previous);
            throw e;
        }
    }

    @Override
    public synchronized Optional<V> get(K key) {
        return Optional.ofNullable(store.get(key));
    }

    @Override
    public synchronized void delete(K key) {
        V previous = store.remove(key);
        try {
            persistMutation();
        } catch (RuntimeException | Error e) {
            restore(key, previous);
            throw e;
        }
    }

    @Override
    public synchronized <T> T writeBatch(Supplier<T> writes) {
        if (batching) {
            return writes.get();
        }
        Map<K, V> previous = new HashMap<>(store);
        batching = true;
        batchDirty = false;
        try {
            T result = writes.get();
            if (batchDirty) {
                persistToDisk();
            }
            return result;
        } catch (RuntimeException | Error e) {
            store.clear();
            store.putAll(previous);
            throw e;
        } finally {
            batching = false;
            batchDirty = false;
        }
    }

    @Override
    public synchronized List<V> scan(Predicate<K> keyFilter) {
        return store.entrySet().stream()
                .filter(e -> keyFilter.test(e.getKey()))
                .map(Map.Entry::getValue)
                .collect(Collectors.toCollection(ArrayList::new));
    }

    @Override
    public synchronized Set<K> keys() {
        return Set.copyOf(store.keySet());
    }

    @Override
    public synchronized void flush() {
        persistMutation();
    }

    @Override
    public synchronized void load() {
        if (!Files.exists(filePath)) {
            LOG.debugv("No persistent file found at {0}, starting with empty store", filePath);
            return;
        }
        try {
            Map<K, V> data = objectMapper.readValue(filePath.toFile(), typeReference);
            store.clear();
            store.putAll(data);
            LOG.infov("Loaded {0} entries from {1}", store.size(), filePath);
        } catch (IOException e) {
            // Starting empty here silently drops all persisted state for this store, which can leave
            // other services referencing resources that now appear missing. Quarantine the
            // unreadable file and log loudly so the data loss is detectable rather than
            // masquerading as an empty store.
            quarantineUnreadableFile(e);
        }
    }

    private void quarantineUnreadableFile(IOException cause) {
        Path quarantine = filePath.resolveSibling(filePath.getFileName() + ".corrupt");
        try {
            Files.move(filePath, quarantine, StandardCopyOption.REPLACE_EXISTING);
            LOG.errorv(cause, "Failed to load persisted data from {0}; moved the unreadable file to "
                    + "{1} and started with an empty store. This store's state was lost.",
                    filePath, quarantine);
        } catch (IOException moveError) {
            LOG.errorv(cause, "Failed to load persisted data from {0}; could not quarantine it ({1}). "
                    + "Starting with an empty store. This store's state was lost.",
                    filePath, moveError.getMessage());
        }
    }

    @Override
    public synchronized void clear() {
        writeBatch(() -> {
            store.clear();
            persistMutation();
            return null;
        });
    }

    private void restore(K key, V previous) {
        if (previous == null) {
            store.remove(key);
        } else {
            store.put(key, previous);
        }
    }

    private void persistMutation() {
        if (batching) {
            batchDirty = true;
        } else {
            persistToDisk();
        }
    }

    private synchronized void persistToDisk() {
        try {
            Files.createDirectories(filePath.getParent());
            Path tempFile = filePath.resolveSibling(filePath.getFileName() + ".tmp");
            objectMapper.writeValue(tempFile.toFile(), store);
            Files.move(tempFile, filePath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to persist data to " + filePath, e);
        }
    }
}
