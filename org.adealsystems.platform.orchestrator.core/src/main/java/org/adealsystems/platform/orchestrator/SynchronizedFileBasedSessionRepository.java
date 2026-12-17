/*
 * Copyright 2020-2026 ADEAL Systems GmbH
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.adealsystems.platform.orchestrator;

import org.adealsystems.platform.orchestrator.session.SessionUpdateOperation;
import org.adealsystems.platform.orchestrator.session.SessionUpdateOperationModule;
import org.adealsystems.platform.orchestrator.status.mapping.SessionProcessingStateModule;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.json.JsonMapper;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class SynchronizedFileBasedSessionRepository implements SessionRepository, LockAware {
    private static final Logger LOGGER = LoggerFactory.getLogger(SynchronizedFileBasedSessionRepository.class);

    private static final DateTimeFormatter DATE_FORMATTER
        = DateTimeFormatter.ofPattern("yyyyMMdd", Locale.ROOT);
    private static final DateTimeFormatter TIMESTAMP_FORMATTER
        = DateTimeFormatter.ofPattern("yyyyMMddHHmmss", Locale.ROOT);
    private static final DateTimeFormatter SESSION_UPDATE_FORMATTER
        = DateTimeFormatter.ofPattern("HH:mm:ss.SSS", Locale.ROOT);

    private static final JsonMapper JSON_MAPPER =
        JsonMapper.builder()
            .enable(SerializationFeature.INDENT_OUTPUT)
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
            .addModule(new SessionProcessingStateModule())
            .addModule(new SessionUpdateOperationModule())
            .build();

    private static final Pattern FILE_PATTERN
        = Pattern.compile("(?<timestamp>[0-9]{14}_)?(?<id>" + SessionId.PATTERN_STRING + ")\\.json");

    private final ConcurrentMap<String, ReentrantLock> lockMap = new ConcurrentHashMap<>();
    private final InstanceId instanceId;
    private final File baseDirectory;
    private final SessionTimerRegistry sessionTimerRegistry;

    public SynchronizedFileBasedSessionRepository(InstanceId instanceId, File baseDirectory) {
        this(instanceId, baseDirectory, new SessionTimerRegistry());
    }

    public SynchronizedFileBasedSessionRepository(
        InstanceId instanceId,
        File baseDirectory,
        SessionTimerRegistry sessionTimerRegistry
    ) {
        Objects.requireNonNull(instanceId, "instanceId must not be null!");
        Objects.requireNonNull(baseDirectory, "baseDirectory must not be null!");
        this.sessionTimerRegistry = Objects.requireNonNull(sessionTimerRegistry, "sessionTimerRegistry must not be null!");

        if (!baseDirectory.exists()) {
            throw new IllegalArgumentException("Missing mandatory baseDirectory: '" + baseDirectory + "'!");
        }
        if (!baseDirectory.isDirectory()) {
            throw new IllegalArgumentException("baseDirectory '" + baseDirectory + "' must be directory!");
        }

        this.instanceId = instanceId;
        this.baseDirectory = baseDirectory;
    }

    @Override
    public List<String> getActiveLockNames() {
        List<String> result = new ArrayList<>();
        for (Map.Entry<String, ReentrantLock> current : lockMap.entrySet()) {
            if (current.getValue().isLocked()) {
                result.add(current.getKey());
            }
        }
        return result;
    }

    @Override
    public Set<SessionId> retrieveSessionIds() {
        ReentrantLock lock = lockMap.computeIfAbsent("session-ids", id -> new ReentrantLock());
        if (lock.isLocked()) {
            LOGGER.debug("session-ids lock is already locked, waiting ...");
        }

        lock.lock();
        try {
            File[] allFiles = baseDirectory.listFiles();
            if (allFiles == null) {
                return Collections.emptySet();
            }

            return Arrays.stream(allFiles)
                .map(file -> {
                    Matcher matcher = FILE_PATTERN.matcher(file.getName());
                    if (!matcher.matches()) {
                        return null;
                    }
                    return new SessionId(matcher.group("id"));
                })
                .filter(Objects::nonNull)
                .collect(Collectors.toSet());
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Set<SessionId> retrieveSessionIds(LocalDate createdOn) {
        Objects.requireNonNull(createdOn, "createdOn must not be null!");

        ReentrantLock lock = lockMap.computeIfAbsent("session-ids", id -> new ReentrantLock());
        if (lock.isLocked()) {
            LOGGER.debug("session-ids lock is already locked, waiting ...");
        }

        lock.lock();
        try {
            File[] allFiles = baseDirectory.listFiles();
            if (allFiles == null) {
                return Collections.emptySet();
            }

            String relevantDate = DATE_FORMATTER.format(createdOn);
            return Arrays.stream(allFiles)
                .map(file -> {
                    Matcher matcher = FILE_PATTERN.matcher(file.getName());
                    if (!matcher.matches()) {
                        return null;
                    }

                    SessionId id = new SessionId(matcher.group("id"));

                    String ts = matcher.group("timestamp");
                    if (ts != null) {
                        return ts.startsWith(relevantDate) ? id : null;
                    }

                    // fallback
                    Optional<Session> session = retrieveSession(id);
                    if (session.isEmpty()) {
                        return null;
                    }
                    LocalDateTime sessionTimestamp = session.get().getCreationTimestamp();
                    if (sessionTimestamp == null) {
                        return null;
                    }
                    return createdOn.equals(sessionTimestamp.toLocalDate()) ? id : null;
                })
                .filter(Objects::nonNull)
                .collect(Collectors.toSet());
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Session createSession(SessionId sessionId) {
        Session session = new Session(instanceId, sessionId);
        return internalCreateSession(session);
    }

    @Override
    public Session createSession(SessionId sessionId, LocalDateTime createdOn, Map<String, String> config) {
        Session session = new Session(instanceId, sessionId, createdOn, config, new Session.SessionUpdates());
        return internalCreateSession(session);
    }

    private Session internalCreateSession(Session session) {
        SessionId sessionId = session.getId();

        File sessionFile = getSessionFile(sessionId);
        if (sessionFile.exists()) {
            throw new IllegalArgumentException("Session with id '" + sessionId + "' already exists!");
        }

        ReentrantLock lock = lockMap.computeIfAbsent(sessionId.getId(), id -> new ReentrantLock());
        if (lock.isLocked()) {
            LOGGER.debug("Session with id '{}' already locked, waiting (createSession) ...", sessionId);
        }

        lock.lock();
        LOGGER.debug("Locked '{}' (createSession)", sessionId);
        try {
            writeSession(sessionFile, session);
        } finally {
            lock.unlock();
            LOGGER.debug("Unlocked '{}' (createSession)", sessionId);
        }

        return session;
    }

    @Override
    public Optional<Session> retrieveSession(SessionId sessionId) {
        File sessionFile = findOrCreateSessionFile(sessionId);

        ReentrantLock lock = lockMap.computeIfAbsent(sessionId.getId(), id -> new ReentrantLock());
        if (lock.isLocked()) {
            LOGGER.debug("Session with id '{}' already locked, waiting (retrieveSession) ...", sessionId);
        }

        lock.lock();
        LOGGER.debug("Locked '{}' (retrieveSession)", sessionId);
        try {
            if (!sessionFile.exists()) {
                return Optional.empty();
            }

            return Optional.of(readSession(sessionFile));
        } finally {
            lock.unlock();
            LOGGER.debug("Unlocked '{}' (retrieveSession)", sessionId);
        }
    }

    @Override
    public Session retrieveOrCreateSession(SessionId sessionId) {
        ReentrantLock lock = lockMap.computeIfAbsent(sessionId.getId(), id -> new ReentrantLock());
        if (lock.isLocked()) {
            LOGGER.debug("Session with id '{}' already locked, waiting (retrieveOrCreateSession) ...", sessionId);
        }

        lock.lock();
        LOGGER.debug("Locked '{}' (retrieveOrCreateSession)", sessionId);
        try {
            return internalRetrieveOrCreateSession(sessionId);
        } finally {
            lock.unlock();
            LOGGER.debug("Unlocked '{}' (retrieveOrCreateSession)", sessionId);
        }
    }

    private Session internalRetrieveOrCreateSession(SessionId sessionId) {
        File sessionFile = findOrCreateSessionFile(sessionId);
        if (sessionFile.exists()) {
            return readSession(sessionFile);
        }

        LOGGER.debug("Creating new session for {} with id '{}'", instanceId, sessionId);
        Session session = new Session(instanceId, sessionId);
        writeSession(sessionFile, session);
        return session;
    }

    @Override
    public Session updateSession(Session session) {
        return updateSessionInternal(session, false).session();
    }

    @Override
    public SessionUpdateResult updateSessionWithChange(Session session) {
        return updateSessionInternal(session, true);
    }

    private SessionUpdateResult updateSessionInternal(Session session, boolean detectChange) {
        Objects.requireNonNull(session, "session must not be null!");

        SessionId sessionId = session.getId();
        ReentrantLock lock = lockMap.computeIfAbsent(sessionId.getId(), id -> new ReentrantLock());
        if (lock.isLocked()) {
            LOGGER.debug("Session with id '{}' already locked, waiting (updateSession) ...", sessionId);
        }

        lock.lock();
        LOGGER.debug("Locked '{}' (updateSession)", sessionId);
        try {
            Session currentActiveSession = retrieveSession(sessionId).orElseThrow(IllegalStateException::new);

            String updateVersionChecksum = session.buildChecksum();
            String currentChecksum = currentActiveSession.buildChecksum();
            if (!updateVersionChecksum.equals(currentChecksum)) {
                LOGGER.info(
                    "Detected a concurrent session modification on update between {} and {}",
                    updateVersionChecksum,
                    currentChecksum
                );
                session = internalMergeActiveSession(session, currentActiveSession);
                LOGGER.debug("Merged session '{}' (updateSession):\n{}", sessionId, session);
            }

            boolean changed = detectChange && !session.equals(currentActiveSession);
            internalUpdateSession(session);
            return new SessionUpdateResult(session, changed);
        } finally {
            lock.unlock();
            LOGGER.debug("Unlocked '{}' (updateSession)", sessionId);
        }
    }

    private void internalUpdateSession(Session session) {
        if (!instanceId.equals(session.getInstanceId())) {
            throw new IllegalArgumentException("InstanceId does not match '" + instanceId + "'!");
        }

        if (LOGGER.isDebugEnabled()) {
            // log the update caller
            String caller = findCaller();
            StringBuilder historyBuilder = new StringBuilder(
                session.getStateValue(Session.UPDATE_HISTORY).orElse("")
            );
            if (!historyBuilder.isEmpty()) {
                historyBuilder.append(", ");
            }
            historyBuilder.append(caller);
            session.setStateValue(Session.UPDATE_HISTORY, historyBuilder.toString());
            LOGGER.debug("Added caller: {}", caller);
        }

        SessionId id = session.getId();
        File sessionFile = findOrCreateSessionFile(id);
        if (!sessionFile.exists()) {
            throw new IllegalArgumentException("Session '" + id + "' does not exist!");
        }

        boolean hasTimers = session.hasTimers();
        if (hasTimers) {
            sessionTimerRegistry.register(id);
        }
        writeSession(sessionFile, session);
        if (!hasTimers) {
            sessionTimerRegistry.unregister(id);
        }
    }

    @Override
    public boolean deleteSession(SessionId sessionId) {
        File sessionFile = findOrCreateSessionFile(sessionId);

        ReentrantLock lock = lockMap.computeIfAbsent(sessionId.getId(), id -> new ReentrantLock());
        if (lock.isLocked()) {
            LOGGER.debug("Session with id '{}' already locked, waiting (deleteSession) ...", sessionId);
        }

        lock.lock();
        LOGGER.debug("Locked '{}' (deleteSession)", sessionId);
        try {
            boolean deleted = sessionFile.delete();
            if (deleted) {
                sessionTimerRegistry.unregister(sessionId);
            }
            return deleted;
        } finally {
            lock.unlock();
            LOGGER.debug("Unlocked '{}' (deleteSession)", sessionId);
        }
    }

    @Override
    public Session modifySession(SessionId sessionId, Consumer<Session> modifier) {
        Session session = internalRetrieveOrCreateSession(sessionId);

        modifier.accept(session);

        ReentrantLock lock = lockMap.computeIfAbsent(sessionId.getId(), id -> new ReentrantLock());
        if (lock.isLocked()) {
            LOGGER.debug("Session with id '{}' already locked, waiting (modifySession) ...", sessionId);
        }

        lock.lock();
        LOGGER.debug("Locked '{}' (modifySession)", sessionId);
        try {
            Session currentActiveSession = internalRetrieveOrCreateSession(sessionId);

            String updateVersionChecksum = session.buildChecksum();
            if (!updateVersionChecksum.equals(currentActiveSession.buildChecksum())) {
                LOGGER.info(
                    "Detected a concurrent session modification for {} between {} and {}",
                    sessionId,
                    updateVersionChecksum,
                    currentActiveSession.buildChecksum()
                );
                session = internalMergeActiveSession(session, currentActiveSession);
                LOGGER.debug("Merged session '{}' (modifySession):\n{}", sessionId, session);
            }

            internalUpdateSession(session);
        } finally {
            lock.unlock();
            LOGGER.debug("Unlocked '{}' (modifySession)", sessionId);
        }

        return session;
    }

    protected Session internalMergeActiveSession(Session session, Session currentActiveSession) {
        LOGGER.debug("""
                Concurrent session modification details:
                - stored: {}
                - modified: {}""",
            currentActiveSession,
            session
        );

        Session.SessionUpdates updates = session.getSessionUpdates();
        Session.SessionUpdates baseUpdates = currentActiveSession.getSessionUpdates();
        LOGGER.debug(
            "Found {} updates for the new and {} - for the base session, searching for differences",
            updates,
            baseUpdates
        );

        Session merged = Session.copyOf(session);
        Session.SessionUpdates mergedUpdates = applyMissingUpdates(merged, baseUpdates, updates);

        // set full updates sequence to the session
        merged.setSessionUpdates(mergedUpdates);

        return merged;
    }

    private Session.SessionUpdates applyMissingUpdates(
        Session session,
        Session.SessionUpdates baseUpdates,
        Session.SessionUpdates newUpdates
    ) {
        List<SessionUpdateOperation> result = new ArrayList<>(session.getSessionUpdates().getUpdates());
        List<SessionUpdateOperation> baseUpdateOperations = baseUpdates.getUpdates();
        List<SessionUpdateOperation> newUpdateOperations = newUpdates.getUpdates();

        Set<SessionUpdateOperation> existingOperations = new HashSet<>(result);
        Set<SessionUpdateOperation> mergedOperations = new HashSet<>();
        for (SessionUpdateOperation op : baseUpdateOperations) {
            if (!existingOperations.contains(op)) {
                mergedOperations.add(op);
            }
        }
        for (SessionUpdateOperation op : newUpdateOperations) {
            if (!existingOperations.contains(op)) {
                mergedOperations.add(op);
            }
        }

        List<SessionUpdateOperation> sortedMergedOperations = new ArrayList<>(mergedOperations);
        sortedMergedOperations.sort(new TimestampAwareComparator());

        // apply merged updates
        for (SessionUpdateOperation op : sortedMergedOperations) {
            op.apply(session);
        }

        result.addAll(sortedMergedOperations);

        // build merged session update structure
        Session.SessionUpdates resultUpdates = new Session.SessionUpdates();
        resultUpdates.setUpdates(result);
        return resultUpdates;
    }

    File getSessionFile(SessionId id) {
        Objects.requireNonNull(id, "id must not be null!");
        LocalDateTime now = LocalDateTime.now(ZoneId.systemDefault());
        String timestamp = TIMESTAMP_FORMATTER.format(now);
        return new File(baseDirectory, timestamp + '_' + id.getId() + ".json");
    }

    File findSessionFile(SessionId id) {
        Objects.requireNonNull(id, "id must not be null!");
        String fileSuffix = id.getId() + ".json";

        File[] matchingFiles = baseDirectory.listFiles((dir, name) -> name.endsWith(fileSuffix));
        if (matchingFiles == null || matchingFiles.length == 0) {
            return null;
        }
        if (matchingFiles.length > 1) {
            LOGGER.warn("Multiple matching files found for session id '{}'", id);
        }

        return matchingFiles[0];
    }

    File findOrCreateSessionFile(SessionId id) {
        File file = findSessionFile(id);
        if (file == null) {
            file = getSessionFile(id);
        }
        return file;
    }

    private Session readSession(File sessionFile) {
        try {
            Session session = JSON_MAPPER.readValue(sessionFile, Session.class);
            if (instanceId.equals(session.getInstanceId())) {
                LOGGER.debug("Returning original loaded session for {}: {}", instanceId, session);
                return session;
            }

            session = new Session(
                instanceId,
                session.getId(),
                session.getCreationTimestamp(),
                session.getInstanceConfiguration(),
                session.getProcessingState(),
                session.getState(),
                session.getSessionUpdates()
            );
            LOGGER.warn("Correcting InstanceId of {} to {}: {}", session.getId(), instanceId, session);
            return session;
        } catch (JacksonException ex) {
            throw new IllegalStateException("Unable to read session file '" + sessionFile + "'!", ex);
        }
    }

    private void writeSession(File sessionFile, Session session) {
        Path sessionPath = sessionFile.toPath();
        Path tempPath = null;
        try {
            tempPath = Files.createTempFile(sessionPath.getParent(), sessionFile.getName() + '.', ".tmp");
            JSON_MAPPER.writeValue(tempPath.toFile(), session);
            Files.move(
                tempPath,
                sessionPath,
                StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING
            );
        } catch (IOException ex) {
            throw new IllegalStateException("Unable to write session file '" + sessionFile + "'!", ex);
        } finally {
            if (tempPath != null) {
                try {
                    Files.deleteIfExists(tempPath);
                } catch (IOException ex) {
                    LOGGER.warn("Unable to delete temporary session file '{}'!", tempPath, ex);
                }
            }
        }
    }

    static String findCaller() {
        StackTraceElement[] stackTrace = Thread.currentThread().getStackTrace();
        final Class<?> clazz = SynchronizedFileBasedSessionRepository.class;
        String me = clazz.getName();
        String myPackage = clazz.getPackage().getName();
        String threadName = Thread.currentThread().getName();
        String timestamp = SESSION_UPDATE_FORMATTER.format(LocalDateTime.now(ZoneId.systemDefault()));
        for (int i = 0; i < stackTrace.length; i++) {
            if (i == 0) {
                continue;
            }
            StackTraceElement element = stackTrace[i];

            if (element.getClassName().equals(me)) {
                continue;
            }


            String value = element.toString();
            if (value.contains(myPackage)) {
                value = value.replace(myPackage, "");
            }
            return "[" + threadName + "] " + timestamp + ": " + value;
        }
        return "";
    }
}
