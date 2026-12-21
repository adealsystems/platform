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

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import org.adealsystems.platform.orchestrator.session.SessionAddStepOperation;
import org.adealsystems.platform.orchestrator.session.SessionExtendRegistryOperation;
import org.adealsystems.platform.orchestrator.session.SessionSetProgressMaxValueOperation;
import org.adealsystems.platform.orchestrator.session.SessionTimestamp;
import org.adealsystems.platform.orchestrator.session.SessionUpdateFailedProgressOperation;
import org.adealsystems.platform.orchestrator.session.SessionUpdateMessageOperation;
import org.adealsystems.platform.orchestrator.session.SessionUpdateOperation;
import org.adealsystems.platform.orchestrator.session.SessionUpdateProcessingStateOperation;
import org.adealsystems.platform.orchestrator.session.SessionUpdateProgressOperation;
import org.adealsystems.platform.orchestrator.session.SessionUpdateStateOperation;
import org.adealsystems.platform.orchestrator.session.SessionUpdateStateValueOperation;
import org.adealsystems.platform.orchestrator.session.SessionUpdateTimestampOperation;
import org.adealsystems.platform.orchestrator.status.EventProcessingStep;
import org.adealsystems.platform.orchestrator.status.ProcessingStep;
import org.adealsystems.platform.orchestrator.status.SessionProcessingState;
import org.adealsystems.platform.orchestrator.status.State;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.beans.ConstructorProperties;
import java.io.Serial;
import java.io.Serializable;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

@JsonInclude(JsonInclude.Include.NON_NULL)
public final class Session implements Serializable {
    @Serial
    private static final long serialVersionUID = -4977538740085095596L;

    private static final Logger LOGGER = LoggerFactory.getLogger(Session.class);

    private static final DateTimeFormatter TS_FORMATTER =
        DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss.SSS", Locale.ROOT);

    public static final String FLAG_ERROR_OCCURRED = "ERROR_OCCURRED";
    public static final String FLAG_SESSION_FINISHED = "SESSION_FINISHED";
    public static final String FLAG_SESSION_CANCELLED = "SESSION_CANCELLED";

    public static final String REG_DEPENDENCIES = "dependencies";
    public static final String REGISTRY_PREFIX_EXPECTED_VALUES_OF = "expected-values-of--";

    public static final String COMMANDS_IN_PROGRESS = "commands-in-progress";
    public static final String PROCESSED_COMMANDS = "processed-commands";
    public static final String FAILED_COMMANDS = "failed-commands";
    public static final String COMMAND_IN_PROGRESS_PREFIX = "command:";
    public static final String LOCKED_EVENTS = "locked-events";
    public static final String UPDATE_HISTORY = "update-history";
    public static final String DISABLE_STEPS_JOURNAL = "disable-steps-journal";
    private static final String WAITING_INDICATOR = "waiting-indicator";
    private static final String ONE_WAITING_STEP = "one-waiting-step";
    private static final String NOT_WAITING = "not-waiting";

    public static final String EXPECTED_TIMER_PREFIX = "expected-timer--";
    public static final String TRIGGERED_TIMER = "triggered-timer";
    public static final String OUTDATED_TIMER_REGISTRY = "outdated-timer";
    private static final String TIMER_PREFIX = "timer--";
    private static final DateTimeFormatter TIMER_FORMATTER =
        DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm", Locale.ROOT);

    private static final JsonMapper JSON_MAPPER = JsonMapper.builder()
        .changeDefaultPropertyInclusion(inclusion ->
            inclusion
                .withValueInclusion(JsonInclude.Include.NON_NULL)
                .withContentInclusion(JsonInclude.Include.NON_EMPTY)
        )
        .build();

    private final InstanceId instanceId;
    private final SessionId id;
    private final LocalDateTime creationTimestamp;
    private final Map<String, String> instanceConfiguration;
    private SessionProcessingState processingState;
    private Map<String, String> state;
    private SessionUpdates sessionUpdates;

    public static Session copyOf(Session session) {
        return new Session(
            session.getInstanceId(),
            session.getId(),
            session.getCreationTimestamp(),
            session.getInstanceConfiguration(),
            SessionProcessingState.copyOf(session.getProcessingState()),
            session.getState(),
            SessionUpdates.copyOf(session.getSessionUpdates())
        );
    }

    public Session(InstanceId instanceId, SessionId id) {
        this(instanceId, id, LocalDateTime.now(ZoneId.systemDefault()), Collections.emptyMap(), new SessionUpdates());
    }

    @ConstructorProperties({"instanceId", "id", "creationTimestamp", "instanceConfiguration", "updates"})
    public Session(
        InstanceId instanceId,
        SessionId id,
        LocalDateTime creationTimestamp,
        Map<String, String> instanceConfiguration,
        SessionUpdates sessionUpdates
    ) {
        Objects.requireNonNull(instanceConfiguration, "instanceConfiguration must be not null!");

        this.instanceId = Objects.requireNonNull(instanceId, "instanceId must be not null!");
        this.id = Objects.requireNonNull(id, "id must be not null!");
        this.instanceConfiguration = Map.copyOf(instanceConfiguration);
        this.creationTimestamp = creationTimestamp;
        this.sessionUpdates = sessionUpdates == null ? new SessionUpdates() : sessionUpdates;
    }

    public Session(
        InstanceId instanceId,
        SessionId id,
        LocalDateTime creationTimestamp,
        Map<String, String> instanceConfiguration,
        SessionProcessingState processingState,
        Map<String, String> state,
        SessionUpdates sessionUpdates
    ) {
        this.instanceId = instanceId;
        this.id = id;
        this.creationTimestamp = creationTimestamp;
        this.instanceConfiguration = instanceConfiguration;
        this.processingState = processingState;
        this.state = state == null ? null : new HashMap<>(state);
        this.sessionUpdates = sessionUpdates;
    }

    @Deprecated
    public static void updateProcessingState(Session session, Consumer<SessionProcessingState> consumer) {
        try {
            SessionProcessingState processingState = session.getProcessingState();
            if (processingState == null) {
                LOGGER.warn("Missing initialized SessionProcessingState in session {}!", session);
                return;
            }

            consumer.accept(processingState);

            updateGlobalFields(session, processingState);
            session.updateProcessingState(processingState);
        } catch (Exception ex) {
            LOGGER.error("Error updating session processing state in {}!", session, ex);
        }
    }

    @Deprecated
    public static void updateProcessingState(
        Session session,
        InternalEvent event,
        BiConsumer<SessionProcessingState, InternalEvent> consumer
    ) {
        try {
            SessionProcessingState processingState = session.getProcessingState();
            if (processingState == null) {
                LOGGER.warn("Missing initialized SessionProcessingState in session {}!", session);
                return;
            }

            consumer.accept(processingState, event);

            updateGlobalFields(session, processingState);
            session.updateProcessingState(processingState);
        } catch (Exception ex) {
            LOGGER.error("Error updating session processing state in {}!", session, ex);
        }
    }

    public static void startProgress(Session session, int progressMaxValue) {
        try {
            SessionProcessingState processingState = session.getProcessingState();
            if (processingState == null) {
                LOGGER.warn("Missing initialized SessionProcessingState in session {}!", session);
                return;
            }

            processingState.setProgressMaxValue(progressMaxValue);
            updateGlobalFields(session, processingState);
            session.setProcessingState(processingState);

            session.sessionUpdates.addUpdate(
                new SessionSetProgressMaxValueOperation(progressMaxValue)
            );
        } catch (Exception ex) {
            LOGGER.error("Error starting session progress in {}!", session, ex);
        }
    }

    public static void updateProgress(Session session, boolean success) {
        try {
            SessionProcessingState processingState = session.getProcessingState();
            if (processingState == null) {
                LOGGER.warn("Missing initialized SessionProcessingState in session {}!", session);
                return;
            }

            processingState.setProgressCurrentStep(processingState.getProgressCurrentStep() + 1);

            session.sessionUpdates.addUpdate(
                new SessionUpdateProgressOperation()
            );

            if (!success) {
                processingState.setProgressFailedSteps(processingState.getProgressFailedSteps() + 1);

                session.sessionUpdates.addUpdate(
                    new SessionUpdateFailedProgressOperation()
                );
            }

            updateGlobalFields(session, processingState);
            session.setProcessingState(processingState);
        } catch (Exception ex) {
            LOGGER.error("Error updating session progress in {}!", session, ex);
        }
    }

    private static void updateGlobalFields(Session session, SessionProcessingState state) {
        state.setLastUpdated(LocalDateTime.now(ZoneId.systemDefault()));
        state.getFlags().put(FLAG_ERROR_OCCURRED, session.hasFailedFlag());
        state.getFlags().put(FLAG_SESSION_CANCELLED, session.hasCancelledFlag());
        state.getFlags().put(FLAG_SESSION_FINISHED, session.hasFinishedFlag());
        state.setStateAttributes(session.getState());
    }

    public String buildChecksum() {
        String instance = instanceId == null ? "none" : instanceId.getId();
        String session = id == null ? "none" : id.getId();
        String creationTS = creationTimestamp == null ? "none" : TS_FORMATTER.format(creationTimestamp);
        return instance
            + '-' + session
            + "-created:" + creationTS
            + "-conf:" + ChecksumGenerator.getChecksum((Serializable) instanceConfiguration)
            + "-processing:" + ChecksumGenerator.getChecksum(processingState)
            + "-state:" + ChecksumGenerator.getChecksum((Serializable) state);
    }

    public SessionUpdates getSessionUpdates() {
        return sessionUpdates;
    }

    public void setSessionUpdates(SessionUpdates sessionUpdates) {
        this.sessionUpdates = sessionUpdates;
    }

    public InstanceId getInstanceId() {
        return instanceId;
    }

    public SessionId getId() {
        return id;
    }

    public LocalDateTime getCreationTimestamp() {
        return creationTimestamp;
    }

    public Map<String, String> getInstanceConfiguration() {
        return instanceConfiguration;
    }

    public Map<String, String> getState() {
        return state;
    }

    public void setState(Map<String, String> state) {
        if (state == null) {
            this.state = null;
        } else {
            this.state = new HashMap<>(state);
        }
    }

    public SessionProcessingState getProcessingState() {
        return processingState;
    }

    public void addProcessingStep(EventProcessingStep step) {
        if (this.processingState == null) {
            throw new IllegalStateException("Session is not started yet!");
        }

        applyProcessingStep(step);
        sessionUpdates.addUpdate(
            new SessionAddStepOperation(step)
        );

        setLastUpdatedTimestamp();
    }

    public void applyProcessingStep(EventProcessingStep step) {
        Objects.requireNonNull(step, "step must not be null!");
        if (processingState == null) {
            throw new IllegalStateException("Session is not started yet!");
        }

        String indicator = state == null ? null : state.get(WAITING_INDICATOR);
        if (indicator == null) {
            indicator = deriveWaitingIndicator();
        }
        if (indicator == null) {
            if (isWaitingStep(step)) {
                indicator = ONE_WAITING_STEP;
            }
            else {
                indicator = NOT_WAITING;
            }
        }
        else {
            indicator = NOT_WAITING;
        }
        if (state == null) {
            state = new HashMap<>();
        }
        state.put(WAITING_INDICATOR, indicator);

        if (!getStateFlag(DISABLE_STEPS_JOURNAL)) {
            processingState.addStep(step);
        }
    }

    private String deriveWaitingIndicator() {
        List<ProcessingStep> steps = processingState.getSteps();
        if (steps == null || steps.isEmpty()) {
            return null;
        }

        return steps.size() == 1 && isWaitingStep(steps.get(0)) ? ONE_WAITING_STEP : NOT_WAITING;
    }

    private static boolean isWaitingStep(ProcessingStep step) {
        InternalEvent event = step.getEvent();
        return event != null
            && (event.getType() == InternalEventType.MESSAGE || event.getType() == InternalEventType.SESSION);
    }

    @JsonIgnore
    public boolean isInWaitingState() {
        String overview = state == null ? null : state.get(WAITING_INDICATOR);
        if (overview == null) {
            overview = deriveWaitingIndicator();
        }
        return overview == null || ONE_WAITING_STEP.equals(overview);
    }

    public void updateMessage(String message) {
        if (this.processingState == null) {
            throw new IllegalStateException("Session is not started yet!");
        }

        String current = processingState.getMessage();
        boolean changed = current == null || !current.equals(message);
        if (changed) {
            processingState.setMessage(message);
            sessionUpdates.addUpdate(
                new SessionUpdateMessageOperation(message)
            );

            setLastUpdatedTimestamp();
        }
    }

    public void updateState(State state) {
        if (processingState == null) {
            throw new IllegalStateException("Session is not started yet!");
        }

        State current = processingState.getState();
        boolean changed = current == null || current != state;
        if (changed) {
            processingState.setState(state);
            sessionUpdates.addUpdate(
                new SessionUpdateStateOperation(state)
            );

            setLastUpdatedTimestamp();
        }
    }

    private void setLastUpdatedTimestamp() {
        if (processingState != null) {
            processingState.setLastUpdated(LocalDateTime.now(ZoneId.systemDefault()));
        }
    }

    public void updateTimestamp(SessionTimestamp type, LocalDateTime timestamp) {
        if (processingState == null) {
            throw new IllegalStateException("Session is not started yet!");
        }

        switch (type) {
            case STARTED:
                processingState.setStarted(timestamp);
                break;
            case UPDATED:
                processingState.setLastUpdated(timestamp);
                break;
            case TERMINATED:
                processingState.setTerminated(timestamp);
                break;
        }
        sessionUpdates.addUpdate(
            new SessionUpdateTimestampOperation(type, timestamp)
        );

        setLastUpdatedTimestamp();
    }

    public void updateProcessingState(SessionProcessingState state) {
        boolean changed = this.processingState == null || !this.processingState.equals(state);

        if (changed) {
            this.processingState = state;
            sessionUpdates.addUpdate(
                new SessionUpdateProcessingStateOperation(state)
            );

            setLastUpdatedTimestamp();
        }
    }

    public void setProcessingState(SessionProcessingState processingState) {
        if (processingState == null) {
            this.processingState = null;
        } else {
            this.processingState = processingState.clone();
        }
    }

    public Optional<String> getStateValue(String key) {
        if (state == null) {
            LOGGER.debug("No session state available in session {}!", id);
            return Optional.empty();
        }

        Objects.requireNonNull(key, "key must not be null!");

        String value = state.get(key);
        LOGGER.debug("Returning state value for key '{}' from session {}: {}", key, id, value);
        return Optional.ofNullable(value);
    }

    public void setStateValue(String key, String value) {
        Objects.requireNonNull(key, "key must not be null!");
        if (state == null) {
            if (value == null) {
                return;
            }
            state = new HashMap<>();
        }

        boolean changed;
        if (value == null) {
            changed = state.remove(key) != null;
        } else {
            changed = !value.equals(state.put(key, value));
        }

        if (changed) {
            sessionUpdates.addUpdate(
                new SessionUpdateStateValueOperation(key, value)
            );

            setLastUpdatedTimestamp();
        }
    }

    public <T> T getStateMandatoryBean(String key, Class<T> beanClass) {
        T bean = getStateBean(key, beanClass);
        if (bean == null) {
            throw new IllegalArgumentException("No state bean found for key '" + key + "'!");
        }

        return bean;
    }

    public <T> T getStateBean(String key, Class<T> beanClass) {
        Optional<String> value = getStateValue(key);
        if (value.isEmpty()) {
            return null;
        }

        try {
            return JSON_MAPPER.readValue(value.get(), beanClass);
        } catch (JacksonException ex) {
            throw new IllegalArgumentException("Error deserializing bean " + beanClass, ex);
        }
    }

    public <T> void setStateBean(String key, T bean) {
        Objects.requireNonNull(bean, "bean must not be null!");

        try {
            String value = JSON_MAPPER.writeValueAsString(bean);
            setStateValue(key, value);
        } catch (JacksonException ex) {
            throw new IllegalArgumentException("Error serializing bean " + bean, ex);
        }
    }

    public Set<String> getStateRegistry(String key) {
        Optional<String> oRegistry = getStateValue(key);
        if (oRegistry.isEmpty()) {
            return new HashSet<>();
        }

        String value = oRegistry.get();
        if (checkTrimEmpty(value)) {
            return new HashSet<>();
        }

        return new HashSet<>(Arrays.asList(value.split(",")));
    }

    private boolean checkTrimEmpty(String str) {
        for (int i = 0; i < str.length(); i++) {
            if (!Character.isWhitespace(str.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    public void setStateRegistry(String key, Set<String> registry, Set<String> expectedRegistry) {
        setStateRegistry(key, registry);
        if (expectedRegistry != null && !expectedRegistry.isEmpty()) {
            setExpectedStateRegistry(key, expectedRegistry);
        }
    }

    public void setStateRegistry(String key, Set<String> registry) {
        if (registry == null) {
            setStateValue(key, null);
            return;
        }

        setStateValue(key, serializeStateRegistry(registry));
    }

    private String serializeStateRegistry(Set<String> registry) {
        StringBuilder builder = new StringBuilder();
        for (String entry : registry) {
            if (!builder.isEmpty()) {
                builder.append(',');
            }
            builder.append(entry);
        }
        return builder.toString();
    }

    public void setExpectedStateRegistry(String key, Set<String> expectedValues) {
        setStateRegistry(REGISTRY_PREFIX_EXPECTED_VALUES_OF + key, expectedValues);
    }

    public Set<String> extendStateRegistry(String key, String value) {
        Set<String> registry = getStateRegistry(key);
        registry.add(value);
        if (state == null) {
            state = new HashMap<>();
        }
        String registryValue = serializeStateRegistry(registry);
        boolean changed = !Objects.equals(state.put(key, registryValue), registryValue);

        String requiredValuesKey = REGISTRY_PREFIX_EXPECTED_VALUES_OF + key;
        if (state.containsKey(requiredValuesKey)) {
            Set<String> expectedValues = getStateRegistry(requiredValuesKey);
            expectedValues.remove(value);
            String expectedValue = serializeStateRegistry(expectedValues);
            changed |= !Objects.equals(state.put(requiredValuesKey, expectedValue), expectedValue);
        }

        if (changed) {
            sessionUpdates.addUpdate(new SessionExtendRegistryOperation(key, value));
            setLastUpdatedTimestamp();
        }

        return registry;
    }

    public Set<String> getExpectedStateRegistry(String key) {
        if (state == null) {
            LOGGER.debug("No session state available in session {}!", id);
            return Collections.emptySet();
        }

        String expectedKey = REGISTRY_PREFIX_EXPECTED_VALUES_OF + key;
        if (!state.containsKey(expectedKey)) {
            return Collections.emptySet();
        }

        return getStateRegistry(expectedKey);

    }

    public boolean isRegistryComplete(String key) {
        if (state == null) {
            LOGGER.debug("No session state available in session {}!", id);
            return false;
        }

        String expectedKey = REGISTRY_PREFIX_EXPECTED_VALUES_OF + key;
        if (!state.containsKey(expectedKey)) {
            return false;
        }

        return getStateRegistry(expectedKey).isEmpty();
    }

    public Set<String> reduceStateRegistry(String key, String value) {
        Set<String> registry = getStateRegistry(key);
        if (registry.remove(value)) {
            setStateRegistry(key, registry);
        }

        return registry;
    }

    public void addTimer(String key, LocalDateTime endTime) {
        setStateValue(TIMER_PREFIX + key, TIMER_FORMATTER.format(endTime));
    }

    public void removeTimer(String key) {
        setStateValue(TIMER_PREFIX + key, null);
    }

    @JsonIgnore
    public boolean hasTimers() {
        return state != null && state.keySet().stream().anyMatch(key -> key.startsWith(TIMER_PREFIX));
    }

    @JsonIgnore
    public Map<String, LocalDateTime> getActiveTimers() {
        Map<String, LocalDateTime> timers = new HashMap<>();

        LocalDateTime now = LocalDateTime.now(ZoneId.systemDefault())
            .withNano(0)
            .withSecond(0)
            .minusMinutes(2);

        Set<String> outdatedTimers = new HashSet<>();
        if (state != null) {
            for (Map.Entry<String, String> entry : state.entrySet()) {
                String key = entry.getKey();
                if (!key.startsWith(TIMER_PREFIX)) {
                    continue;
                }

                String value = entry.getValue();
                try {
                    LocalDateTime timer = LocalDateTime.parse(value, TIMER_FORMATTER);
                    if (now.isAfter(timer)) {
                        outdatedTimers.add(key);
                        continue;
                    }

                    timers.put(key.substring(TIMER_PREFIX.length()), timer);
                } catch (DateTimeParseException ex) {
                    LOGGER.warn("Unable to parse timer '{}'", key, ex);
                }
            }
        }

        // cleanup outdated timers
        if (!outdatedTimers.isEmpty()) {
            for (String outdated : outdatedTimers) {
                setStateValue(outdated, null);
                extendStateRegistry(OUTDATED_TIMER_REGISTRY, outdated);
            }
        }

        return timers;
    }

    // region dependencies

    @JsonIgnore
    public void setExpectedDependencies(String... dependencies) {
        Objects.requireNonNull(dependencies, "dependencies must not be null!");
        setStateRegistry(REG_DEPENDENCIES, Collections.emptySet(), new HashSet<>(Set.of(dependencies)));
    }

    @JsonIgnore
    public void setExpectedDependencies(Set<String> dependencies) {
        Objects.requireNonNull(dependencies, "dependencies must not be null!");
        setStateRegistry(REG_DEPENDENCIES, Collections.emptySet(), new HashSet<>(dependencies));
    }

    public void registerDependency(String dependency) {
        Objects.requireNonNull(dependency, "dependency must not be null!");
        extendStateRegistry(REG_DEPENDENCIES, dependency);
    }

    @JsonIgnore
    public Optional<Set<String>> getMissingDependencies() {
        Set<String> dependencies = getStateRegistry(REG_DEPENDENCIES);
        if (dependencies.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(dependencies);
    }

    // endregion

    public void setCommandExecutionId(String commandId) {
        setStateRegistry(COMMANDS_IN_PROGRESS, new HashSet<>(Collections.singleton(commandId)));
    }

    public void setCommandExecutionId(String commandId, String messageRegistry) {
        setStateRegistry(COMMANDS_IN_PROGRESS, new HashSet<>(Collections.singleton(commandId)));

        extendStateRegistry(messageRegistry, commandId);
    }

    public void addCommandExecutionId(String commandId) {
        extendStateRegistry(COMMANDS_IN_PROGRESS, commandId);
    }

    public void addCommandExecutionId(String commandId, String messageRegistry) {
        extendStateRegistry(COMMANDS_IN_PROGRESS, commandId);

        extendStateRegistry(messageRegistry, commandId);
    }

    public void addLabeledCommandExecutionId(String commandId, String label) {
        extendStateRegistry(COMMANDS_IN_PROGRESS, commandId);

        setStateValue(COMMAND_IN_PROGRESS_PREFIX + commandId, label);
    }

    public String findLabeledCommandExecutionId(InternalEvent event, String label) {
        LOGGER.debug("Searching for session attribute with command label '{}' in event {}", label, event);

        if (state == null) {
            LOGGER.debug("No session state available in session {}!", id);
            return null;
        }

        for (Map.Entry<String, String> entry : state.entrySet()) {
            String value = entry.getValue();
            if (label.equals(value)) {
                String key = entry.getKey();
                return key.substring(COMMAND_IN_PROGRESS_PREFIX.length());
            }
        }

        return null;
    }

    public void completeCommandExecution(String commandId) {
        if (!getStateRegistry(COMMANDS_IN_PROGRESS).contains(commandId)) {
            LOGGER.debug("Not a relevant command-id '{}'", commandId);
            return;
        }

        reduceStateRegistry(COMMANDS_IN_PROGRESS, commandId);
    }

    public void completeLabeledCommandExecution(InternalEvent event, String label) {
        String commandId = findLabeledCommandExecutionId(event, label);
        if (!getStateRegistry(COMMANDS_IN_PROGRESS).contains(commandId)) {
            LOGGER.debug("Not a relevant command-id '{}'", commandId);
            return;
        }

        reduceStateRegistry(COMMANDS_IN_PROGRESS, commandId);
    }

    public void lockEvent(String eventId) {
        Objects.requireNonNull(eventId, "eventId must not be null!");
        extendStateRegistry(LOCKED_EVENTS, eventId);
    }

    public boolean isEventLocked(String eventId) {
        Objects.requireNonNull(eventId, "eventId must not be null!");
        return getStateRegistry(LOCKED_EVENTS).contains(eventId);
    }

    public boolean getStateFlag(String key) {
        Optional<String> oValue = getStateValue(key);
        return oValue.filter(Boolean::parseBoolean).isPresent();
    }

    public void setStateFlag(String key, boolean flag) {
        setStateValue(key, String.valueOf(flag));
    }

    public boolean hasFailedFlag() {
        return getStateFlag(FLAG_ERROR_OCCURRED);
    }

    public void setFailedFlag() {
        setStateFlag(FLAG_ERROR_OCCURRED, true);
    }

    public void resetFailedFlag() {
        setStateFlag(FLAG_ERROR_OCCURRED, false);
    }

    public boolean hasFinishedFlag() {
        return getStateFlag(FLAG_SESSION_FINISHED);
    }

    public void setFinishedFlag() {
        setStateFlag(FLAG_SESSION_FINISHED, true);
    }

    public void resetFinishedFlag() {
        setStateFlag(FLAG_SESSION_FINISHED, false);
    }

    public boolean hasCancelledFlag() {
        return Boolean.parseBoolean(getStateValue(FLAG_SESSION_CANCELLED).orElse("false"));
    }

    public void setCancelledFlag() {
        setStateFlag(FLAG_SESSION_CANCELLED, true);
    }

    @JsonIgnore
    public boolean isSuccessful() {
        return !(hasCancelledFlag() || hasFailedFlag());
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o instanceof Session session) {
            return Objects.equals(instanceId, session.instanceId)
                && Objects.equals(id, session.id)
                && Objects.equals(instanceConfiguration, session.instanceConfiguration)
                && Objects.equals(state, session.state)
                && Objects.equals(processingState, session.processingState);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return Objects.hash(instanceId, id, instanceConfiguration, state, processingState);
    }

    @Override
    public String toString() {
        return "Session{" +
            "instanceId=" + instanceId +
            ", id=" + id +
            ", creationTimestamp=" + creationTimestamp +
            ", instanceConfiguration=" + instanceConfiguration +
            ", state=" + state +
            ", processingState=" + processingState +
            '}';
    }

    public String toShortString() {
        return "Session " + instanceId + " (" + id + ')';
    }

    public static class SessionUpdates implements Serializable {
        @Serial
        private static final long serialVersionUID = 388199570473620237L;

        private List<SessionUpdateOperation> updates = new ArrayList<>();

        public static SessionUpdates copyOf(SessionUpdates updates) {
            SessionUpdates copy = new SessionUpdates();
            copy.updates = new ArrayList<>(updates.updates);
            return copy;
        }

        void addUpdate(SessionUpdateOperation update) {
            updates.add(update);
        }

        public List<SessionUpdateOperation> getUpdates() {
            return updates;
        }

        public void setUpdates(List<SessionUpdateOperation> updates) {
            this.updates = updates;
        }

        @Override
        public boolean equals(Object o) {
            if (o == null || getClass() != o.getClass()) return false;
            SessionUpdates that = (SessionUpdates) o;
            return Objects.equals(updates, that.updates);
        }

        @Override
        public int hashCode() {
            return Objects.hashCode(updates);
        }

        @Override
        public String toString() {
            return "SessionUpdates{" +
                "updates=" + updates +
                '}';
        }
    }
}
