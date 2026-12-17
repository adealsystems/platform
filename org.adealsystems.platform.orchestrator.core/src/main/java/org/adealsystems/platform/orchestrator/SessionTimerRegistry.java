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

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class SessionTimerRegistry {
    private final Set<SessionId> sessionsWithTimers = ConcurrentHashMap.newKeySet();
    private volatile boolean initialized;

    public void register(SessionId sessionId) {
        sessionsWithTimers.add(sessionId);
    }

    public void unregister(SessionId sessionId) {
        sessionsWithTimers.remove(sessionId);
    }

    public boolean mayHaveTimers(SessionId sessionId) {
        return !initialized || sessionsWithTimers.contains(sessionId);
    }

    public Snapshot snapshot() {
        return new Snapshot(initialized, Set.copyOf(sessionsWithTimers));
    }

    public void finishInitialization() {
        initialized = true;
    }

    public record Snapshot(boolean initialized, Set<SessionId> sessionIds) {}
}
