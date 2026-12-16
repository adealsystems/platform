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

import java.time.LocalDateTime;
import java.util.Map;
import java.util.function.Consumer;

public interface SessionRepository extends SessionResolver {
    Session createSession(SessionId id);
    Session createSession(SessionId sessionId, LocalDateTime createdOn, Map<String, String> config);
    Session retrieveOrCreateSession(SessionId id);
    Session updateSession(Session session);
    default SessionUpdateResult updateSessionWithChange(Session session) {
        return new SessionUpdateResult(updateSession(session), true);
    }
    boolean deleteSession(SessionId id);
    Session modifySession(SessionId sessionId, Consumer<Session> modifier);

    record SessionUpdateResult(Session session, boolean changed) {}
}
