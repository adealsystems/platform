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

package org.adealsystems.platform.orchestrator

import org.adealsystems.platform.orchestrator.session.SessionAddStepOperation
import org.adealsystems.platform.orchestrator.status.EventProcessingStep
import org.adealsystems.platform.orchestrator.status.SessionProcessingState
import spock.lang.Specification
import spock.lang.TempDir

class SessionStepsJournalSpec extends Specification {
    @TempDir
    File directory

    def 'disabled journal keeps merge operations and overview state'() {
        given:
        def instanceId = new InstanceId('0001-instance-id')
        def sessionId = new SessionId('SESSION-ID-1')
        def repository = new SynchronizedFileBasedSessionRepository(instanceId, directory)
        def session = repository.createSession(sessionId)
        session.setProcessingState(new SessionProcessingState(null))
        session.setStateValue(Session.DISABLE_STEPS_JOURNAL, 'true')
        repository.updateSession(session)

        def first = repository.retrieveSession(sessionId).get()
        def concurrent = repository.retrieveSession(sessionId).get()

        when:
        first.addProcessingStep(step('first'))
        repository.updateSession(first)

        then:
        def afterFirst = repository.retrieveSession(sessionId).get()
        afterFirst.processingState.steps.empty
        afterFirst.isInWaitingState()
        afterFirst.sessionUpdates.updates.count { it instanceof SessionAddStepOperation } == 1

        when:
        concurrent.addProcessingStep(step('second'))
        repository.updateSession(concurrent)

        then:
        def merged = repository.retrieveSession(sessionId).get()
        merged.processingState.steps.empty
        !merged.isInWaitingState()
        merged.sessionUpdates.updates.count { it instanceof SessionAddStepOperation } == 2
    }

    def 'enabled journal retains steps and old sessions retain overview behavior'() {
        given:
        def session = new Session(new InstanceId('0001-instance-id'), new SessionId('SESSION-ID-1'))
        session.setProcessingState(new SessionProcessingState(null))

        expect:
        session.isInWaitingState()

        when:
        session.addProcessingStep(step('first'))

        then:
        session.processingState.steps.size() == 1
        session.isInWaitingState()

        when:
        session.addProcessingStep(step('second'))

        then:
        session.processingState.steps.size() == 2
        !session.isInWaitingState()
    }

    def 'overview falls back to steps in sessions created before the attribute existed'() {
        given:
        def session = new Session(new InstanceId('0001-instance-id'), new SessionId('SESSION-ID-1'))
        def processingState = new SessionProcessingState(null)
        session.setProcessingState(processingState)
        session.processingState.addStep(step('first'))

        expect:
        session.state == null
        session.isInWaitingState()

        when:
        session.processingState.addStep(step('second'))

        then:
        !session.isInWaitingState()
    }

    private static EventProcessingStep step(String id) {
        def event = new InternalEvent()
        event.id = id
        event.type = InternalEventType.MESSAGE
        return EventProcessingStep.success(event)
    }
}
