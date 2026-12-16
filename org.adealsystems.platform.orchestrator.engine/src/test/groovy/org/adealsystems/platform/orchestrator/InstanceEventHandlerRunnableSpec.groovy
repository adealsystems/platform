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

import org.adealsystems.platform.orchestrator.status.SessionProcessingState
import org.adealsystems.platform.orchestrator.status.State
import spock.lang.Specification
import spock.lang.Unroll

import java.time.LocalDateTime

class InstanceEventHandlerRunnableSpec extends Specification {
    @Unroll
    def 'a session state event is sent only when the persisted session changed: #changed'() {
        given:
        def instanceId = new InstanceId('0001-instance')
        def sessionId = new SessionId('SESSION-1')
        def session = new Session(instanceId, sessionId)
        def processingState = new SessionProcessingState(null)
        processingState.setState(State.RUNNING)
        session.setProcessingState(processingState)

        def event = new InternalEvent()
        event.setId('irrelevant')
        event.setType(InternalEventType.MESSAGE)
        event.setInstanceId(instanceId)
        event.setSessionId(sessionId)

        def rawEventSender = Mock(InternalEventSender)
        def eventReceiver = Stub(InternalEventReceiver) {
            receiveEvent() >>> [Optional.of(event), Optional.empty()]
        }
        def sessionRepository = Stub(SessionRepository) {
            retrieveSession(sessionId) >> Optional.of(session)
            updateSessionWithChange(_ as Session) >> new SessionRepository.SessionUpdateResult(session, changed)
        }
        def instanceEventHandler = Stub(InstanceEventHandler) {
            isRelevant(event) >> true
        }
        def timestampFactory = Stub(TimestampFactory) {
            createTimestamp() >> LocalDateTime.of(2026, 12, 16, 15, 0)
        }
        def subject = new InstanceEventHandlerRunnable(
            instanceId,
            rawEventSender,
            instanceEventHandler,
            sessionRepository,
            eventReceiver,
            timestampFactory,
            Stub(EventHistory)
        )

        when:
        subject.run()

        then:
        (changed ? 1 : 0) * rawEventSender.sendEvent({ it.id == 'SESSION_STATE' })

        where:
        changed << [false, true]
    }

    def 'an irrelevant event without timer or state transition does not update the session'() {
        given:
        def instanceId = new InstanceId('0001-instance')
        def sessionId = new SessionId('SESSION-1')
        def session = new Session(instanceId, sessionId)
        def processingState = new SessionProcessingState(null)
        processingState.setState(State.RUNNING)
        session.setProcessingState(processingState)

        def event = new InternalEvent()
        event.setId('irrelevant')
        event.setType(InternalEventType.MESSAGE)
        event.setInstanceId(instanceId)
        event.setSessionId(sessionId)

        def rawEventSender = Mock(InternalEventSender)
        def eventReceiver = Stub(InternalEventReceiver) {
            receiveEvent() >>> [Optional.of(event), Optional.empty()]
        }
        def sessionRepository = Mock(SessionRepository) {
            retrieveSession(sessionId) >> Optional.of(session)
        }
        def subject = new InstanceEventHandlerRunnable(
            instanceId,
            rawEventSender,
            Stub(InstanceEventHandler),
            sessionRepository,
            eventReceiver,
            Stub(TimestampFactory),
            Stub(EventHistory)
        )

        when:
        subject.run()

        then:
        0 * sessionRepository.updateSessionWithChange(_)
        0 * rawEventSender.sendEvent(_)
    }

    def 'timer cleanup is saved even when no active timer remains'() {
        given:
        def instanceId = new InstanceId('0001-instance')
        def sessionId = new SessionId('SESSION-1')
        def session = new Session(instanceId, sessionId)
        def processingState = new SessionProcessingState(null)
        processingState.setState(State.RUNNING)
        session.setProcessingState(processingState)
        session.addTimer('expired', LocalDateTime.now().minusHours(1))

        def event = new InternalEvent()
        event.setId('timer')
        event.setType(InternalEventType.TIMER)
        event.setInstanceId(instanceId)
        event.setSessionId(sessionId)

        def updatedSessions = []
        def sessionRepository = Stub(SessionRepository) {
            retrieveSession(sessionId) >> Optional.of(session)
            updateSessionWithChange(_ as Session) >> { Session updated ->
                updatedSessions.add(updated)
                new SessionRepository.SessionUpdateResult(updated, true)
            }
        }
        def eventReceiver = Stub(InternalEventReceiver) {
            receiveEvent() >>> [Optional.of(event), Optional.empty()]
        }
        def subject = new InstanceEventHandlerRunnable(
            instanceId,
            Stub(InternalEventSender),
            Stub(InstanceEventHandler),
            sessionRepository,
            eventReceiver,
            Stub(TimestampFactory),
            Stub(EventHistory)
        )

        when:
        subject.run()

        then:
        updatedSessions.size() == 1
        updatedSessions[0].getStateRegistry(Session.OUTDATED_TIMER_REGISTRY).contains('timer--expired')
    }
}
