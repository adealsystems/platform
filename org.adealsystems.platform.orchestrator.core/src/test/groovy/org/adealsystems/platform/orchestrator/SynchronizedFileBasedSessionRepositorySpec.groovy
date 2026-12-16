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

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import org.adealsystems.platform.orchestrator.session.SessionExtendRegistryOperation
import org.adealsystems.platform.orchestrator.status.FileProcessingStep
import org.adealsystems.platform.orchestrator.status.SessionProcessingState
import org.adealsystems.platform.orchestrator.status.State
import org.slf4j.LoggerFactory
import spock.lang.Shared
import spock.lang.Specification
import spock.lang.Subject
import spock.lang.TempDir

import java.time.LocalDateTime

class SynchronizedFileBasedSessionRepositorySpec extends Specification {
    @TempDir
    File baseDirectory

    @Shared
    def instanceId =
        new InstanceId('0001-instance-id')

    @Shared
    def sessionId =
        new SessionId('SESSION-ID-1')

    @Subject
    def subject =
        new SynchronizedFileBasedSessionRepository(instanceId, baseDirectory)


    @Shared
    ListAppender<ILoggingEvent> listAppender

    def 'setupSpec'() {
        def logger = (Logger) LoggerFactory.getLogger(SynchronizedFileBasedSessionRepository)
        listAppender = new ListAppender<>()
        listAppender.start()
        logger.addAppender(listAppender)
        logger.setLevel(Level.DEBUG)
    }

    def 'cleanup'() {
        listAppender.list.clear()
    }

    def 'retrieveSessionIds() and createSession() are working as expected'() {
        when:
        def allIds = subject.retrieveSessionIds()

        then:
        allIds == [] as Set

        when:
        def session = subject.createSession(sessionId)

        then:
        session != null
        session.id == sessionId
        session.instanceConfiguration == [:]
        session.state == null

        when:
        allIds = subject.retrieveSessionIds()

        then:
        allIds == [sessionId] as Set
    }

    def 'retrieveSession() and updateSession() are working as expected'() {
        given:
        def instanceConfiguration = [
            'aaa': 'xxx',
            'bbb': 'yyy'
        ]
        def sessionState = [
            'ccc': 'zzz',
            'ddd': '000',
        ]
        def ts = LocalDateTime.of(2023, 3, 24, 0, 0, 0, 0)

        when:
        def sessionWithConfig = subject.createSession(sessionId, ts, instanceConfiguration)
        sessionWithConfig.setState(sessionState)
        subject.updateSession(sessionWithConfig)

        def otherSessionOptional = subject.retrieveSession(sessionId)

        then:
        otherSessionOptional.present

        when:
        def otherSession = otherSessionOptional.get()

        // update-history depends on logging level, checked below
        def updateHistory = otherSession.state.remove('update-history')

        then:
        otherSession.id == sessionId
        otherSession.instanceConfiguration == instanceConfiguration
        otherSession.state == sessionState

        when:
        def callerEvents =
            listAppender.list.stream()
                .filter { it.formattedMessage.startsWith("Added caller: ") }
                .toList()

        then:
        callerEvents.size() == 1

        when:
        def callerEvent = callerEvents.get(0)
        then:
        callerEvent.formattedMessage == "Added caller: " + updateHistory
    }

    def 'retrieveOrCreateSession() and deleteSession() are working as expected'() {
        when:
        subject.createSession(sessionId)
        def existingSession = subject.retrieveOrCreateSession(sessionId)

        then:
        existingSession.id == sessionId

        when:
        def deleted = subject.deleteSession(sessionId)

        then:
        deleted

        when:
        def oneMoreSession = subject.retrieveSession(sessionId)

        then:
        !oneMoreSession.present

        when:
        def freshSession = subject.retrieveOrCreateSession(sessionId)

        then:
        freshSession.id == sessionId
        freshSession.instanceConfiguration == [:]
        freshSession.state == null
    }

    def 'session updates are working as expected'() {
        given:
        def ts = LocalDateTime.of(2023, 3, 24, 0, 0, 0, 0)

        when:
        def session = subject.createSession(sessionId, ts, [:])
        session.setStateValue("a", "AAA")
        subject.updateSession(session)

        then:
        session != null
        session.id == sessionId
        session.instanceConfiguration == [:]
        session.state == ['a': 'AAA']
        session.sessionUpdates != null
        session.sessionUpdates.updates.size() == 1

        when:
        def sessionLoadedOptional = subject.retrieveSession(sessionId)

        then:
        sessionLoadedOptional.present

        when:
        def sessionLoaded = sessionLoadedOptional.get()

        // update-history depends on logging level, checked below
        def updateHistory = sessionLoaded.state.remove('update-history')

        then:
        sessionLoaded.state == session.state
        sessionLoaded == session

        when:
        def callerEvents =
            listAppender.list.stream()
                .filter { it.formattedMessage.startsWith("Added caller: ") }
                .toList()

        then:
        callerEvents.size() == 1

        when:
        def callerEvent = callerEvents.get(0)
        then:
        callerEvent.formattedMessage == "Added caller: " + updateHistory
    }

    def 'concurrent update modifications are working as expected'() {
        given:
        def instanceConfiguration = [
            'aaa': 'xxx',
            'bbb': 'yyy'
        ]
        def ts = LocalDateTime.of(2023, 3, 24, 0, 0, 0, 0)

        when:
        def session1 = subject.createSession(sessionId, ts, instanceConfiguration)
        def hash1 = session1.buildChecksum()

        and:
        def session2 = subject.retrieveSession(sessionId).get()
        def hash2 = session2.buildChecksum()

        then:
        session1 == session2

        when:
        session1.setStateFlag('flag-1', true)
        def session1_b = subject.updateSession(session1)
        def hash1_b = session1_b.buildChecksum()
        // flag-1: true

        then:
        hash1 != hash1_b

        when:
        session1_b.setStateValue('A', 'aaa')
        def session1_c = subject.updateSession(session1_b)
        def hash1_c = session1_c.buildChecksum()
        // flag-1: true
        // A: aaa

        then:
        hash1_b != hash1_c

        when:
        session2.setStateValue('X', 'xxx')
        def session2_b = subject.updateSession(session2)
        def hash2_b = session2_b.buildChecksum()
        // flag-1: true
        // A: aaa
        // X: xxx

        then:
        hash2 != hash2_b
        session2_b.state.get('flag-1') == 'true'
        session2_b.state.get('A') == 'aaa'
        session2_b.state.get('X') == 'xxx'
        session2_b.processingState == null
    }

    def 'updateSessionWithChange compares the persisted session after merging'() {
        given:
        def logger = (Logger) LoggerFactory.getLogger(SynchronizedFileBasedSessionRepository)
        logger.setLevel(Level.INFO)
        def session = subject.createSession(sessionId)

        when:
        def unchanged = subject.updateSessionWithChange(session)

        then:
        !unchanged.changed()

        when:
        session.setStateValue('local', 'first')
        def changed = subject.updateSessionWithChange(session)

        then:
        changed.changed()
        changed.session().getStateValue('local').orElse(null) == 'first'

        when:
        session.setProcessingState(new SessionProcessingState(null))
        subject.updateSession(session)
        session.updateState(State.RUNNING)
        def processingChanged = subject.updateSessionWithChange(session)

        then:
        processingChanged.changed()
        processingChanged.session().processingState.state == State.RUNNING

        when:
        def staleWithoutChanges = subject.retrieveSession(sessionId).get()
        def concurrentChange = subject.retrieveSession(sessionId).get()
        concurrentChange.setStateValue('concurrent', 'value')
        subject.updateSession(concurrentChange)
        def mergedWithoutChanges = subject.updateSessionWithChange(staleWithoutChanges)

        then:
        mergedWithoutChanges.session().state == concurrentChange.state
        mergedWithoutChanges.changed()
        mergedWithoutChanges.session().processingState.lastUpdated != concurrentChange.processingState.lastUpdated
        mergedWithoutChanges.session().getStateValue('concurrent').orElse(null) == 'value'

        when:
        def stale = subject.retrieveSession(sessionId).get()
        def current = subject.retrieveSession(sessionId).get()
        current.setStateValue('another', 'value')
        subject.updateSession(current)
        stale.setStateValue('local', 'second')
        def merged = subject.updateSessionWithChange(stale)

        then:
        merged.changed()
        merged.session().getStateValue('concurrent').orElse(null) == 'value'
        merged.session().getStateValue('another').orElse(null) == 'value'
        merged.session().getStateValue('local').orElse(null) == 'second'

        cleanup:
        logger.setLevel(Level.DEBUG)
    }

    def 'session writes keep the timer registry in sync'() {
        given:
        def registry = new SessionTimerRegistry()
        def repository = new SynchronizedFileBasedSessionRepository(instanceId, baseDirectory, registry)
        def session = repository.createSession(sessionId)
        registry.finishInitialization()

        expect:
        !registry.mayHaveTimers(sessionId)

        when:
        session.addTimer('gaps', LocalDateTime.now().plusMinutes(10))
        repository.updateSession(session)

        then:
        registry.mayHaveTimers(sessionId)

        when:
        repository.modifySession(sessionId, { it.removeTimer('gaps') })

        then:
        !registry.mayHaveTimers(sessionId)

        when:
        repository.modifySession(sessionId, { it.addTimer('retry', LocalDateTime.now().plusMinutes(10)) })

        then:
        registry.mayHaveTimers(sessionId)

        when:
        def stale = repository.retrieveSession(sessionId).get()
        def concurrent = repository.retrieveSession(sessionId).get()
        concurrent.removeTimer('retry')
        repository.updateSession(concurrent)
        stale.setStateValue('unrelated', 'value')
        repository.updateSession(stale)

        then:
        !registry.mayHaveTimers(sessionId)

        when:
        repository.modifySession(sessionId, { it.addTimer('retry', LocalDateTime.now().plusMinutes(10)) })
        repository.deleteSession(sessionId)

        then:
        !registry.mayHaveTimers(sessionId)
    }

    /*
- stored: 	Session{instanceId=0088-arms-package-optimization-schedule, id=01KABBQRX5T0RR3ABY0WFKQDA1, creationTimestamp=2025-11-18T12:31:27.274351003, instanceConfiguration={}, state={update-history=[raw-event-handler] 12:31:27.338: org.adealsystems.platform.orchestrator.InternalEventHandlerRunnable.startSession(InternalEventHandlerRunnable.java:884), [event-handler-0088-arms-package-optimization-schedule] 12:31:27.368: org.adealsystems.platform.orchestrator.InstanceEventHandlerRunnable.run(InstanceEventHandlerRunnable.java:148), __session_category=phase-1, __run_id=2025-11-18}, processingState=SessionProcessingState{runSpec=Run{type=ACTIVE, id='2025-11-18'}, configuration=null, state=RUNNING, message=null, 					steps=[], 																																									started=2025-11-18T12:31:27.299368488, terminated=null, lastUpdated=2025-11-18T12:31:27.368152591, progressMaxValue=4, progressCurrentStep=0, progressFailedSteps=0, flags={ERROR_OCCURRED=false, SESSION_FINISHED=false, SESSION_CANCELLED=false}, stateAttributes={}}}
- modified: Session{instanceId=0088-arms-package-optimization-schedule, id=01KABBQRX5T0RR3ABY0WFKQDA1, creationTimestamp=2025-11-18T12:31:27.274351003, instanceConfiguration={}, state={update-history=[raw-event-handler] 12:31:27.338: org.adealsystems.platform.orchestrator.InternalEventHandlerRunnable.startSession(InternalEventHandlerRunnable.java:884), [event-handler-0088-arms-package-optimization-schedule] 12:31:27.368: org.adealsystems.platform.orchestrator.InstanceEventHandlerRunnable.run(InstanceEventHandlerRunnable.java:148), __session_category=phase-1, __run_id=2025-11-18}, processingState=SessionProcessingState{runSpec=Run{type=ACTIVE, id='2025-11-18'}, configuration=null, state=RUNNING, message=Waiting for collector, 	steps=[FileProcessingStep{zone=INCOMING, metaName='arms_package_optimization_schedule'}], 																					started=2025-11-18T12:31:27.299368488, terminated=null, lastUpdated=2025-11-18T12:31:27.412461352, progressMaxValue=4, progressCurrentStep=1, progressFailedSteps=0, flags={ERROR_OCCURRED=false, SESSION_FINISHED=false, SESSION_CANCELLED=false}, stateAttributes={update-history=[raw-event-handler] 12:31:27.338: org.adealsystems.platform.orchestrator.InternalEventHandlerRunnable.startSession(InternalEventHandlerRunnable.java:884), [event-handler-0088-arms-package-optimization-schedule] 12:31:27.368: org.adealsystems.platform.orchestrator.InstanceEventHandlerRunnable.run(InstanceEventHandlerRunnable.java:148), __session_category=phase-1, __run_id=2025-11-18}}}
     */

    def 'concurrent update modifications (special case) are working as expected'() {
        given:
        def instanceId = new InstanceId('0088-arms-package-optimization-schedule')
        def sessionId = new SessionId('01KABBQRX5T0RR3ABY0WFKQDA1')
        SynchronizedFileBasedSessionRepository repo
            = new SynchronizedFileBasedSessionRepository(instanceId, baseDirectory)
        def ts = LocalDateTime.of(2025, 11, 18, 12, 31, 27, 0)
        def state = [:]
        state.put('update-history', '[raw-event-handler] 12:31:27.338: org.adealsystems.platform.orchestrator.InternalEventHandlerRunnable.startSession(InternalEventHandlerRunnable.java:884), [event-handler-0088-arms-package-optimization-schedule] 12:31:27.368: org.adealsystems.platform.orchestrator.InstanceEventHandlerRunnable.run(InstanceEventHandlerRunnable.java:148)')
        state.put('__session_category', 'phase-1')
        state.put('__run_id', '2025-11-18')
        def runSpec = new RunSpecification(RunType.ACTIVE, '2025-11-18')
        def unloadingPointFileProcessingStep = new FileProcessingStep(true, new InternalEvent(), null, 'INCOMING', 'arms_package_optimization_schedule')
        def processingState1 = new SessionProcessingState(runSpec, [:], State.RUNNING, null, null, null, null, 4, 0, 0, [:], [], [:])
        def processingState2 = new SessionProcessingState(runSpec, [:], State.RUNNING, 'Waiting for collector', null, null, null, 4, 0, 0, [:], [unloadingPointFileProcessingStep], [:])

        when:
        def session1 = repo.createSession(sessionId, ts, [:])
        session1.setStateValue('__session_category', 'phase-1')
        session1.setStateValue('__run_id', '2025-11-18')
        session1.updateProcessingState(processingState1)

        and:
        def session2 = Session.copyOf(session1)
        session2.updateMessage('Waiting for collector')
        session2.addProcessingStep(unloadingPointFileProcessingStep)

        and:
        def merged = repo.internalMergeActiveSession(session2, session1)

        then:
        merged == session2
    }

    def 'extending a registry records one operation and survives repository serialization'() {
        given:
        def session = subject.createSession(sessionId)
        session.setStateRegistry('jobs', ['first'] as Set, ['second'] as Set)
        def updatesBefore = session.sessionUpdates.updates.size()

        when:
        session.extendStateRegistry('jobs', 'second')

        then:
        session.getStateRegistry('jobs') == ['first', 'second'] as Set
        session.getExpectedStateRegistry('jobs').empty
        session.sessionUpdates.updates.size() == updatesBefore + 1
        session.sessionUpdates.updates.last() instanceof SessionExtendRegistryOperation

        when:
        session.extendStateRegistry('jobs', 'second')

        then:
        session.sessionUpdates.updates.size() == updatesBefore + 1

        when:
        subject.updateSession(session)
        def restored = subject.retrieveSession(sessionId).get()

        then:
        restored.sessionUpdates.updates.any {
            it instanceof SessionExtendRegistryOperation && it.key == 'jobs' && it.value == 'second'
        }
    }

    def 'merging registry extensions retains both additions and expected value removals'() {
        given:
        def base = new Session(instanceId, sessionId)
        base.setStateRegistry('jobs', [] as Set, ['first', 'second'] as Set)
        def first = Session.copyOf(base)
        def second = Session.copyOf(base)
        first.extendStateRegistry('jobs', 'first')
        second.extendStateRegistry('jobs', 'second')

        when:
        def merged = subject.internalMergeActiveSession(first, second)

        then:
        merged.getStateRegistry('jobs') == ['first', 'second'] as Set
        merged.getExpectedStateRegistry('jobs').empty
        merged.sessionUpdates.updates.count { it instanceof SessionExtendRegistryOperation } == 2
    }

    def 'findCaller works'() {
        when:
        def caller = caller()
        then:
        caller.contains(": .SynchronizedFileBasedSessionRepositorySpec.caller(")
    }

    private static String caller() {
        return SynchronizedFileBasedSessionRepository.findCaller()
    }
}
