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

package org.adealsystems.platform.sqlcollector

import org.adealsystems.platform.io.Drain
import org.adealsystems.platform.io.DrainFactory
import spock.lang.Specification
import spock.lang.Timeout

import javax.sql.DataSource
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class SqlCollectorSpec extends Specification {
    @Timeout(10)
    def 'more completed queries than incoming queue slots do not become failures'() {
        given:
        AtomicInteger executed = new AtomicInteger()
        SqlQuery<Integer, Integer> query = Stub(SqlQuery) {
            getMaxExecutionTime() >> -1L
            getMaxRetries() >> 1
            perform(_, _, _, _, _) >> { executed.incrementAndGet(); 0L }
        }
        SqlCollector<Integer, Integer> collector = collector(query, 4)
        collector.workerThreadCount = 4

        when:
        collector.execute(1..1_001, 1, false)

        then:
        executed.get() == 1_001
    }

    @Timeout(10)
    def 'more failures than incoming queue slots are reported without blocking workers'() {
        given:
        SqlQuery<Integer, Integer> query = Stub(SqlQuery) {
            getMaxExecutionTime() >> -1L
            getMaxRetries() >> 1
            perform(_, _, _, _, _) >> { throw new IllegalStateException('query failed') }
        }
        SqlCollector<Integer, Integer> collector = collector(query, 4)
        collector.workerThreadCount = 4

        when:
        collector.execute(1..12, 1, false)

        then:
        SqlCollectorException failure = thrown()
        failure.suppressed.length == 12
    }

    @Timeout(10)
    def 'a query already running is not submitted a second time'() {
        given:
        CountDownLatch started = new CountDownLatch(1)
        CountDownLatch release = new CountDownLatch(1)
        AtomicInteger executed = new AtomicInteger()
        SqlQuery<Integer, Integer> query = Stub(SqlQuery) {
            getMaxExecutionTime() >> -1L
            getMaxRetries() >> 1
            perform(_, _, _, _, _) >> {
                executed.incrementAndGet()
                started.countDown()
                assert release.await(5, TimeUnit.SECONDS)
                0L
            }
        }
        SqlCollector<Integer, Integer> collector = collector(query, 1)
        collector.workerThreadCount = 1
        Iterable<Integer> queries = { ->
            new Iterator<Integer>() {
                int index

                boolean hasNext() {
                    if (index == 2) {
                        release.countDown()
                    }
                    index < 2
                }

                Integer next() {
                    if (index++ == 1) {
                        assert started.await(5, TimeUnit.SECONDS)
                    }
                    1
                }
            }
        } as Iterable<Integer>

        when:
        collector.execute(queries, 1, false)

        then:
        executed.get() == 1
    }

    private SqlCollector<Integer, Integer> collector(SqlQuery<Integer, Integer> query, int queueSize) {
        DataSource dataSource = Stub(DataSource)
        DrainFactory<Integer, Integer> drains = { Integer ignored -> Stub(Drain) } as DrainFactory<Integer, Integer>
        new SqlCollector<>(dataSource, new DefaultSqlClientFactory(), query, drains, null, null, queueSize)
    }
}
