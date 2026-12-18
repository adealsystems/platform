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

import spock.lang.Specification

class ChecksumGeneratorSpec extends Specification {
    def 'calculates the checksum of a serialized string'() {
        expect:
        ChecksumGenerator.getChecksum('alpha') == 'C0EF255578D0EA8CFA6D0C05E1C6695E'
    }

    def 'calculates the checksum of collection elements in iteration order'() {
        expect:
        ChecksumGenerator.getChecksum((Collection) elements) == expectedChecksum

        where:
        elements          | expectedChecksum
        ['alpha']         | 'C0EF255578D0EA8CFA6D0C05E1C6695E'
        ['alpha', 'beta'] | '506B64AC7F4B15F9C98777E077056524'
        ['beta', 'alpha'] | '001DFD3E70FC15A8E42BD44DB62F9701'
        []                | '27BA19805D52E788CE7EE21D6F82137C'
    }

    def 'wraps serialization failures'() {
        given:
        Object[] value = [new Object()] as Object[]

        when:
        ChecksumGenerator.getChecksum(value)

        then:
        IllegalArgumentException exception = thrown()
        exception.cause instanceof NotSerializableException
    }

    def 'converts each byte to two uppercase hex digits'() {
        expect:
        ChecksumGenerator.bytesToHex(bytes as byte[]) == expectedHex

        where:
        bytes                    | expectedHex
        []                       | ''
        [0x00]                   | '00'
        [0x00, 0x00]             | '0000'
        [0x00, 0x00, 0x0F, -1]   | '00000FFF'
        [0x12, 0x00, -128, 0x7F] | '1200807F'
    }
}
