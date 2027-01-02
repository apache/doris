// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.qe;

import org.apache.doris.common.Config;
import org.apache.doris.mysql.BytesChannel;
import org.apache.doris.mysql.ProxyProtocolHandler;
import org.apache.doris.mysql.ProxyProtocolHandler.ProtocolType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;

public class ProxyProtocolHandlerTest {

    public static class TestChannel implements BytesChannel {
        private byte[] data;
        private int pos;
        private int testReadReturn = 1;
        private long firstByteDelayMs = 0;

        public TestChannel(byte[] data) {
            this.data = data;
            this.pos = 0;
        }

        public void setTestReadReturn(int testReadReturn) {
            this.testReadReturn = testReadReturn;
        }

        public void setFirstByteDelayMs(long firstByteDelayMs) {
            this.firstByteDelayMs = firstByteDelayMs;
        }

        @Override
        public int read(java.nio.ByteBuffer buffer) {
            int len = Math.min(buffer.remaining(), data.length - pos);
            if (len > 0) {
                buffer.put(data, pos, len);
                pos += len;
            }
            return len;
        }

        @Override
        public int testReadWithTimeout(ByteBuffer buffer, long timeoutMs) {
            if (firstByteDelayMs > timeoutMs) {
                // Same as MysqlChannel: 0 means that nothing arrived in time.
                return 0;
            }
            if (testReadReturn == 1) {
                return read(buffer);
            } else {
                return testReadReturn;
            }
        }
    }

    private TestChannel testChannel;

    @Test
    public void handleV1ProtocolWithValidData() throws IOException {
        byte[] data = "PROXY TCP4 192.168.0.1 192.168.0.2 12345 54321\r\n".getBytes();
        testChannel = new TestChannel(data);
        ProxyProtocolHandler.ProxyProtocolResult result = ProxyProtocolHandler.handle(testChannel);
        Assertions.assertNotNull(result);
        Assertions.assertEquals(ProtocolType.PROTOCOL_WITH_IP, result.pType);
        Assertions.assertEquals("192.168.0.1", result.sourceIP);
        Assertions.assertEquals(12345, result.sourcePort);
        Assertions.assertEquals("192.168.0.2", result.destIp);
        Assertions.assertEquals(54321, result.destPort);
    }

    @Test
    public void handleV1ProtocolWithUnknown() throws IOException {
        byte[] data = "PROXY UNKNOWN xxxxxxxxxxxxxxxxxx\r\n".getBytes();
        testChannel = new TestChannel(data);
        ProxyProtocolHandler.ProxyProtocolResult result = ProxyProtocolHandler.handle(testChannel);
        Assertions.assertNotNull(result);
        Assertions.assertEquals(ProtocolType.PROTOCOL_WITHOUT_IP, result.pType);
    }

    @Test
    public void handleV1ProtocolWithInvalidProtocol() throws IOException {
        Assertions.assertThrows(IOException.class, () -> {
            byte[] data = "PROXY TCP7 xxx\r\n".getBytes();
            testChannel = new TestChannel(data);
            ProxyProtocolHandler.handle(testChannel);
        });
    }

    @Test
    public void handleV1ProtocolWithInvalidData() throws IOException {
        Assertions.assertThrows(IOException.class, () -> {
            byte[] data = "INVALID DATA".getBytes();
            testChannel = new TestChannel(data);
            ProxyProtocolHandler.handle(testChannel);
        });
    }

    @Test
    public void handleV1ProtocolWithIncompleteData() throws IOException {
        Assertions.assertThrows(IOException.class, () -> {
            byte[] data = "PROXY TCP4 192.168.0.1 192.168.0.2 12345".getBytes();
            testChannel = new TestChannel(data);
            ProxyProtocolHandler.handle(testChannel);
        });
    }

    @Test
    public void handleV1ProtocolWithExtraData() throws IOException {
        Assertions.assertThrows(IOException.class, () -> {
            byte[] data = "PROXY TCP4 192.168.0.1 192.168.0.2 12345 54321 EXTRA DATA\r\n".getBytes();
            testChannel = new TestChannel(data);
            ProxyProtocolHandler.handle(testChannel);
        });
    }

    @Test
    public void handleV1ProtocolWithValidIPv6Data() throws IOException {
        byte[] data = "PROXY TCP6 2001:db8:0:1:1:1:1:1 2001:db8:0:1:1:1:1:2 12345 54321\r\n".getBytes();
        testChannel = new TestChannel(data);
        ProxyProtocolHandler.ProxyProtocolResult result = ProxyProtocolHandler.handle(testChannel);
        Assertions.assertNotNull(result);
        Assertions.assertEquals(ProtocolType.PROTOCOL_WITH_IP, result.pType);
        Assertions.assertEquals("2001:db8:0:1:1:1:1:1", result.sourceIP);
        Assertions.assertEquals(12345, result.sourcePort);
        Assertions.assertEquals("2001:db8:0:1:1:1:1:2", result.destIp);
        Assertions.assertEquals(54321, result.destPort);
    }

    @Test
    public void handleNotProxyProtocol() throws IOException {
        byte[] data = new byte[] {};
        testChannel = new TestChannel(data);
        testChannel.setTestReadReturn(0);
        ProxyProtocolHandler.ProxyProtocolResult result = ProxyProtocolHandler.handle(testChannel);
        Assertions.assertEquals(ProtocolType.NOT_PROXY_PROTOCOL, result.pType);
    }

    @Test
    public void handleV1ProtocolWithInvalidIPv6Data() throws IOException {
        Assertions.assertThrows(IOException.class, () -> {
            byte[] data = "PROXY TCP6 2001:db8:0:1:1:1:1:1 2001:db8:0:1:1:1:1:2 12345 EXTRA DATA\r\n".getBytes();
            testChannel = new TestChannel(data);
            ProxyProtocolHandler.handle(testChannel);
        });
    }

    @Test
    public void handleV1ProtocolWithIncompleteIPv6Data() throws IOException {
        Assertions.assertThrows(IOException.class, () -> {
            byte[] data = "PROXY TCP6 2001:db8:0:1:1:1:1:1 2001:db8:0:1:1:1:1:2 12345".getBytes();
            testChannel = new TestChannel(data);
            ProxyProtocolHandler.handle(testChannel);
        });
    }

    @Test
    public void handleV2Protocol() throws IOException {
        Assertions.assertThrows(IOException.class, () -> {
            byte[] data = new byte[] {0x0D, 0x0A, 0x0D, 0x0A, 0x00, 0x0D, 0x0A, 0x51, 0x55, 0x49, 0x54, 0x0A};
            testChannel = new TestChannel(data);
            ProxyProtocolHandler.handle(testChannel);
        });
    }

    @Test
    public void handleDelayedHeaderWithinConfiguredTimeout() throws IOException {
        int previousTimeout = Config.proxy_protocol_first_byte_timeout_ms;
        Config.proxy_protocol_first_byte_timeout_ms = 100;
        try {
            ProxyProtocolHandler.ProxyProtocolResult result = handleHeaderDelayedBy(50);
            Assertions.assertEquals(ProtocolType.PROTOCOL_WITH_IP, result.pType);
            Assertions.assertEquals("192.168.0.1", result.sourceIP);
            Assertions.assertEquals(12345, result.sourcePort);

            Assertions.assertEquals(ProtocolType.NOT_PROXY_PROTOCOL, handleHeaderDelayedBy(101).pType);
        } finally {
            Config.proxy_protocol_first_byte_timeout_ms = previousTimeout;
        }
    }

    @Test
    public void defaultTimeoutKeepsShortWaitForDirectClients() throws IOException {
        Assertions.assertEquals(ProtocolType.PROTOCOL_WITH_IP, handleHeaderDelayedBy(10).pType);
        Assertions.assertEquals(ProtocolType.NOT_PROXY_PROTOCOL, handleHeaderDelayedBy(11).pType);
    }

    private ProxyProtocolHandler.ProxyProtocolResult handleHeaderDelayedBy(long delayMs) throws IOException {
        testChannel = new TestChannel("PROXY TCP4 192.168.0.1 192.168.0.2 12345 54321\r\n".getBytes());
        testChannel.setFirstByteDelayMs(delayMs);
        return ProxyProtocolHandler.handle(testChannel);
    }
}
