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

package org.apache.doris.qe.protocol;

import org.apache.doris.common.io.FastByteArrayOutputStream;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnsafeByteOperations;
import org.apache.thrift.TBase;
import org.apache.thrift.TConfiguration;
import org.apache.thrift.TException;
import org.apache.thrift.protocol.TProtocol;
import org.apache.thrift.protocol.TProtocolFactory;
import org.apache.thrift.transport.TIOStreamTransport;
import org.apache.thrift.transport.TTransportException;

import java.io.ByteArrayOutputStream;

/**
 * Copy from TSerializer and support change the initial byte array capacity
 */
public class TFastSerializer {

    /**
     * This is the byte array that data is actually serialized into
     */
    // private final NoResizeByteOutputStream baos;
    private final ByteArrayOutputStream baos;

    /**
     * This transport wraps that byte array
     */
    private final TIOStreamTransport transport;

    /**
     * Internal protocol used for serializing objects.
     */
    private TProtocol protocol;

    /**
     * Create a new TSerializer. It will use the TProtocol specified by the
     * factory that is passed in.
     *
     * @param initCapacity init capacity to the write buffer
     * @param protocolFactory Factory to create a protocol
     * @throws TTransportException if there an error initializing the underlying transport.
     */
    public TFastSerializer(int initCapacity, TProtocolFactory protocolFactory) throws TTransportException {
        this(initCapacity, protocolFactory, Integer.MAX_VALUE);
    }

    public TFastSerializer(int initCapacity, TProtocolFactory protocolFactory, int maximumBytes)
            throws TTransportException {
        // Plain fragments retain the existing stream and avoid a new check on every protocol write.
        baos = maximumBytes == Integer.MAX_VALUE ? new ByteArrayOutputStream(initCapacity)
                : new BoundedOutputStream(initCapacity, maximumBytes);
        transport = new TIOStreamTransport(new TConfiguration(), baos);
        protocol = protocolFactory.getProtocol(transport);
    }

    private static final class BoundedOutputStream extends ByteArrayOutputStream {
        private final int maximumBytes;

        private BoundedOutputStream(int initialCapacity, int maximumBytes) {
            super(Math.min(initialCapacity, maximumBytes));
            this.maximumBytes = maximumBytes;
        }

        private void checkSize(int additional) {
            // Shared keys still repeat on the wire. Check before ByteArrayOutputStream grows or copies
            // so eager row-group fan-out cannot turn a small retained map into a multi-GB fragment.
            if (additional > maximumBytes - count) {
                throw new IllegalArgumentException("File encryption [FRAGMENT_TOO_LARGE]: "
                        + "fragment exceeds the supported serialization budget; enable batch planning "
                        + "where available or narrow the scan");
            }
        }

        @Override
        public void write(int value) {
            checkSize(1);
            super.write(value);
        }

        @Override
        public void write(byte[] value, int offset, int length) {
            checkSize(length);
            super.write(value, offset, length);
        }
    }

    /**
     * Serialize the Thrift object into a byte array. The process is simple,
     * just clear the byte array output, write the object into it, and grab the
     * raw bytes.
     *
     * @param base The object to serialize
     * @return Serialized object in byte[] format
     * @throws TException if an error is encountered during serialization.
     */
    public ByteString serialize(TBase base) throws TException {
        baos.reset();
        base.write(protocol);
        return UnsafeByteOperations.unsafeWrap(baos.toByteArray());
    }

    /**
     * Serialize the Thrift object into a Java string, using the default JVM
     * charset encoding.
     *
     * @param base The object to serialize
     * @return Serialized object as a String
     * @throws TException if an error is encountered during serialization.
     */
    public String toString(TBase base) throws TException {
        return new String(serialize(base).toByteArray());
    }

    // A request owns its buffer. Never reuse the backing array after publishing the ByteString.
    public static ByteString serializeOnce(TBase<?, ?> base, int capacity, TProtocolFactory factory)
            throws TException {
        FastByteArrayOutputStream buffer = new FastByteArrayOutputStream(capacity);
        TIOStreamTransport stream = new TIOStreamTransport(new TConfiguration(), buffer);
        base.write(factory.getProtocol(stream));
        return UnsafeByteOperations.unsafeWrap(buffer.getByteArray(), 0, buffer.getSize());
    }
}
