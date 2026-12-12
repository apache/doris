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

package org.apache.doris.mysql;

import org.apache.doris.common.ConnectionException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.Status;
import org.apache.doris.common.util.NetUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectProcessor;

import com.google.common.base.Preconditions;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jetbrains.annotations.NotNull;
import org.xnio.StreamConnection;
import org.xnio.channels.Channels;
import org.xnio.channels.StreamSinkChannel;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLPeerUnverifiedException;

/**
 * This class used to read/write MySQL logical packet.
 * MySQL protocol will split one logical packet more than 16MB to many packets.
 * http://dev.mysql.com/doc/internals/en/sending-more-than-16mbyte.html
 */
public class MysqlChannel implements BytesChannel {
    // logger for this class
    private static final Logger LOG = LogManager.getLogger(MysqlChannel.class);
    private static final long WRITE_CANCEL_CHECK_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    // max length which one MySQL physical can hold, if one logical packet is bigger than this,
    // one packet will split to many packets
    public static final int MAX_PHYSICAL_PACKET_LENGTH = 0xffffff;
    // MySQL packet header length
    protected static final int PACKET_HEADER_LEN = 4;
    // SSL packet header length
    protected static final int SSL_PACKET_HEADER_LEN = 5;
    // next sequence id to receive or send
    protected int sequenceId;
    // The sequence id the client expects next: sequenceId as of the last packet that reached the
    // wire (the command packet received, or the last packet flushed). sequenceId runs ahead of
    // it by the packets still in the send buffer; reset() rewinds to it when it drops them, so
    // the packets written after a reset are numbered the way the client expects them.
    protected int wireSequenceId;
    // channel connected with client
    private StreamConnection conn;
    // used to receive/send header, avoiding new this many time.
    protected ByteBuffer headerByteBuffer;
    protected ByteBuffer defaultBuffer;
    protected ByteBuffer sslHeaderByteBuffer;
    protected ByteBuffer tempBuffer;
    protected ByteBuffer remainingBuffer;
    protected ByteBuffer sendBuffer;

    protected ByteBuffer decryptAppData;
    protected ByteBuffer encryptNetData;

    // for log and show
    protected String remoteHostPortString;
    protected String remoteIp;
    protected boolean isSend;

    protected boolean isSslMode;
    protected boolean isSslHandshaking;
    private SSLEngine sslEngine;

    protected volatile MysqlSerializer serializer = MysqlSerializer.newInstance();

    // mysql flag CLIENT_DEPRECATE_EOF
    private boolean clientDeprecatedEOF;

    // mysql flag CLIENT_MULTI_STATEMENTS
    private boolean clientMultiStatements;

    private ConnectContext context;

    // Installed and cleared by the MySQL command thread; the supplier reads the executor's atomic state.
    private Supplier<Status> queryCancelReason = () -> null;
    // Command handlers can consume or wrap transport exceptions. An aborted stream must
    // remain terminal even if the peer becomes writable before the error response is sent.
    private ConnectionException writeFailure;

    public void setQueryCancelReason(Supplier<Status> queryCancelReason) {
        this.queryCancelReason = queryCancelReason;
    }

    public void clearQueryCancelReason() {
        queryCancelReason = () -> null;
    }

    protected MysqlChannel() {
        // For DummyMysqlChannel
    }

    public void setClientDeprecatedEOF() {
        clientDeprecatedEOF = true;
    }

    public boolean clientDeprecatedEOF() {
        return clientDeprecatedEOF;
    }

    public void setClientMultiStatements() {
        clientMultiStatements = true;
    }

    public boolean clientMultiStatements() {
        return clientMultiStatements;
    }

    public MysqlChannel(StreamConnection connection, ConnectContext context) {
        Preconditions.checkNotNull(connection);
        this.sequenceId = 0;
        this.isSend = false;
        this.remoteHostPortString = "";
        this.remoteIp = "";
        this.conn = connection;

        // if proxy protocol is enabled, the remote address will be got from proxy protocol header
        // and overwrite the original remote address.
        if (connection.getPeerAddress() instanceof InetSocketAddress) {
            InetSocketAddress address = (InetSocketAddress) connection.getPeerAddress();
            remoteHostPortString = NetUtils
                    .getHostPortInAccessibleFormat(address.getHostString(), address.getPort());
            remoteIp = address.getAddress().getHostAddress();
        } else {
            // Reach here, what's it?
            remoteHostPortString = connection.getPeerAddress().toString();
            remoteIp = connection.getPeerAddress().toString();
        }
        this.defaultBuffer = ByteBuffer.allocate(16 * 1024);
        this.headerByteBuffer = ByteBuffer.allocate(PACKET_HEADER_LEN);
        this.sendBuffer = ByteBuffer.allocate(2 * 1024 * 1024);
        this.context = context;
    }

    public void initSslBuffer() {
        // allocate buffer when needed.
        this.remainingBuffer = ByteBuffer.allocate(16 * 1024);
        this.remainingBuffer.flip();
        this.tempBuffer = ByteBuffer.allocate(16 * 1024);
        this.sslHeaderByteBuffer = ByteBuffer.allocate(SSL_PACKET_HEADER_LEN);
    }

    public void setSequenceId(int sequenceId) {
        this.sequenceId = sequenceId;
        this.wireSequenceId = sequenceId;
    }

    public String getRemoteIp() {
        return remoteIp;
    }

    public void setSslEngine(SSLEngine sslEngine) {
        this.sslEngine = sslEngine;
        decryptAppData = ByteBuffer.allocate(sslEngine.getSession().getApplicationBufferSize() * 2);
        encryptNetData = ByteBuffer.allocate(sslEngine.getSession().getPacketBufferSize() * 2);
    }

    public boolean isSslMode() {
        return isSslMode;
    }

    public void setSslMode(boolean sslMode) {
        isSslMode = sslMode;
        if (isSslMode) {
            // channel in ssl mode means handshake phase has finished.
            isSslHandshaking = false;
        }
    }

    public void setSslHandshaking(boolean sslHandshaking) {
        isSslHandshaking = sslHandshaking;
    }

    public X509Certificate getClientCertificate() {
        if (sslEngine == null) {
            return null;
        }
        try {
            Certificate[] peerCertificates = sslEngine.getSession().getPeerCertificates();
            if (peerCertificates == null || peerCertificates.length == 0) {
                return null;
            }
            return peerCertificates[0] instanceof X509Certificate ? (X509Certificate) peerCertificates[0] : null;
        } catch (SSLPeerUnverifiedException e) {
            return null;
        }
    }

    private int packetId() {
        byte[] header = headerByteBuffer.array();
        return header[3] & 0xFF;
    }

    private int packetLen(boolean isSslHeader) {
        if (isSslHeader) {
            byte[] header = sslHeaderByteBuffer.array();
            return (header[4] & 0xFF) | ((header[3] & 0XFF) << 8);
        } else {
            byte[] header = headerByteBuffer.array();
            return (header[0] & 0xFF) | ((header[1] & 0XFF) << 8) | ((header[2] & 0XFF) << 16);
        }
    }

    private void accSequenceId() {
        sequenceId++;
        if (sequenceId > 255) {
            sequenceId = 0;
        }
    }

    // Close channel
    public void close() {
        try {
            conn.close();
        } catch (IOException e) {
            LOG.warn("Close channel exception, ignore.");
        }
    }

    // all packet header is not encrypted, packet body is not sure.
    protected int readAll(ByteBuffer dstBuf, boolean isHeader) throws IOException {
        int readLen = 0;
        if (!dstBuf.hasRemaining()) {
            return 0;
        }
        try {
            while (dstBuf.remaining() != 0) {
                int timeout = context.getNetReadTimeout();
                int ret = Channels.readBlocking(conn.getSourceChannel(), dstBuf, timeout, TimeUnit.SECONDS);
                // A cancelled LOCAL INFILE upload still drains to its terminator. A full read timeout
                // without any bytes means the peer has stopped sending the file; abandon the packet.
                // Before authentication no pool timeout checker can close a silent connection.
                if (ret == 0 && (queryCancelReason.get() != null
                        || (timeout > 0 && context.getCurrentUserIdentity() == null))) {
                    return 0;
                }
                // return -1 when remote peer close the channel
                if (ret == -1) {
                    decryptData(dstBuf, isHeader);
                    return readLen;
                }
                readLen += ret;
            }
            decryptData(dstBuf, isHeader);
        } catch (IOException e) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("Read channel exception, ignore.", e);
            }
            return 0;
        }
        return readLen;
    }

    @Override
    public int read(ByteBuffer dstBuf) {
        int readLen = 0;
        try {
            while (dstBuf.remaining() != 0) {
                int timeout = context.getNetReadTimeout();
                int ret = Channels.readBlocking(conn.getSourceChannel(), dstBuf, timeout, TimeUnit.SECONDS);
                // A partial PROXY header must not keep an unregistered connection alive indefinitely.
                if (ret == -1 || (ret == 0 && timeout > 0)) {
                    return 0;
                }
                readLen += ret;
            }
        } catch (IOException e) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("Read channel exception, ignore.", e);
            }
            return 0;
        }
        return readLen;
    }

    @Override
    public int testReadWithTimeout(ByteBuffer dstBuf, long timeoutMs) {
        Preconditions.checkArgument(dstBuf.remaining() == 1, dstBuf.remaining());
        try {
            return Channels.readBlocking(conn.getSourceChannel(), dstBuf, timeoutMs, TimeUnit.MILLISECONDS);
        } catch (IOException e) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("Read channel exception, ignore.", e);
            }
            return -1;
        }
    }

    protected void decryptData(ByteBuffer dstBuf, boolean isHeader) throws SSLException {
        // after decrypt, we get a mysql packet with mysql header.
        if (!isSslMode || isHeader) {
            return;
        }
        dstBuf.flip();
        decryptAppData.clear();
        // unwrap will remove ssl header.
        while (true) {
            SSLEngineResult result = sslEngine.unwrap(dstBuf, decryptAppData);
            if (result.getStatus() == SSLEngineResult.Status.OK
                    && result.getHandshakeStatus() != SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING) {
                LOG.warn("SSL renegotiation requested by {} is not supported. handshakeStatus={}",
                        remoteHostPortString, result.getHandshakeStatus());
                throw new SSLException("SSL renegotiation is not supported.");
            }
            if (handleUnwrapResult(result) && !dstBuf.hasRemaining()) {
                break;
            }
            // if BUFFER_OVERFLOW or BUFFER_UNDERFLOW, need to unwrap again, so we do nothing.
        }
        decryptAppData.flip();
        dstBuf.clear();
        dstBuf.put(decryptAppData);
        dstBuf.flip();
    }

    // read one logical mysql protocol packet
    // null for channel is closed.
    // NOTE: all of the following code is assumed that the channel is in block mode.
    // if in handshaking mode we return a packet with header otherwise without header.
    public ByteBuffer fetchOnePacket() throws IOException {
        if (context.isClosingOrClosed()) {
            return null;
        }
        if (isSslHandshaking) {
            return readSslPacket();
        }
        ByteBuffer result = defaultBuffer;
        result.clear();

        while (true) {
            headerByteBuffer.clear();
            if (readMysqlData(headerByteBuffer) != PACKET_HEADER_LEN) {
                return null;
            }
            if (packetId() != sequenceId) {
                LOG.warn("receive packet sequence id[" + packetId() + "] want to get[" + sequenceId + "]");
                throw new IOException("Bad packet sequence.");
            }
            int packetLen = packetLen(false);
            result = expandPacket(result, packetLen);
            if (readMysqlData(result) != packetLen) {
                return null;
            }
            accSequenceId();
            wireSequenceId = sequenceId;
            if (packetLen != MAX_PHYSICAL_PACKET_LENGTH) {
                result.flip();
                return result;
            }
        }
    }

    // TLS records may split a MySQL header or body, or contain several MySQL packets.
    private int readMysqlData(ByteBuffer dst) throws IOException {
        if (!isSslMode) {
            return readAll(dst, false);
        }
        int start = dst.position();
        while (dst.hasRemaining()) {
            if (!remainingBuffer.hasRemaining()) {
                ByteBuffer record = readSslPacket();
                if (record == null) {
                    return dst.position() - start;
                }
                remainingBuffer = record;
            }
            int limit = remainingBuffer.limit();
            remainingBuffer.limit(remainingBuffer.position() + Math.min(dst.remaining(), remainingBuffer.remaining()));
            dst.put(remainingBuffer);
            remainingBuffer.limit(limit);
        }
        return dst.position() - start;
    }

    // Handshake callers need the raw record, including its header; established TLS returns plaintext.
    private ByteBuffer readSslPacket() throws IOException {
        if (isSslMode && sslEngine.isInboundDone()) {
            return null;
        }
        sslHeaderByteBuffer.clear();
        if (readAll(sslHeaderByteBuffer, true) != SSL_PACKET_HEADER_LEN) {
            return null;
        }
        int packetLen = packetLen(true);
        int recordLength = SSL_PACKET_HEADER_LEN + packetLen;
        if (tempBuffer.capacity() < recordLength) {
            tempBuffer = ByteBuffer.allocate(recordLength);
        }
        tempBuffer.clear();
        tempBuffer.put(sslHeaderByteBuffer.array());
        tempBuffer.limit(recordLength);
        if (readAll(tempBuffer, false) != packetLen) {
            return null;
        }
        if (!isSslMode) {
            tempBuffer.flip();
        }
        return tempBuffer;
    }

    @NotNull
    private ByteBuffer expandPacket(ByteBuffer result, int packetLen) throws IOException {
        long required = (long) result.position() + packetLen;
        int maxPacketSize = context.getSessionVariable().getMaxAllowedPacket();
        if (required > maxPacketSize) {
            String message = ErrorCode.ERR_NET_PACKET_TOO_LARGE.formatErrorMsg();
            int errorSequenceId = (sequenceId + 1) & 0xff;
            reset();
            setSequenceId(errorSequenceId);
            context.getState().setError(ErrorCode.ERR_NET_PACKET_TOO_LARGE, message);
            try {
                MysqlProto.sendResponsePacket(context);
            } finally {
                context.requestClose(ConnectContext.CloseMode.IMMEDIATE);
            }
            throw new IOException(message);
        }
        if ((result.capacity() - result.position()) < packetLen) {
            long capacity = packetLen < MAX_PHYSICAL_PACKET_LENGTH ? required : required + packetLen;
            ByteBuffer tmp = ByteBuffer.allocate((int) Math.min(capacity, maxPacketSize));
            tmp.put(result.array(), 0, result.position());
            result = tmp;
        }
        result.limit((int) required);
        return result;
    }

    protected void realNetSend(ByteBuffer buffer) throws IOException {
        if (writeFailure != null) {
            throw writeFailure;
        }
        buffer = encryptData(buffer);
        long bufLen = buffer.remaining();
        long start = System.currentTimeMillis();
        StreamSinkChannel sink = conn.getSinkChannel();
        long timeoutNanos = TimeUnit.SECONDS.toNanos(context.getNetWriteTimeout());
        long deadline = System.nanoTime() + timeoutNanos;
        while (buffer.hasRemaining()) {
            if (sink.write(buffer) == 0 && !awaitWritable(sink, deadline)) {
                long duration = System.currentTimeMillis() - start;
                throw abortWrite("Write mysql packet failed.[write=" + (bufLen - buffer.remaining())
                        + ", needToWrite=" + bufLen + "], duration: " + duration + " ms");
            }
        }
        deadline = System.nanoTime() + timeoutNanos;
        while (!sink.flush()) {
            if (!awaitWritable(sink, deadline)) {
                throw abortWrite("Flush mysql packet timed out");
            }
        }
        isSend = true;
    }

    private boolean awaitWritable(StreamSinkChannel sink, long deadline) throws IOException {
        Status cancelReason = queryCancelReason.get();
        if (cancelReason != null) {
            // A packet may already be partially written. An ERR cannot repair the stream,
            // including when a prepared/Command handler consumes this exception.
            throw abortWrite("Mysql result write cancelled: " + cancelReason.getErrorMsg());
        }
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
            return false;
        }
        sink.awaitWritable(Math.min(remaining, WRITE_CANCEL_CHECK_NANOS), TimeUnit.NANOSECONDS);
        return true;
    }

    private ConnectionException abortWrite(String message) {
        writeFailure = new ConnectionException(message);
        context.requestClose(ConnectContext.CloseMode.IMMEDIATE);
        return writeFailure;
    }

    protected ByteBuffer encryptData(ByteBuffer dstBuf) throws SSLException {
        if (!isSslMode) {
            return dstBuf;
        }
        encryptNetData.clear();
        while (true) {
            SSLEngineResult result = sslEngine.wrap(dstBuf, encryptNetData);
            if (result.getStatus() == SSLEngineResult.Status.OK
                    && result.getHandshakeStatus() != SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING) {
                LOG.warn("SSL renegotiation requested by {} is not supported while writing. handshakeStatus={}",
                        remoteHostPortString, result.getHandshakeStatus());
                throw new SSLException("SSL renegotiation is not supported.");
            }
            if (handleWrapResult(result) && !dstBuf.hasRemaining()) {
                break;
            }
        }
        encryptNetData.flip();
        return encryptNetData;
    }

    public void flush() throws IOException {
        if (null == sendBuffer || sendBuffer.position() == 0) {
            // Nothing to send
            return;
        }
        sendBuffer.flip();
        try {
            realNetSend(sendBuffer);
        } finally {
            sendBuffer.clear();
        }
        wireSequenceId = sequenceId;
        isSend = true;
    }

    private void writeHeader(int length, boolean isSsl) throws IOException {
        if (null == sendBuffer) {
            return;
        }
        long leftLength = sendBuffer.capacity() - sendBuffer.position();
        if (leftLength < 4) {
            flush();
        }

        long newLen = length;
        for (int i = 0; i < 3; ++i) {
            sendBuffer.put((byte) newLen);
            newLen >>= 8;
        }
        sendBuffer.put((byte) sequenceId);
    }

    private void writeBuffer(ByteBuffer buffer) throws IOException {
        if (null == sendBuffer) {
            return;
        }
        // If too long for buffer, send buffered data.
        if (sendBuffer.remaining() < buffer.remaining()) {
            // Flush data in buffer.
            flush();
        }
        // Send this buffer if large enough
        if (buffer.remaining() > sendBuffer.remaining()) {
            realNetSend(buffer);
            return;
        }
        // Put it to
        sendBuffer.put(buffer);
    }

    public void sendOnePacket(ByteBuffer packet) throws IOException {
        // handshake in packet with header and has encrypted, need to send in ssl format
        // ssl mode in packet no header and no encrypted, need to encrypted and add header and send in ssl format
        int bufLen;
        int oldLimit = packet.limit();
        while (oldLimit - packet.position() >= MAX_PHYSICAL_PACKET_LENGTH) {
            bufLen = MAX_PHYSICAL_PACKET_LENGTH;
            packet.limit(packet.position() + bufLen);
            if (isSslHandshaking) {
                writeBuffer(packet);
            } else {
                writeHeader(bufLen, isSslMode);
                writeBuffer(packet);
                accSequenceId();
                markWireIfSent();
            }
        }
        if (isSslHandshaking) {
            packet.limit(oldLimit);
            writeBuffer(packet);
        } else {
            writeHeader(oldLimit - packet.position(), isSslMode);
            packet.limit(oldLimit);
            writeBuffer(packet);
            accSequenceId();
            markWireIfSent();
        }
    }

    // A packet too large for the send buffer goes to the wire directly (writeBuffer), after what
    // the buffer held; when nothing is left in the buffer the client has seen everything written.
    private void markWireIfSent() {
        if (sendBuffer == null || sendBuffer.position() == 0) {
            wireSequenceId = sequenceId;
        }
    }

    public void sendAndFlush(ByteBuffer packet) throws IOException {
        sendOnePacket(packet);
        flush();
    }

    // Drops what was written since the last flush: called before a statement (and before a query is
    // attempted again) so that only its own packets reach the client. Those packets are numbered
    // from where the client left off, not from where the dropped ones would have ended.
    public void reset() {
        isSend = false;
        if (null != sendBuffer) {
            sendBuffer.clear();
        }
        sequenceId = wireSequenceId;
    }

    public boolean isSend() {
        return isSend;
    }

    public String getRemoteHostPortString() {
        return remoteHostPortString;
    }

    public void startAcceptQuery(ConnectContext connectContext, ConnectProcessor connectProcessor) {
        conn.getSourceChannel().setReadListener(new ReadListener(connectContext, connectProcessor));
        conn.getSourceChannel().resumeReads();
    }

    public void suspendAcceptQuery() {
        conn.getSourceChannel().suspendReads();
    }

    public void resumeAcceptQuery() {
        conn.getSourceChannel().resumeReads();
    }

    public void stopAcceptQuery() throws IOException {
        conn.getSourceChannel().shutdownReads();
    }

    public MysqlSerializer getSerializer() {
        return serializer;
    }

    private boolean handleWrapResult(SSLEngineResult sslEngineResult) throws SSLException {
        switch (sslEngineResult.getStatus()) {
            // normal status.
            case OK:
                return true;
            case CLOSED:
                SslEngineHelper.checkClosedProgress("wrap", sslEngineResult, sslEngine, false);
                return true;
            case BUFFER_OVERFLOW:
                // Could attempt to drain the serverNetData buffer of any already obtained
                // data, but we'll just increase it to the size needed.
                ByteBuffer newBuffer = ByteBuffer.allocate(encryptNetData.capacity() * 2);
                encryptNetData.flip();
                newBuffer.put(encryptNetData);
                encryptNetData = newBuffer;
                // retry the operation.
                return false;
            // when wrap BUFFER_UNDERFLOW and other status will not appear.
            case BUFFER_UNDERFLOW:
            default:
                throw new IllegalStateException("invalid wrap status: " + sslEngineResult.getStatus());
        }
    }

    private boolean handleUnwrapResult(SSLEngineResult sslEngineResult) throws SSLException {
        switch (sslEngineResult.getStatus()) {
            // normal status.
            case OK:
                return true;
            case CLOSED:
                SslEngineHelper.checkClosedProgress("unwrap", sslEngineResult, sslEngine, true);
                return true;
            case BUFFER_OVERFLOW:
                // Could attempt to drain the clientAppData buffer of any already obtained
                // data, but we'll just increase it to the size needed.
                ByteBuffer newAppBuffer = ByteBuffer.allocate(decryptAppData.capacity() * 2);
                decryptAppData.flip();
                newAppBuffer.put(decryptAppData);
                decryptAppData = newAppBuffer;
                // retry the operation.
                return false;
            case BUFFER_UNDERFLOW:
            default:
                throw new IllegalStateException("invalid wrap status: " + sslEngineResult.getStatus());
        }
    }

    // for proxy protocol only
    public void setRemoteAddr(String ip, int port) {
        this.remoteIp = ip;
        this.remoteHostPortString = NetUtils.getHostPortInAccessibleFormat(ip, port);
    }
}
