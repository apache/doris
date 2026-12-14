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
import org.apache.doris.metric.MetricRepo;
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
import java.util.zip.DataFormatException;
import java.util.zip.Deflater;
import java.util.zip.Inflater;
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

    // MySQL compressed protocol (CLIENT_COMPRESS). Negotiated during the handshake, started right after the
    // response that closes the authentication phase has been flushed: that response still travels plain,
    // every packet after it is carried in compressed frames. A frame is zlib-compressed on its own: 3-byte
    // compressed length, 1-byte compressed sequence id, 3-byte uncompressed length (0 = the payload
    // travelled raw), then the payload, which may hold several packets or part of one. Compression sits
    // below the packet layer and above TLS.
    //
    // Counting follows mysqld (net_serv.cc): while compressed, frames are what is counted. The frame
    // counter advances with every frame sent or received; the packet counter follows it at every turn
    // (after each inbound frame, as pkt_nr++ per frame header and pkt_nr = compress_pkt_nr after a flush
    // do there), and the inner sequence id of an inbound packet is not verified, since a client numbers
    // them from its own frame count. A reply's packets are numbered monotonically from the frame count,
    // which is what libmysqlclient, Connector/J and go-sql-driver each expect.
    protected static final int COMPRESSED_HEADER_LEN = 7;
    // the MySQL server's threshold: a frame shorter than this is sent raw rather than compressed
    protected static final int MIN_COMPRESS_LENGTH = 50;
    // the size of the send buffer: an inbound scratch array larger than this is dropped once the packet it carried
    // is complete and nothing is left to read, so an idle connection keeps none; an outbound one is dropped by a
    // later frame that needs no more than this, so only the last frame sent can have left one behind
    private static final int SCRATCH_RETAIN_BYTES = 2 * 1024 * 1024;
    // the zlib level negotiated for this connection, or -1 while the client did not ask for compression
    private int negotiatedCompressionLevel = -1;
    private volatile boolean compressionActive;
    // set by close(): a start that races a KILL between the OK flush and the switch becomes a no-op
    private volatile boolean closed;
    // guards the compressor and the inflater against a close() from another thread (KILL, idle reaper)
    private final Object compressionLock = new Object();
    // the compressed packet sequence id: the frame counter, reset with sequenceId at every command
    // boundary and advanced by every compressed frame received or sent
    private int compressedSequenceId;
    private Deflater deflater;
    private Inflater inflater;
    // per-connection scratch, reused frame after frame: the deflate output, the outgoing frame, the
    // inbound frame and its plain bytes
    private byte[] deflateBuffer;
    private ByteBuffer frameBuffer;
    private byte[] inboundCompressed;
    private byte[] inboundPlain;
    // decompressed bytes received and not yet consumed by the packet reader: a view over inboundPlain,
    // or over inboundCompressed for a frame that travelled raw
    private ByteBuffer inflated;
    private ByteBuffer compressedHeaderBuffer;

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
        this.compressedSequenceId = sequenceId;
    }

    /**
     * Records that both sides agreed on CLIENT_COMPRESS during the handshake. Nothing changes on the wire
     * until {@link #startCompressionIfNegotiated()} is called, right after the response that closes the
     * authentication phase has been flushed: that response still travels plain, every packet after it is
     * carried in compressed frames (MySQL protocol, Compression).
     */
    public void setCompressionNegotiated(int zlibLevel) {
        this.negotiatedCompressionLevel = Math.max(Deflater.BEST_SPEED,
                Math.min(Deflater.BEST_COMPRESSION, zlibLevel));
    }

    /**
     * Switches to the compressed protocol if it was negotiated. Called once the OK that closes the
     * authentication phase is on the wire; a login refused after the handshake never gets here, so a
     * connection torn down at once is neither switched nor counted.
     */
    public void startCompressionIfNegotiated() {
        if (negotiatedCompressionLevel < 0 || compressionActive) {
            return;
        }
        synchronized (compressionLock) {
            if (closed) {
                return;
            }
            deflater = new Deflater(negotiatedCompressionLevel);
            inflater = new Inflater();
        }
        compressedHeaderBuffer = ByteBuffer.allocate(COMPRESSED_HEADER_LEN);
        compressionActive = true;
        if (MetricRepo.isInit) {
            MetricRepo.COUNTER_MYSQL_COMPRESSED_CONNECTIONS.increase(1L);
        }
    }

    public boolean isCompressionActive() {
        return compressionActive;
    }

    // Ends the native compressor and inflater. Safe from another thread: a frame in flight finishes
    // under the lock first, and the owner's next frame then fails as a closed channel.
    private void releaseCompression() {
        synchronized (compressionLock) {
            closed = true;
            if (deflater != null) {
                deflater.end();
                deflater = null;
            }
            if (inflater != null) {
                inflater.end();
                inflater = null;
            }
        }
    }

    // Returns a scratch array of at least len bytes, reusing the current one when it fits and dropping
    // an outsized one (kept from a large frame) once a normal-sized frame comes through again.
    private static byte[] scratch(byte[] buf, int len) {
        if (buf != null && buf.length > SCRATCH_RETAIN_BYTES && len <= SCRATCH_RETAIN_BYTES) {
            buf = null;
        }
        if (buf == null || buf.length < len) {
            buf = new byte[Math.max(len, 64 * 1024)];
        }
        return buf;
    }

    private static ByteBuffer scratchBuffer(ByteBuffer buf, int len) {
        if (buf != null && buf.capacity() > SCRATCH_RETAIN_BYTES && len <= SCRATCH_RETAIN_BYTES) {
            buf = null;
        }
        if (buf == null || buf.capacity() < len) {
            buf = ByteBuffer.allocate(Math.max(len, 64 * 1024));
        }
        buf.clear();
        return buf;
    }

    private void accCompressedSequenceId() {
        compressedSequenceId = (compressedSequenceId + 1) & 0xFF;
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
        // the socket first, so a KILL from another thread takes effect at once; the compressor and the
        // inflater are ended behind it, after any frame in flight has finished with them
        try {
            conn.close();
        } catch (IOException e) {
            LOG.warn("Close channel exception, ignore.");
        }
        releaseCompression();
    }

    // all packet header is not encrypted, packet body is not sure.
    protected int readAll(ByteBuffer dstBuf, boolean isHeader) throws IOException {
        int readLen = 0;
        if (!dstBuf.hasRemaining()) {
            return 0;
        }
        try {
            while (dstBuf.remaining() != 0) {
                int ret = Channels.readBlocking(conn.getSourceChannel(), dstBuf, context.getNetReadTimeout(),
                        TimeUnit.SECONDS);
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

    // Fills dstBuf from the decompressed stream, pulling compressed frames off the wire as it runs dry.
    // Returns the bytes copied: short when the peer closed the connection mid-frame.
    private int readAllInflated(ByteBuffer dstBuf) throws IOException {
        int copied = 0;
        while (dstBuf.hasRemaining()) {
            if (inflated == null || !inflated.hasRemaining()) {
                if (!readCompressedFrame()) {
                    return copied;
                }
            }
            int n = Math.min(dstBuf.remaining(), inflated.remaining());
            int oldLimit = inflated.limit();
            inflated.limit(inflated.position() + n);
            dstBuf.put(inflated);
            inflated.limit(oldLimit);
            copied += n;
        }
        return copied;
    }

    // Reads one compressed frame into `inflated`. False when the peer closed the connection before a whole
    // frame arrived; a frame out of sequence or that does not inflate to its declared length is an error.
    private boolean readCompressedFrame() throws IOException {
        compressedHeaderBuffer.clear();
        if (readPlaintext(compressedHeaderBuffer) != COMPRESSED_HEADER_LEN) {
            return false;
        }
        byte[] h = compressedHeaderBuffer.array();
        int compressedLen = (h[0] & 0xFF) | ((h[1] & 0xFF) << 8) | ((h[2] & 0xFF) << 16);
        int seq = h[3] & 0xFF;
        int uncompressedLen = (h[4] & 0xFF) | ((h[5] & 0xFF) << 8) | ((h[6] & 0xFF) << 16);
        if (seq != compressedSequenceId) {
            LOG.warn("receive compressed packet sequence id[" + seq + "] want to get[" + compressedSequenceId
                    + "] from " + remoteHostPortString);
            throw new IOException("Bad compressed packet sequence.");
        }
        accCompressedSequenceId();
        // the packet counter follows the frame counter at every turn (mysqld: pkt_nr++ per frame header),
        // so the first packet of our reply is numbered from the frames we read
        sequenceId = compressedSequenceId;
        wireSequenceId = sequenceId;
        // a frame is refused at its header, before an array is sized or a payload byte read, when it declares
        // more than one packet of max_allowed_packet plus that packet's 4-byte header (a frame carrying a single
        // packet of exactly the limit passes)
        // with the default limit (16 MiB) no frame can exceed it, so this only bites when the limit was lowered
        long frameLimit = (long) context.getSessionVariable().getMaxAllowedPacket() + PACKET_HEADER_LEN;
        if (compressedLen > frameLimit || uncompressedLen > frameLimit) {
            refusePacketTooLarge();
        }
        // the previous frame is used up (readAllInflated reads a frame only then): its view is let go before the
        // arrays are sized, so its array is never held beside two new ones
        inflated = null;
        // both scratch arrays see every frame, so an outsized one is let go even when the next frames
        // only use the other array
        inboundCompressed = scratch(inboundCompressed, compressedLen);
        inboundPlain = scratch(inboundPlain, uncompressedLen);
        ByteBuffer payload = ByteBuffer.wrap(inboundCompressed, 0, compressedLen);
        if (readPlaintext(payload) != compressedLen) {
            return false;
        }
        payload.flip();
        if (uncompressedLen == 0) {
            inflated = payload;
        } else {
            inflate(payload, inboundPlain, uncompressedLen);
            inflated = ByteBuffer.wrap(inboundPlain, 0, uncompressedLen);
        }
        if (MetricRepo.isInit) {
            MetricRepo.COUNTER_MYSQL_COMPRESSED_RECV_BYTES.increase((long) COMPRESSED_HEADER_LEN + compressedLen);
        }
        return true;
    }

    // Called when a packet is complete: once the frames read hold nothing more, the connection waits for its next
    // command without an outsized inbound array (the next frame sizes them again).
    private void releaseInboundScratch() {
        if (inflated != null && inflated.hasRemaining()) {
            return;
        }
        inflated = null;
        if (inboundCompressed != null && inboundCompressed.length > SCRATCH_RETAIN_BYTES) {
            inboundCompressed = null;
        }
        if (inboundPlain != null && inboundPlain.length > SCRATCH_RETAIN_BYTES) {
            inboundPlain = null;
        }
    }

    // the bytes the inbound scratch arrays hold on to between packets, for tests
    int inboundScratchBytes() {
        return (inboundCompressed == null ? 0 : inboundCompressed.length)
                + (inboundPlain == null ? 0 : inboundPlain.length);
    }

    private void inflate(ByteBuffer payload, byte[] out, int uncompressedLen) throws IOException {
        synchronized (compressionLock) {
            if (inflater == null) {
                throw new ConnectionException("Channel closed while reading a compressed packet.");
            }
            inflater.reset();
            inflater.setInput(payload.array(), payload.position(), payload.remaining());
            int produced = 0;
            try {
                while (produced < uncompressedLen) {
                    int n = inflater.inflate(out, produced, uncompressedLen - produced);
                    if (n == 0 && (inflater.finished() || inflater.needsInput() || inflater.needsDictionary())) {
                        break;
                    }
                    produced += n;
                }
                // the output may fill exactly at the last byte before zlib has seen the trailer: give it
                // one more call, which must produce nothing and leave the stream finished (adler32 checked)
                if (produced == uncompressedLen && !inflater.finished() && inflater.inflate(new byte[1]) != 0) {
                    produced++;
                }
            } catch (DataFormatException e) {
                throw new IOException("Corrupt compressed packet: " + e.getMessage(), e);
            }
            if (produced != uncompressedLen) {
                throw new IOException("Compressed packet inflated to " + produced + " bytes, header declared "
                        + uncompressedLen);
            }
            if (!inflater.finished()) {
                throw new IOException("Compressed packet ends before its zlib trailer.");
            }
        }
    }

    @Override
    public int read(ByteBuffer dstBuf) {
        int readLen = 0;
        try {
            while (dstBuf.remaining() != 0) {
                int ret = Channels.readBlocking(conn.getSourceChannel(), dstBuf, context.getNetReadTimeout(),
                        TimeUnit.SECONDS);
                // return -1 when remote peer close the channel
                if (ret == -1) {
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
        if (context.isKilled()) {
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
            // in compressed mode the counters follow the frames and the inner id is not verified
            // (see readCompressedFrame), as mysqld does
            if (!compressionActive && packetId() != sequenceId) {
                LOG.warn("receive packet sequence id[" + packetId() + "] want to get[" + sequenceId + "]");
                throw new IOException("Bad packet sequence.");
            }
            int packetLen = packetLen(false);
            result = expandPacket(result, packetLen);
            if (readMysqlData(result) != packetLen) {
                return null;
            }
            if (!compressionActive) {
                accSequenceId();
                wireSequenceId = sequenceId;
            }
            if (packetLen != MAX_PHYSICAL_PACKET_LENGTH) {
                result.flip();
                if (compressionActive) {
                    releaseInboundScratch();
                }
                return result;
            }
        }
    }

    // The bytes of the packet stream: out of the compressed frames once the compressed protocol is on (frames
    // come first: over TLS the leftover plaintext of a record belongs to the frame stream), the connection's
    // plain application bytes otherwise.
    private int readMysqlData(ByteBuffer dst) throws IOException {
        if (compressionActive) {
            return readAllInflated(dst);
        }
        return readPlaintext(dst);
    }

    // TLS records may split a MySQL header or body, or contain several MySQL packets.
    // Compression sits above TLS, so compressed frames are read through this too.
    private int readPlaintext(ByteBuffer dst) throws IOException {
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
            refusePacketTooLarge();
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

    // Answers a packet, or a compressed frame, larger than max_allowed_packet with ER_NET_PACKET_TOO_LARGE and
    // ends the connection, so the rest of it is never read. Always throws.
    private void refusePacketTooLarge() throws IOException {
        String message = ErrorCode.ERR_NET_PACKET_TOO_LARGE.formatErrorMsg();
        // while compressed, sequenceId already follows the frames read (readCompressedFrame): the reply
        // starts at it, as every other reply of a compressed session does
        int errorSequenceId = compressionActive ? sequenceId : (sequenceId + 1) & 0xff;
        reset();
        setSequenceId(errorSequenceId);
        context.getState().setError(ErrorCode.ERR_NET_PACKET_TOO_LARGE, message);
        try {
            MysqlProto.sendResponsePacket(context);
        } finally {
            context.setKilled();
            close();
        }
        throw new IOException(message);
    }

    protected void realNetSend(ByteBuffer buffer) throws IOException {
        if (writeFailure != null) {
            throw writeFailure;
        }
        if (compressionActive) {
            sendCompressed(buffer);
        } else {
            writeRaw(encryptData(buffer));
        }
    }

    private void writeRaw(ByteBuffer buffer) throws IOException {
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
        context.setKilled();
        close();
        return writeFailure;
    }

    // Wraps the outgoing bytes in compressed frames: a flush hands the send buffer (many small packets),
    // the direct path of writeBuffer hands one physical packet of at most MAX_PHYSICAL_PACKET_LENGTH
    // bytes, so each call produces one frame and the loop is the guard that keeps a frame within its
    // 3-byte lengths whatever a future caller hands in. A frame too short to be worth it, or one zlib
    // cannot shrink, travels raw with uncompressed length 0. Compression precedes encryption, as the
    // protocol layers them.
    private void sendCompressed(ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            int chunkLen = Math.min(buffer.remaining(), MAX_PHYSICAL_PACKET_LENGTH);
            ByteBuffer frame = compressFrame(buffer, chunkLen);
            writeRaw(encryptData(frame));
        }
    }

    private ByteBuffer compressFrame(ByteBuffer src, int chunkLen) throws IOException {
        byte[] plain;
        int plainOffset;
        if (src.hasArray()) {
            plain = src.array();
            plainOffset = src.arrayOffset() + src.position();
        } else {
            plain = new byte[chunkLen];
            plainOffset = 0;
            src.duplicate().get(plain);
        }
        // an outsized deflate buffer kept from a large frame is let go on the next normal-sized frame,
        // whether or not that frame is worth deflating
        if (deflateBuffer != null && deflateBuffer.length > SCRATCH_RETAIN_BYTES && chunkLen <= SCRATCH_RETAIN_BYTES) {
            deflateBuffer = null;
        }
        int compressedLen = chunkLen >= MIN_COMPRESS_LENGTH ? deflate(plain, plainOffset, chunkLen) : -1;
        int payloadLen = compressedLen < 0 ? chunkLen : compressedLen;
        int declaredUncompressed = compressedLen < 0 ? 0 : chunkLen;
        frameBuffer = scratchBuffer(frameBuffer, COMPRESSED_HEADER_LEN + payloadLen);
        ByteBuffer frame = frameBuffer;
        frame.put((byte) payloadLen).put((byte) (payloadLen >> 8)).put((byte) (payloadLen >> 16));
        frame.put((byte) compressedSequenceId);
        frame.put((byte) declaredUncompressed).put((byte) (declaredUncompressed >> 8))
                .put((byte) (declaredUncompressed >> 16));
        if (compressedLen < 0) {
            frame.put(plain, plainOffset, chunkLen);
        } else {
            frame.put(deflateBuffer, 0, compressedLen);
        }
        frame.flip();
        src.position(src.position() + chunkLen);
        accCompressedSequenceId();
        if (MetricRepo.isInit) {
            MetricRepo.COUNTER_MYSQL_COMPRESSED_SEND_RAW_BYTES.increase((long) chunkLen);
            MetricRepo.COUNTER_MYSQL_COMPRESSED_SEND_BYTES.increase((long) frame.remaining());
        }
        return frame;
    }

    // zlib-compresses len bytes of in[off..] into deflateBuffer and returns the compressed length, or -1 as
    // soon as the output reaches the input length (the frame then travels raw, no point finishing)
    private int deflate(byte[] in, int off, int len) throws IOException {
        synchronized (compressionLock) {
            if (deflater == null) {
                throw new ConnectionException("Channel closed while compressing a packet.");
            }
            deflateBuffer = scratch(deflateBuffer, len);
            deflater.reset();
            deflater.setInput(in, off, len);
            deflater.finish();
            int produced = 0;
            while (!deflater.finished()) {
                if (produced >= len) {
                    return -1;
                }
                produced += deflater.deflate(deflateBuffer, produced, len - produced);
            }
            return produced < len ? produced : -1;
        }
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
