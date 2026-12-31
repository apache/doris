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

import org.apache.doris.catalog.Env;
import org.apache.doris.common.CIDR;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.mysql.ProxyProtocolHandler.ProtocolType;
import org.apache.doris.mysql.ProxyProtocolHandler.ProxyProtocolResult;
import org.apache.doris.mysql.protocol.MysqlConnectProcessor;
import org.apache.doris.mysql.protocol.MysqlProtocolAdapter;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectScheduler;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.net.InetAddresses;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.xnio.ChannelListener;
import org.xnio.Options;
import org.xnio.StreamConnection;
import org.xnio.channels.AcceptingChannel;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.RejectedExecutionException;

/**
 * listener for accept mysql connections.
 */
public class AcceptListener implements ChannelListener<AcceptingChannel<StreamConnection>> {
    private static final Logger LOG = LogManager.getLogger(AcceptListener.class);
    private final ConnectScheduler connectScheduler;
    private final List<CIDR> trustedProxyNetworks;

    public AcceptListener(ConnectScheduler connectScheduler) {
        this.connectScheduler = connectScheduler;
        trustedProxyNetworks = Config.enable_proxy_protocol
                ? parseTrustedProxyNetworks(Config.proxy_protocol_networks) : List.of();
        if (Config.enable_proxy_protocol && trustedProxyNetworks.isEmpty()) {
            LOG.warn("enable_proxy_protocol is true but proxy_protocol_networks is empty. "
                    + "MySQL PROXY protocol headers will be accepted without checking the peer address.");
        }
    }

    private static List<CIDR> parseTrustedProxyNetworks(String networks) {
        List<CIDR> trustedNetworks = new ArrayList<>();
        for (String entry : networks.split(";")) {
            String network = entry.trim();
            if (network.isEmpty()) {
                continue;
            }
            String[] parts = network.split("/", 2);
            String address = parts[0];
            try {
                // CIDR matching uses address bytes, so it cannot enforce a link-local zone restriction.
                Preconditions.checkArgument(address.indexOf('%') < 0, "IPv6 zone identifiers are not supported");
                Preconditions.checkArgument(InetAddresses.isInetAddress(address), "Expected a literal IP address");
                if (InetAddresses.isMappedIPv4Address(address)) {
                    int prefix = parts.length == 2 ? Integer.parseInt(parts[1]) : 128;
                    Preconditions.checkArgument(prefix >= 96 && prefix <= 128,
                            "IPv4-mapped IPv6 prefix must be between 96 and 128");
                    // XNIO exposes mapped peers as IPv4 through Java's InetAddress.
                    String ipv4 = InetAddresses.forString(address).getHostAddress();
                    trustedNetworks.add(new CIDR(ipv4 + "/" + (prefix - 96)));
                } else {
                    trustedNetworks.add(new CIDR(network));
                }
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Invalid proxy_protocol_networks entry: " + network, e);
            }
        }
        return List.copyOf(trustedNetworks);
    }

    private boolean isTrustedProxy(SocketAddress peerAddress) {
        if (!(peerAddress instanceof InetSocketAddress) || ((InetSocketAddress) peerAddress).isUnresolved()) {
            return false;
        }
        String peerIp = ((InetSocketAddress) peerAddress).getAddress().getHostAddress();
        return trustedProxyNetworks.stream().anyMatch(network -> network.contains(peerIp));
    }

    @Override
    public void handleEvent(AcceptingChannel<StreamConnection> channel) {
        try {
            StreamConnection connection = channel.accept();
            if (connection == null) {
                return;
            }
            connection.setOption(Options.KEEP_ALIVE, true);
            if (LOG.isDebugEnabled()) {
                LOG.debug("Connection established. remote={}", connection.getPeerAddress());
            }
            // connection has been established, so need to call context.cleanup()
            // if exception happens.
            ConnectContext context = new ConnectContext(
                    session -> new MysqlProtocolAdapter(new MysqlChannel(connection, session)));
            if (context.getSessionVariable().getQueryTimeoutS() <= 0) {
                LOG.warn("Connection query timeout is invalid: {}", context.getSessionVariable().getQueryTimeoutS());
            }
            context.setEnv(Env.getCurrentEnv());
            connectScheduler.submit(context);

            try {
                channel.getWorker().execute(() -> {
                    handleConnection(context, connection);
                });
            } catch (RejectedExecutionException e) {
                context.getState().setError(ErrorCode.ERR_TOO_MANY_USER_CONNECTIONS,
                        "Too many connections");
                MysqlProto.sendResponsePacket(context);
                context.cleanup();
            }
        } catch (IOException e) {
            LOG.warn("Connection accept failed.", e);
        }
    }

    @VisibleForTesting
    public void handleConnection(ConnectContext context, StreamConnection connection) {
        try {
            // Set thread local info
            context.setThreadLocalInfo();
            context.setConnectScheduler(connectScheduler);

            if (Config.enable_proxy_protocol) {
                MysqlChannel mysqlChannel = MysqlProtocolAdapter.of(context).getChannel();
                SocketAddress peerAddress = connection.getPeerAddress();
                boolean checkProxyPeer = !trustedProxyNetworks.isEmpty();
                boolean trustedProxy = checkProxyPeer && isTrustedProxy(peerAddress);
                ProxyProtocolResult result = ProxyProtocolHandler.handle(mysqlChannel);
                boolean hasProxyHeader = result.pType != ProtocolType.NOT_PROXY_PROTOCOL;
                if (hasProxyHeader && checkProxyPeer && !trustedProxy) {
                    String message = "Proxy protocol header is not accepted from "
                            + mysqlChannel.getRemoteHostPortString();
                    LOG.warn("Proxy protocol header rejected from untrusted TCP peer {}", peerAddress);
                    context.getState().setError(ErrorCode.ERR_ACCESS_DENIED_ERROR, message);
                    MysqlProto.sendResponsePacket(context);
                    throw new AfterConnectedException(message);
                }
                if (hasProxyHeader || trustedProxy) {
                    // A colocated proxy is ineligible for local password recovery without a forwarded address, too.
                    mysqlChannel.markProxiedConnection();
                }
                if (result.pType == ProtocolType.PROTOCOL_WITH_IP) {
                    mysqlChannel.setRemoteAddr(result.sourceIP, result.sourcePort);
                }
            }

            // authenticate check failed.
            if (!MysqlProto.negotiate(context)) {
                throw new AfterConnectedException("mysql negotiate failed");
            }
            int res = connectScheduler.getConnectPoolMgr().registerConnection(context);
            if (res == -1) {
                MysqlProto.sendResponsePacket(context);
                connection.setCloseListener(
                        streamConnection -> connectScheduler.getConnectPoolMgr().unregisterConnection(context));
            } else {
                String errMsg = connectScheduler.getConnectPoolMgr().limitReachedMessage(context, res);
                // The refused client sees the message; the operator finds it here, since the login
                // that would have shown the pool's state in SHOW PROCESSLIST is the one refused.
                LOG.warn("refused MySQL connection of user {} from {}: {}", context.getQualifiedUser(),
                        context.getRemoteHostPortString(), errMsg);
                context.getState().setError(ErrorCode.ERR_TOO_MANY_USER_CONNECTIONS, errMsg);
                MysqlProto.sendResponsePacket(context);
                throw new AfterConnectedException(errMsg);
            }
            context.setStartTime();
            int userQueryTimeout = context.getEnv().getAuth().getQueryTimeout(context.getQualifiedUser());
            if (userQueryTimeout <= 0 && LOG.isDebugEnabled()) {
                LOG.debug("Connection set query timeout to {}",
                        context.getSessionVariable().getQueryTimeoutS());
            }
            context.setUserQueryTimeout(userQueryTimeout);
            context.setUserInsertTimeout(
                    context.getEnv().getAuth().getInsertTimeout(context.getQualifiedUser()));
            MysqlConnectProcessor processor = new MysqlConnectProcessor(context);
            MysqlProtocolAdapter.of(context).startAcceptQuery(context, processor);
        } catch (AfterConnectedException e) {
            // do not need to print log for this kind of exception.
            // just clean up the context;
            context.cleanup();
        } catch (Throwable e) {
            // should be unexpected exception, so print warn log
            if (context.getCurrentUserIdentity() != null) {
                LOG.warn("connect processor exception because ", e);
            } else if (e instanceof Error) {
                LOG.error("connect processor exception because ", e);
            } else {
                // for unauthrorized access such lvs probe request,
                // may cause exception, just log it in debug level
                if (LOG.isDebugEnabled()) {
                    LOG.debug("connect processor exception because ", e);
                }
            }
            LOG.warn("connect processor exception because ", e);
            context.cleanup();
        } finally {
            ConnectContext.remove();
        }
    }

    // this exception is only used for some expected exception after connection established.
    // so that we can catch these kind of exceptions and close the channel without printing warning logs.
    private static class AfterConnectedException extends Exception {
        public AfterConnectedException(String msg) {
            super(msg);
        }
    }
}
