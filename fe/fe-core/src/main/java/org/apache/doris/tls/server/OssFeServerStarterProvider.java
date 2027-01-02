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

package org.apache.doris.tls.server;

import org.apache.doris.arrowflight.DorisFlightSqlService;
import org.apache.doris.common.Config;
import org.apache.doris.common.ThriftServer;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.mysql.MysqlServer;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectProcessor.LegacySetBlockRuleException;
import org.apache.doris.qe.ConnectScheduler;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.thrift.FrontendService;
import org.apache.doris.tls.PrivateRpcTls;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TProcessor;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.net.ServerSocket;

public class OssFeServerStarterProvider implements FeServerStarterProvider {
    @Override
    public ServerStarter createThriftServerStarter(int port) {
        return new OssThriftServerStarter(port, null);
    }

    @Override
    public ServerStarter createThriftServerStarter(ServerSocket listener) throws IOException {
        if (PrivateRpcTls.enabled(TlsProtocolSet.Protocol.THRIFT)
                || ThriftServer.THREADED_SELECTOR.equalsIgnoreCase(Config.thrift_server_type)) {
            return FeServerStarterProvider.super.createThriftServerStarter(listener);
        }
        return new OssThriftServerStarter(listener.getLocalPort(), listener);
    }

    @Override
    public ServerStarter createMysqlServerStarter(int port, ConnectScheduler scheduler) {
        return new OssMysqlServerStarter(port, scheduler);
    }

    @Override
    public ServerStarter createFlightServerStarter(int port) {
        return new OssFlightServerStarter(port);
    }

    private static final class OssThriftServerStarter implements ServerStarter {
        private static final Logger LOG = LogManager.getLogger(OssThriftServerStarter.class);
        private final int port;
        private final ServerSocket listener;
        private ThriftServer server;
        private volatile boolean privateFileKeys;

        private OssThriftServerStarter(int port, ServerSocket listener) {
            this.port = port;
            this.listener = listener;
        }

        @Override
        public void start() throws Exception {
            boolean tls = PrivateRpcTls.enabled(TlsProtocolSet.Protocol.THRIFT);
            if (tls && ThriftServer.THREADED_SELECTOR.equalsIgnoreCase(Config.thrift_server_type)) {
                throw new UnsupportedOperationException("Private RPC TLS requires a blocking Thrift server");
            }
            ServerSocket transportListener = listener;
            boolean started = false;
            try {
                if (tls) {
                    transportListener = PrivateRpcTls.thriftServerSocket(new InetSocketAddress(
                            FrontendOptions.isBindIPV6() ? "::0" : "0.0.0.0", port), Config.thrift_backlog_num);
                }
                FrontendServiceImpl service = new FrontendServiceImpl(ExecuteEnv.getInstance());
                Logger feServiceLogger = LogManager.getLogger(FrontendServiceImpl.class);
                FrontendService.Iface instance = (FrontendService.Iface) Proxy.newProxyInstance(
                        FrontendServiceImpl.class.getClassLoader(),
                        FrontendServiceImpl.class.getInterfaces(),
                        (proxy, method, args) -> {
                            long begin = System.currentTimeMillis();
                            String name = method.getName();
                            if (MetricRepo.isInit) {
                                MetricRepo.THRIFT_COUNTER_RPC_ALL.getOrAdd(name).increase(1L);
                            }
                            feServiceLogger.debug("receive request for {}", name);
                            try {
                                return method.invoke(service, args);
                            } catch (InvocationTargetException e) {
                                if (e.getCause() instanceof LegacySetBlockRuleException rejection) {
                                    throw rejection;
                                }
                                throw e;
                            } finally {
                                ConnectContext.remove();
                                feServiceLogger.debug("finish process request for {}", name);
                                if (MetricRepo.isInit) {
                                    MetricRepo.THRIFT_COUNTER_RPC_LATENCY.getOrAdd(name)
                                            .increase(System.currentTimeMillis() - begin);
                                }
                            }
                        });
                TProcessor processor = new FrontendService.Processor<>(instance);
                ThriftServer candidate = new ThriftServer(port, processor);
                candidate.start(transportListener);
                server = candidate;
                privateFileKeys = tls;
                started = true;
                LOG.info("FE thrift starter started on {}", port);
            } finally {
                if (!started && transportListener != null) {
                    transportListener.close();
                }
            }
        }

        @Override
        public void stop() throws Exception {
            privateFileKeys = false;
            if (server != null) {
                server.stop();
                server.join();
            }
        }

        @Override
        public boolean supportsPrivateFileKeys() {
            // Configuration alone cannot prove that the split listener actually started with TLS.
            return privateFileKeys && PrivateRpcTls.supportsPrivateFileKeys(TlsProtocolSet.Protocol.THRIFT);
        }
    }

    private static final class OssMysqlServerStarter implements ServerStarter {
        private final MysqlServer mysqlServer;

        private OssMysqlServerStarter(int port, ConnectScheduler scheduler) {
            this.mysqlServer = new MysqlServer(port, scheduler);
        }

        @Override
        public void start() {
            if (Config.enable_tls && TlsProtocolSet.isProtocolIncluded(TlsProtocolSet.Protocol.MYSQL)) {
                throw new UnsupportedOperationException("FE MySQL TLS requires TLS module");
            }
            if (!mysqlServer.start()) {
                throw new IllegalStateException("mysql server start failed");
            }
        }

        @Override
        public void stop() {
            mysqlServer.stop();
        }
    }

    private static final class OssFlightServerStarter implements ServerStarter {
        private final int port;
        private DorisFlightSqlService flightSqlService;

        private OssFlightServerStarter(int port) {
            this.port = port;
        }

        @Override
        public void start() {
            if (Config.enable_tls && TlsProtocolSet.isProtocolIncluded(TlsProtocolSet.Protocol.ARROWFLIGHT)) {
                throw new UnsupportedOperationException("FE Arrow Flight TLS requires TLS module");
            }
            if (port == -1) {
                return;
            }
            flightSqlService = new DorisFlightSqlService(port);
            if (!flightSqlService.start()) {
                throw new IllegalStateException("arrow flight sql server start failed");
            }
        }

        @Override
        public void stop() {
            if (flightSqlService != null) {
                flightSqlService.stop();
            }
        }
    }
}
