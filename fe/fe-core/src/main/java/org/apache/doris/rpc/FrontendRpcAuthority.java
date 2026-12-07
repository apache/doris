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

package org.apache.doris.rpc;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.ClientPool;
import org.apache.doris.common.Config;
import org.apache.doris.common.util.Daemon;
import org.apache.doris.system.Backend;
import org.apache.doris.system.Frontend;
import org.apache.doris.system.FrontendHbResponse;
import org.apache.doris.system.HeartbeatMgr;
import org.apache.doris.system.HeartbeatResponse.HbStatus;
import org.apache.doris.thrift.FrontendService;
import org.apache.doris.thrift.TFrontendRpcRegistrationRequest;
import org.apache.doris.thrift.TFrontendRpcRegistrationResult;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.Objects;

/** Publishes an existing member's independently verified endpoint; never creates membership. */
public final class FrontendRpcAuthority {
    private static final Logger LOG = LogManager.getLogger(FrontendRpcAuthority.class);

    private record Registration(Frontend member, long revision, long epoch) {
    }

    private FrontendRpcAuthority() {
    }

    public static void start() {
        new Daemon("frontend-rpc-registration", Config.heartbeat_interval_second * 1000L) {
            @Override
            protected void runOneCycle() {
                try {
                    registerSelf(0);
                } catch (Exception e) {
                    // Older masters can omit this RPC. Management stays available; executable
                    // requests still require an acknowledgment from their actual receiver.
                    LOG.warn("Frontend RPC identity publication has not completed: {}", e.toString());
                }
            }
        }.start();
    }

    public static void registerSelf(long backendId) throws Exception {
        Env env = Env.getCurrentEnv();
        TFrontendRpcRegistrationRequest request = new TFrontendRpcRegistrationRequest()
                .setClusterId(env.getClusterId()).setToken(env.getToken()).setNodeName(env.getNodeName())
                .setHost(env.getSelfNode().getHost()).setEditLogPort(env.getSelfNode().getPort())
                .setRpcPort(Config.rpc_port).setPublicKey(InternalRpcRequestSigner.getInstance().getPublicKey());
        if (backendId > 0) {
            request.setBackendId(backendId);
        }
        TFrontendRpcRegistrationResult result;
        if (env.isMaster()) {
            result = register(request);
        } else {
            TNetworkAddress master = new TNetworkAddress(env.getMasterHost(), env.getMasterRpcPort());
            FrontendService.Client client = null;
            boolean complete = false;
            try {
                client = ClientPool.frontendHeartbeatPool.borrowObject(master);
                result = client.registerFrontendRpcIdentity(request);
                complete = true;
            } finally {
                if (complete) {
                    ClientPool.frontendHeartbeatPool.returnObject(master, client);
                } else {
                    ClientPool.frontendHeartbeatPool.invalidateObject(master, client);
                }
            }
        }
        if (!result.isSetStatus() || result.getStatus().getStatusCode() != TStatusCode.OK) {
            throw new IOException("Frontend RPC identity publication was not acknowledged");
        }
    }

    public static TFrontendRpcRegistrationResult register(TFrontendRpcRegistrationRequest request) {
        Env env = Env.getCurrentEnv();
        try {
            if (!env.isReady() || !env.isMaster()) {
                return result(TStatusCode.NOT_MASTER);
            }
            if (!request.isSetClusterId() || request.getClusterId() != env.getClusterId()
                    || !request.isSetToken() || !Objects.equals(request.getToken(), env.getToken())
                    || !request.isSetNodeName() || !request.isSetHost() || !request.isSetEditLogPort()
                    || !request.isSetRpcPort() || request.getRpcPort() <= 0 || request.getRpcPort() > 65535
                    || !request.isSetPublicKey() || request.getPublicKey().isEmpty()
                    || request.getPublicKey().length() > 1024) {
                return result(TStatusCode.NOT_AUTHORIZED);
            }
            Registration captured = env.withFrontendRpcAuthorityLock(() -> {
                Frontend member = env.getFeByName(request.getNodeName());
                if (!env.isMaster()) {
                    throw new IllegalStateException("Frontend master changed");
                }
                if (member == null || !member.getHost().equals(request.getHost())
                        || member.getEditLogPort() != request.getEditLogPort()) {
                    throw new SecurityException("Unregistered frontend identity");
                }
                return new Registration(member, member.getRpcIdentityVersion(),
                        Env.getCurrentHeartbeatMgr().getMasterEpoch());
            });
            // A shared cluster token does not prove which colocated member owns this socket.
            HeartbeatMgr.FrontendHeartbeatHandler verifier = new HeartbeatMgr.FrontendHeartbeatHandler(
                    captured.member(), env.getClusterId(), env.getToken());
            boolean self = captured.member().getNodeName().equals(env.getNodeName());
            FrontendHbResponse verified = self && request.getRpcPort() == Config.rpc_port
                    ? (FrontendHbResponse) verifier.call() : verifier.pingEndpoint(request.getRpcPort());
            if (verified.getStatus() != HbStatus.OK || verified.getRpcPort() != request.getRpcPort()
                    || !Objects.equals(verified.getRpcPublicKey(), request.getPublicKey())) {
                return result(TStatusCode.NOT_AUTHORIZED);
            }
            env.withFrontendRpcAuthorityLock(() -> {
                if (!env.isMaster() || Env.getCurrentHeartbeatMgr().getMasterEpoch() != captured.epoch()
                        || env.getFeByName(request.getNodeName()) != captured.member()
                        || !captured.member().getHost().equals(request.getHost())) {
                    throw new IllegalStateException("Frontend membership or master changed");
                }
                boolean sameIdentity = captured.member().getRpcPort() == verified.getRpcPort()
                        && captured.member().getProcessUUID() == verified.getProcessUUID()
                        && Objects.equals(captured.member().getRpcPublicKey(), verified.getRpcPublicKey());
                if (captured.member().getRpcIdentityVersion() != captured.revision() && !sameIdentity) {
                    throw new IllegalStateException("Frontend identity changed");
                }
                // Repeated publications for different workers share one durable FE identity;
                // do not rewrite its journal or stale health just to acknowledge it again.
                if (!sameIdentity) {
                    Env.getCurrentHeartbeatMgr().applyFrontendHeartbeat(verified.forIdentity(
                            captured.member(), captured.revision()));
                }
                return null;
            });
            if (request.isSetBackendId()) {
                Backend backend = Env.getCurrentSystemInfo().getBackend(request.getBackendId());
                if (backend == null || Env.getCurrentHeartbeatMgr().publishRpcAuthority(backend).getStatus()
                        != HbStatus.OK) {
                    return result(TStatusCode.INTERNAL_ERROR);
                }
            }
            return result(TStatusCode.OK);
        } catch (SecurityException e) {
            return result(TStatusCode.NOT_AUTHORIZED);
        } catch (Exception e) {
            LOG.warn("Cannot publish frontend RPC identity: {}", e.toString());
            return result(TStatusCode.INTERNAL_ERROR);
        }
    }

    private static TFrontendRpcRegistrationResult result(TStatusCode status) {
        return new TFrontendRpcRegistrationResult().setStatus(new TStatus(status));
    }
}
