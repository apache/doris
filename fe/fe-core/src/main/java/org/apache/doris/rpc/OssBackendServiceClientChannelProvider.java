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

import org.apache.doris.common.Config;
import org.apache.doris.thrift.TNetworkAddress;

import io.grpc.ManagedChannel;
import io.grpc.netty.NettyChannelBuilder;
import io.netty.channel.ChannelOption;

import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

public class OssBackendServiceClientChannelProvider implements BackendServiceClientChannelProvider {
    @Override
    public ManagedChannel createChannel(TNetworkAddress address, String resolvedIp, Executor executor) {
        String targetHost = (resolvedIp != null && !resolvedIp.isEmpty()) ? resolvedIp : address.getHostname();
        return NettyChannelBuilder.forAddress(targetHost, address.getPort())
                .executor(executor)
                .keepAliveTime(Config.grpc_keep_alive_second, TimeUnit.SECONDS)
                .flowControlWindow(Config.grpc_max_message_size_bytes)
                .keepAliveWithoutCalls(true)
                .withOption(ChannelOption.CONNECT_TIMEOUT_MILLIS, Config.grpc_connect_timeout_ms)
                .maxInboundMessageSize(Config.grpc_max_message_size_bytes)
                .enableRetry()
                .maxRetryAttempts(10)
                .usePlaintext()
                .build();
    }

    @Override
    public long currentConfigVersion() {
        return 0L;
    }
}
