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

import org.apache.doris.thrift.TStatusCode;

import com.google.common.base.Strings;
import io.grpc.Status;

import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;

public class RpcException extends Exception {

    private String host;

    public RpcException(String host, String message) {
        super(message);
        this.host = host;
    }

    public RpcException(String host, String message, Exception e) {
        super(message, e);
        this.host = host;
    }

    public static final class AuthorityException extends RuntimeException {
        public AuthorityException(String message) {
            super(message);
        }

        public AuthorityException(Exception cause) {
            super("Frontend authority publication failed", cause);
        }
    }

    public static TStatusCode classifyFailure(Throwable failure) {
        // FE publication failures must not evict a healthy BE channel, even when
        // their cause is a transport error from contacting the master FE.
        boolean authorityFailure = false;
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            authorityFailure |= cause instanceof AuthorityException;
            if (cause instanceof TimeoutException) {
                return TStatusCode.TIMEOUT;
            }
            if (cause instanceof RejectedExecutionException) {
                return TStatusCode.INTERNAL_ERROR;
            }
        }
        if (Status.fromThrowable(failure).getCode() == Status.Code.DEADLINE_EXCEEDED) {
            return TStatusCode.TIMEOUT;
        }
        return authorityFailure ? TStatusCode.INTERNAL_ERROR : TStatusCode.THRIFT_RPC_ERROR;
    }

    @Override
    public String getMessage() {
        if (Strings.isNullOrEmpty(host)) {
            return super.getMessage();
        }
        return super.getMessage() + ", host: " + host;
    }
}
