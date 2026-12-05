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

package org.apache.doris.cloud.rpc;

import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.rpc.RpcException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.concurrent.CompletableFuture;

public class VersionHelperTest {
    @Test
    public void testReadDeadlineScopeRestoresParent() {
        long outer = System.currentTimeMillis() + 5000;
        Assertions.assertEquals(Long.MAX_VALUE, VersionReadDeadline.currentReadDeadline());
        VersionReadDeadline.withReadDeadline(outer, () -> {
            Assertions.assertEquals(outer, VersionReadDeadline.currentReadDeadline());
            VersionReadDeadline.withReadDeadline(outer + 100, () -> {
                Assertions.assertEquals(outer, VersionReadDeadline.currentReadDeadline());
                return null;
            });
            Assertions.assertThrows(IllegalStateException.class,
                    () -> VersionReadDeadline.withReadDeadline(outer - 100, () -> {
                        Assertions.assertEquals(outer - 100, VersionReadDeadline.currentReadDeadline());
                        throw new IllegalStateException("test failure");
                    }));
            Assertions.assertEquals(outer, VersionReadDeadline.currentReadDeadline());
            return null;
        });
        Assertions.assertEquals(Long.MAX_VALUE, VersionReadDeadline.currentReadDeadline());
    }

    @Test
    public void testScopedDeadlineReachesNormalVersionHelperCall() throws RpcException {
        Cloud.GetVersionRequest request = Cloud.GetVersionRequest.newBuilder().build();
        Cloud.GetVersionResponse response = Cloud.GetVersionResponse.newBuilder()
                .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(Cloud.MetaServiceCode.OK)).build();
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        long deadline = System.currentTimeMillis() + 5000;
        Mockito.when(proxy.getVisibleVersionAsync(request, deadline))
                .thenReturn(CompletableFuture.completedFuture(response));
        try (MockedStatic<MetaServiceProxy> mockedProxy = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedProxy.when(MetaServiceProxy::getInstance).thenReturn(proxy);
            VersionReadDeadline.withReadDeadline(deadline, () -> {
                Assertions.assertSame(response, Assertions.assertDoesNotThrow(
                        () -> VersionHelper.getVersionFromMeta(request)));
                return null;
            });
            Mockito.verify(proxy).getVisibleVersionAsync(request, deadline);
            Mockito.verifyNoMoreInteractions(proxy);
        }
    }

    @Test
    public void testForegroundVersionReadUsesAbsoluteDeadline() throws RpcException {
        Cloud.GetVersionRequest request = Cloud.GetVersionRequest.newBuilder().build();
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        CompletableFuture<Cloud.GetVersionResponse> pending = new CompletableFuture<>();
        Mockito.when(proxy.getVisibleVersionAsync(Mockito.eq(request), Mockito.anyLong())).thenReturn(pending);
        try (MockedStatic<MetaServiceProxy> mockedProxy = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedProxy.when(MetaServiceProxy::getInstance).thenReturn(proxy);
            long deadline = System.currentTimeMillis() + 1000;
            Assertions.assertThrows(VersionHelper.VersionReadTimeoutException.class,
                    () -> VersionHelper.getVersionFromMetaBefore(request, deadline));
            Mockito.verify(proxy).getVisibleVersionAsync(request, deadline);
            Assertions.assertThrows(VersionHelper.VersionReadTimeoutException.class,
                    () -> VersionHelper.getVersionFromMetaBefore(request, 0));
            Mockito.verifyNoMoreInteractions(proxy);
        }
    }

    @Test
    public void testGetVisibleVersionUsesSpecifiedMaxAttempts() throws RpcException {
        Cloud.GetVersionRequest request = Cloud.GetVersionRequest.newBuilder().build();
        Cloud.GetVersionResponse failedResponse = Cloud.GetVersionResponse.newBuilder()
                .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                        .setCode(Cloud.MetaServiceCode.KV_TXN_GET_ERR))
                .build();
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        Mockito.when(proxy.getVisibleVersionAsync(request))
                .thenReturn(CompletableFuture.completedFuture(failedResponse));

        try (MockedStatic<MetaServiceProxy> mockedProxy = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedProxy.when(MetaServiceProxy::getInstance).thenReturn(proxy);

            Assertions.assertThrows(RpcException.class, () -> VersionHelper.getVisibleVersion(request, 3));
        }

        Mockito.verify(proxy, Mockito.times(3)).getVisibleVersionAsync(request);
    }

    @Test
    public void testGetVisibleVersionStopsOnVersionNotFound() throws RpcException {
        Cloud.GetVersionRequest request = Cloud.GetVersionRequest.newBuilder().build();
        Cloud.GetVersionResponse notFoundResponse = Cloud.GetVersionResponse.newBuilder()
                .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                        .setCode(Cloud.MetaServiceCode.VERSION_NOT_FOUND))
                .build();
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        Mockito.when(proxy.getVisibleVersionAsync(request))
                .thenReturn(CompletableFuture.completedFuture(notFoundResponse));

        try (MockedStatic<MetaServiceProxy> mockedProxy = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedProxy.when(MetaServiceProxy::getInstance).thenReturn(proxy);

            Assertions.assertSame(notFoundResponse, VersionHelper.getVisibleVersion(request, 3));
        }

        Mockito.verify(proxy).getVisibleVersionAsync(request);
    }
}
