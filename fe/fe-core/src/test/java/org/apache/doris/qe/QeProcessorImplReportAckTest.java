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

import org.apache.doris.common.Status;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.thrift.TIcebergCommitData;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TPaimonCommitMessage;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.thrift.TReportExecStatusParams;
import org.apache.doris.thrift.TReportExecStatusResult;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.CommitDataSerializer;
import org.apache.doris.transaction.PluginDrivenTransactionManager;
import org.apache.doris.transaction.Transaction;

import com.google.common.cache.Cache;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.Collections;

class QeProcessorImplReportAckTest {
    private TUniqueId registeredQueryId;

    @AfterEach
    void cleanup() {
        if (registeredQueryId != null) {
            QeProcessorImpl.INSTANCE.unregisterQuery(registeredQueryId);
        }
    }

    @Test
    void rejectsExternalReportWithoutCoordinator() {
        TReportExecStatusResult result = report(params(new TUniqueId(12345, 1)));

        Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, result.getStatus().getStatusCode());
        Assertions.assertFalse(result.isExternalFileCommitDataAccepted());
    }

    @Test
    void rejectsPaimonReportWithoutCoordinator() {
        TReportExecStatusParams params = params(new TUniqueId(12345, 6));
        params.unsetIcebergCommitDatas();
        params.setPaimonCommitMessages(Collections.singletonList(
                new TPaimonCommitMessage().setPayload(new byte[] {1})));

        TReportExecStatusResult result = report(params);

        Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, result.getStatus().getStatusCode());
        Assertions.assertFalse(result.isExternalFileCommitDataAccepted());
    }

    @Test
    void rejectsExternalReportWhenHandlerThrows() throws Exception {
        TUniqueId queryId = new TUniqueId(12345, 2);
        Coordinator coordinator = register(queryId);
        Mockito.doThrow(new RuntimeException("injected acceptance failure"))
                .when(coordinator).updateFragmentExecStatus(Mockito.any());

        TReportExecStatusResult result = report(params(queryId));

        Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, result.getStatus().getStatusCode());
        Assertions.assertFalse(result.isExternalFileCommitDataAccepted());
        // BE drops the files of a rejected final report, so the statement must fail instead of waiting.
        Status cancelReason = verifyCancelled(coordinator);
        Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, cancelReason.getErrorCode());
        Assertions.assertTrue(cancelReason.getErrorMsg().contains("injected acceptance failure"));
    }

    @Test
    void latePaimonReportThroughFinishedEngineTransactionIsRejected() throws Exception {
        ConnectorTransaction connector = Mockito.mock(ConnectorTransaction.class);
        Mockito.when(connector.getTransactionId()).thenReturn(90007L);
        PluginDrivenTransactionManager manager = new PluginDrivenTransactionManager();
        long transactionId = manager.begin(connector);
        Transaction inFlightTransaction = manager.getTransaction(transactionId);
        manager.rollback(transactionId);
        TUniqueId queryId = new TUniqueId(12345, 9);
        Coordinator coordinator = register(queryId);
        Mockito.when(coordinator.updateFragmentExecStatus(Mockito.any())).thenAnswer(invocation -> {
            CommitDataSerializer.feed(inFlightTransaction, (TReportExecStatusParams) invocation.getArgument(0));
            return true;
        });
        TReportExecStatusParams params = params(queryId);
        params.unsetIcebergCommitDatas();
        params.setPaimonCommitMessages(Collections.singletonList(
                new TPaimonCommitMessage().setPayload(new byte[] {1})));

        TReportExecStatusResult result = report(params);

        Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, result.getStatus().getStatusCode());
        Assertions.assertFalse(result.isExternalFileCommitDataAccepted());
        Mockito.verify(connector, Mockito.never()).addCommitData(Mockito.any());
        Mockito.verify(connector).rollback();
        Assertions.assertTrue(verifyCancelled(coordinator).getErrorMsg().contains("already finished"));
    }

    @Test
    void rejectsExternalReportWhenHandlerDoesNotAcceptIt() throws Exception {
        TUniqueId queryId = new TUniqueId(12345, 4);
        Coordinator coordinator = register(queryId);

        TReportExecStatusResult result = report(params(queryId));

        Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, result.getStatus().getStatusCode());
        Assertions.assertFalse(result.isExternalFileCommitDataAccepted());
        Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, verifyCancelled(coordinator).getErrorCode());
    }

    @Test
    void acceptedExternalReportDoesNotCancelCoordinator() throws Exception {
        TUniqueId queryId = new TUniqueId(12345, 8);
        Coordinator coordinator = register(queryId);
        Mockito.when(coordinator.updateFragmentExecStatus(Mockito.any())).thenReturn(true);

        TReportExecStatusResult result = report(params(queryId));

        Assertions.assertTrue(result.isExternalFileCommitDataAccepted());
        Mockito.verify(coordinator, Mockito.never()).cancel(Mockito.any());
    }

    @Test
    void retriesAcceptedExternalReportAfterCoordinatorRemoval() throws Exception {
        TUniqueId queryId = new TUniqueId(12345, 3);
        Coordinator coordinator = register(queryId);
        Mockito.when(coordinator.updateFragmentExecStatus(Mockito.any())).thenReturn(true);
        TReportExecStatusParams params = params(queryId);

        TReportExecStatusResult first = report(params);
        QeProcessorImpl.INSTANCE.unregisterQuery(queryId);
        registeredQueryId = null;
        TReportExecStatusResult retry = report(params);

        Assertions.assertTrue(first.isExternalFileCommitDataAccepted());
        Assertions.assertTrue(retry.isExternalFileCommitDataAccepted());
        Assertions.assertEquals(TStatusCode.OK, retry.getStatus().getStatusCode());
        Mockito.verify(coordinator, Mockito.times(1)).updateFragmentExecStatus(params);
    }

    @Test
    void retriesAcceptedPaimonReportAfterCoordinatorRemoval() throws Exception {
        TUniqueId queryId = new TUniqueId(12345, 7);
        Coordinator coordinator = register(queryId);
        Mockito.when(coordinator.updateFragmentExecStatus(Mockito.any())).thenReturn(true);
        TReportExecStatusParams params = params(queryId);
        params.unsetIcebergCommitDatas();
        params.setPaimonCommitMessages(Collections.singletonList(
                new TPaimonCommitMessage().setPayload(new byte[] {1})));

        TReportExecStatusResult first = report(params);
        QeProcessorImpl.INSTANCE.unregisterQuery(queryId);
        registeredQueryId = null;
        TReportExecStatusResult retry = report(params);

        Assertions.assertTrue(first.isExternalFileCommitDataAccepted());
        Assertions.assertTrue(retry.isExternalFileCommitDataAccepted());
        Assertions.assertEquals(TStatusCode.OK, retry.getStatus().getStatusCode());
        Mockito.verify(coordinator, Mockito.times(1)).updateFragmentExecStatus(params);
    }

    @Test
    void evictedAcceptanceTokenRejectsRetryAfterCoordinatorRemoval() throws Exception {
        TUniqueId queryId = new TUniqueId(12345, 5);
        Coordinator coordinator = register(queryId);
        Mockito.when(coordinator.updateFragmentExecStatus(Mockito.any())).thenReturn(true);
        TReportExecStatusParams params = params(queryId);

        TReportExecStatusResult first = report(params);
        QeProcessorImpl.INSTANCE.unregisterQuery(queryId);
        registeredQueryId = null;
        acceptedExternalFileReports().invalidateAll();
        TReportExecStatusResult retry = report(params);

        Assertions.assertTrue(first.isExternalFileCommitDataAccepted());
        Assertions.assertFalse(retry.isExternalFileCommitDataAccepted());
        Assertions.assertEquals(TStatusCode.INTERNAL_ERROR, retry.getStatus().getStatusCode());
        Mockito.verify(coordinator, Mockito.times(1)).updateFragmentExecStatus(params);
    }

    private Coordinator register(TUniqueId queryId) throws Exception {
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        Mockito.when(coordinator.getQueryOptions()).thenReturn(new TQueryOptions());
        QeProcessorImpl.INSTANCE.registerQuery(queryId, new QeProcessorImpl.QueryInfo(coordinator));
        registeredQueryId = queryId;
        return coordinator;
    }

    private static Status verifyCancelled(Coordinator coordinator) {
        ArgumentCaptor<Status> reason = ArgumentCaptor.forClass(Status.class);
        Mockito.verify(coordinator, Mockito.times(1)).cancel(reason.capture());
        return reason.getValue();
    }

    private static TReportExecStatusParams params(TUniqueId queryId) {
        return new TReportExecStatusParams()
                .setQueryId(queryId)
                .setFragmentId(7)
                .setBackendId(9)
                .setDone(true)
                .setStatus(new TStatus(TStatusCode.OK))
                .setIcebergCommitDatas(Collections.<TIcebergCommitData>emptyList());
    }

    private static TReportExecStatusResult report(TReportExecStatusParams params) {
        return QeProcessorImpl.INSTANCE.reportExecStatus(params, new TNetworkAddress("127.0.0.1", 9050));
    }

    @SuppressWarnings("unchecked")
    private static Cache<String, Boolean> acceptedExternalFileReports() throws Exception {
        Field field = QeProcessorImpl.class.getDeclaredField("acceptedExternalFileReports");
        field.setAccessible(true);
        return (Cache<String, Boolean>) field.get(QeProcessorImpl.INSTANCE);
    }
}
