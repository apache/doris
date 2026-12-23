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

package org.apache.doris.jdbc;

import org.apache.doris.common.jni.vec.ColumnType;
import org.apache.doris.common.jni.vec.ColumnValueConverter;

import com.zaxxer.hikari.HikariDataSource;

import java.sql.SQLException;

/** A connection probe owns a one-shot pool, never a cached reader or writer pool. */
public class JdbcConnectionTester extends BaseJdbcExecutor {
    public JdbcConnectionTester(byte[] thriftParams) throws Exception {
        super(thriftParams, true);
    }

    @Override
    protected void setJdbcDriverSystemProperties() {
        super.setJdbcDriverSystemProperties();
        System.setProperty("com.mysql.cj.disableAbandonedConnectionCleanup", "true");
    }

    @Override
    protected void setValidationQuery(HikariDataSource ds) {
        switch (config.getTableType()) {
            case ORACLE:
            case OCEANBASE_ORACLE:
                ds.setConnectionTestQuery("SELECT 1 FROM dual");
                break;
            case DB2:
                ds.setConnectionTestQuery("select 1 from sysibm.sysdummy1");
                break;
            default:
                super.setValidationQuery(ds);
        }
    }

    @Override
    protected ColumnValueConverter getOutputConverter(ColumnType columnType, String replaceString) {
        throw new UnsupportedOperationException("Connection probes do not materialize rows");
    }

    @Override
    protected Object getColumnValue(int columnIndex, ColumnType type, String[] replaceStringList)
            throws SQLException {
        throw new SQLException("Connection probes do not materialize rows");
    }
}
