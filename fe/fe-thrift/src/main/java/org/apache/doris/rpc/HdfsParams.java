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

import org.apache.doris.thrift.THdfsConf;
import org.apache.doris.thrift.THdfsParams;

import java.util.ArrayList;
import java.util.Map;

/** Converts the shared backend storage properties into HDFS wire parameters. */
public final class HdfsParams {
    private HdfsParams() {
    }

    public static THdfsParams fromProperties(Map<String, String> properties) {
        THdfsParams params = new THdfsParams();
        params.setHdfsConf(new ArrayList<>());
        for (Map.Entry<String, String> property : properties.entrySet()) {
            String key = property.getKey();
            String value = property.getValue();
            if (key.equalsIgnoreCase("fs.defaultFS")) {
                params.setFsName(value);
            } else if (key.equalsIgnoreCase("root_path")) {
                params.setRootPath(value);
            } else if (key.equalsIgnoreCase("hadoop.username")) {
                params.setUser(value);
            } else if (key.equalsIgnoreCase("hadoop.kerberos.principal")) {
                params.setHdfsKerberosPrincipal(value);
            } else if (key.equalsIgnoreCase("hadoop.kerberos.keytab")) {
                params.setHdfsKerberosKeytab(value);
            } else {
                params.addToHdfsConf(new THdfsConf(key, value));
            }
        }
        return params;
    }
}
