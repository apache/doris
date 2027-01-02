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

package org.apache.doris.catalog.authorizer.ranger;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.security.alias.CredentialProvider;
import org.apache.hadoop.security.alias.CredentialProviderFactory;
import org.apache.ranger.authorization.hadoop.utils.RangerCredentialProvider;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

/**
 * Where Ranger takes the passwords of its HTTPS truststore and keystore from: a Hadoop credential store. It is
 * read only when the admin is reached over HTTPS, so a policy download over HTTP says nothing about whether the
 * Hadoop libraries this plugin ships are enough for it.
 */
public class RangerCredentialStoreTest {
    private static final String ALIAS = "sslTrustStore";

    @Test
    public void testAPasswordIsReadFromAStoreInALocalFile(@TempDir Path dir) throws Exception {
        String store = "jceks://file" + dir.resolve("ranger-ssl.jceks");
        Configuration conf = new Configuration();
        conf.set(CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH, store);
        CredentialProvider provider = CredentialProviderFactory.getProviders(conf).get(0);
        provider.createCredentialEntry(ALIAS, "changeit".toCharArray());
        provider.flush();

        Assertions.assertEquals("changeit", RangerCredentialProvider.getInstance().getCredentialString(store, ALIAS));
    }

    /**
     * A store can also be kept in HDFS (jceks://hdfs@...), and its client is found by name at run time: left out
     * of the plugin, nothing fails to compile.
     */
    @Test
    public void testTheHdfsClientIsBundled() throws Exception {
        Assertions.assertEquals("org.apache.hadoop.hdfs.DistributedFileSystem",
                FileSystem.getFileSystemClass("hdfs", new Configuration()).getName());
    }
}
