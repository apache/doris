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

package org.apache.doris.iceberg;

import org.apache.doris.common.classloader.ThreadClassLoaderContext;
import org.apache.doris.common.jni.JniScanner;
import org.apache.doris.common.jni.vec.ColumnType;
import org.apache.doris.common.jni.vec.ColumnValue;
import org.apache.doris.common.security.authentication.PreExecutionAuthenticator;
import org.apache.doris.common.security.authentication.PreExecutionAuthenticatorCache;

import com.google.common.base.Preconditions;
import com.google.common.io.Closer;
import org.apache.iceberg.DorisMetadataTaskFileIO;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StructType;
import org.apache.iceberg.util.SerializationUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.stream.Collectors;

/**
 * JniScanner to read Iceberg SysTables
 */
public class IcebergSysTableJniScanner extends JniScanner {
    private static final Logger LOG = LoggerFactory.getLogger(IcebergSysTableJniScanner.class);
    private static final String HADOOP_OPTION_PREFIX = "hadoop.";
    private final ClassLoader classLoader;
    private final PreExecutionAuthenticator preExecutionAuthenticator;
    private final FileScanTask scanTask;
    private final FileIO fileIO;
    private final List<SelectedField> fields;
    private final String timezone;
    private CloseableIterator<StructLike> reader;
    private volatile boolean closed;

    public IcebergSysTableJniScanner(int batchSize, Map<String, String> params) {
        this.classLoader = this.getClass().getClassLoader();
        String serializedSplitParams = params.get("serialized_split");
        Preconditions.checkArgument(serializedSplitParams != null && !serializedSplitParams.isEmpty(),
                "serialized_split should not be empty");
        this.scanTask = SerializationUtil.deserializeFromBase64(serializedSplitParams);
        // Deserialization gives this scanner its own FileIO; closing it must never retire FE's cached owner.
        this.fileIO = DorisMetadataTaskFileIO.fileIO(scanTask);
        try {
            String requiredFieldsParam = params.get("required_fields");
            Preconditions.checkArgument(requiredFieldsParam != null && !requiredFieldsParam.isEmpty(),
                    "required_fields should not be empty");
            String[] requiredFields = requiredFieldsParam.split(",");
            this.fields = selectSchema(scanTask.schema().asStruct(), requiredFields);
            this.timezone = params.getOrDefault("time_zone", TimeZone.getDefault().getID());
            Map<String, String> hadoopOptionParams = params.entrySet().stream()
                    .filter(kv -> kv.getKey().startsWith(HADOOP_OPTION_PREFIX))
                    .collect(Collectors.toMap(
                            entry -> entry.getKey().substring(HADOOP_OPTION_PREFIX.length()), Map.Entry::getValue));
            this.preExecutionAuthenticator = PreExecutionAuthenticatorCache.getAuthenticator(hadoopOptionParams);
            String requiredTypesParam = params.get("required_types");
            Preconditions.checkArgument(requiredTypesParam != null && !requiredTypesParam.isEmpty(),
                    "required_types should not be empty");
            ColumnType[] requiredTypes = parseRequiredTypes(requiredTypesParam.split("#"), requiredFields);
            initTableInfo(requiredTypes, requiredFields, batchSize);
        } catch (RuntimeException | Error failure) {
            closeOnFailure(failure);
            throw failure;
        }
    }

    @Override
    public synchronized void open() throws IOException {
        if (closed) {
            throw new IOException("Metadata scanner is closed");
        }
        try (ThreadClassLoaderContext ignored = new ThreadClassLoaderContext(classLoader)) {
            openReader();
        }
    }

    private void openReader() throws IOException {
        try {
            try (ThreadClassLoaderContext ignored = new ThreadClassLoaderContext(classLoader)) {
                preExecutionAuthenticator.execute(() -> {
                    // execute FileScanTask to get rows
                    reader = scanTask.asDataTask().rows().iterator();
                    return null;
                });
            }
        } catch (Exception e) {
            closeOnFailure(e);
            String msg = String.format("Failed to open scan task: %s", scanTask);
            LOG.error(msg, e);
            throw new IOException(msg, e);
        } catch (Error e) {
            closeOnFailure(e);
            throw e;
        }
    }

    @Override
    protected int getNext() throws IOException {
        CloseableIterator<StructLike> activeReader = reader;
        if (closed || activeReader == null) {
            throw new IOException("Metadata scanner is not open");
        }
        try (ThreadClassLoaderContext ignored = new ThreadClassLoaderContext(classLoader)) {
            int rows = 0;
            long startAppendDataTime = System.nanoTime();
            while (rows < getBatchSize()) {
                if (!activeReader.hasNext()) {
                    break;
                }
                StructLike row = activeReader.next();
                for (int i = 0; i < fields.size(); i++) {
                    SelectedField field = fields.get(i);
                    Object value = row.get(field.sourceIndex, field.field.type().typeId().javaClass());
                    ColumnValue columnValue = new IcebergSysTableColumnValue(value, timezone);
                    appendData(i, columnValue);
                }
                rows++;
            }
            appendDataTime += System.nanoTime() - startAppendDataTime;
            return rows;
        } catch (RuntimeException | Error failure) {
            closeOnFailure(failure);
            throw failure;
        }
    }

    @Override
    public void close() throws IOException {
        closeResources();
    }

    private synchronized void closeResources() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        try (ThreadClassLoaderContext ignored = new ThreadClassLoaderContext(classLoader);
                Closer closer = Closer.create()) {
            // Close the iterator before its owner, even if either close fails. GCSFileIO.close also
            // cancels credential-refresh futures which would otherwise retain completed split state.
            closer.register(fileIO);
            closer.register(reader);
            reader = null;
        }
    }

    private void closeOnFailure(Throwable failure) {
        try {
            // Constructor failures must not dispatch to a subclass before its fields are initialized.
            closeResources();
        } catch (IOException | RuntimeException | Error closeFailure) {
            if (failure != closeFailure) {
                failure.addSuppressed(closeFailure);
            }
        }
    }

    private static List<SelectedField> selectSchema(StructType schema, String[] requiredFields) {
        List<NestedField> schemaFields = schema.fields();
        List<SelectedField> selectedFields = new ArrayList<>();
        for (String requiredField : requiredFields) {
            NestedField field = schema.field(requiredField);
            if (field == null) {
                throw new IllegalArgumentException("RequiredField " + requiredField + " not found in schema");
            }
            int sourceIndex = schemaFields.indexOf(field);
            if (sourceIndex < 0) {
                throw new IllegalArgumentException(
                        "RequiredField " + requiredField + " not found in source schema fields");
            }
            selectedFields.add(new SelectedField(sourceIndex, field));
        }
        return selectedFields;
    }

    private static final class SelectedField {
        private final int sourceIndex;
        private final NestedField field;

        private SelectedField(int sourceIndex, NestedField field) {
            this.sourceIndex = sourceIndex;
            this.field = field;
        }
    }

    private static ColumnType[] parseRequiredTypes(String[] typeStrings, String[] requiredFields) {
        // Validate before JNI setup: a failed constructor must still release the deserialized task owner.
        Preconditions.checkArgument(typeStrings.length == requiredFields.length,
                "required_types size %s does not match required_fields size %s",
                typeStrings.length, requiredFields.length);
        ColumnType[] requiredTypes = new ColumnType[typeStrings.length];
        for (int i = 0; i < typeStrings.length; i++) {
            String type = typeStrings[i];
            ColumnType parsedType = ColumnType.parseType(requiredFields[i], type);
            if (parsedType.isUnsupported()) {
                throw new IllegalArgumentException("Unsupported type " + type + " for field " + requiredFields[i]);
            }
            requiredTypes[i] = parsedType;
        }
        return requiredTypes;
    }
}
