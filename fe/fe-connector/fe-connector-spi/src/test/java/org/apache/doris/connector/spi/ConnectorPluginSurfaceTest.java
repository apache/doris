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

package org.apache.doris.connector.spi;

import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.handle.ConnectorWriteHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartition;
import org.apache.doris.connector.spi.mvcc.ConnectorSnapshotStatistics;
import org.apache.doris.connector.spi.mvcc.ConnectorSnapshotStatistics.ColumnNdv;
import org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ConnectorVectorSearch;
import org.apache.doris.connector.spi.scan.ScanNodePropertyKeys;
import org.apache.doris.connector.spi.search.ConnectorSearch;
import org.apache.doris.connector.spi.search.ConnectorSearchFilter;
import org.apache.doris.connector.spi.search.ConnectorSearchFunction;
import org.apache.doris.connector.spi.search.ConnectorSearchLazyMaterialization;
import org.apache.doris.connector.spi.search.ConnectorSearchOps;
import org.apache.doris.connector.spi.search.ConnectorSearchRequest;
import org.apache.doris.connector.spi.write.ConnectorChangelogMode;
import org.apache.doris.connector.spi.write.ConnectorRowLevelDmlRequest;
import org.apache.doris.connector.spi.write.ConnectorWritePlanProvider;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeSet;

/**
 * Freezes the CONNECTOR plugin API surface, so that changing it cannot happen without also deciding the
 * version consequence.
 *
 * <p><b>Why this exists.</b> Every method here has a default body or is implemented by eight shipped connectors,
 * and public capability enum constants are referenced directly by plugin bytecode. The compiler forces nothing
 * on a plugin author and nothing fails when either surface quietly changes. The plugin API version in
 * {@code <connector.plugin.api.version>} is the contract that says which FE a given plugin may load into,
 * and the rule attached to it is blunt: <em>any</em> change to the surface below — adding a type, method, or
 * enum constant or engine-read property key just as much as removing or re-signing one — is a MAJOR change.
 * No unit test can prove somebody bumped the property (a test sees only the current state, never the delta),
 * so this is a speed bump, not a
 * gate: it makes the change visible in review, in the same commit, with the reason spelled out in the
 * failure message.
 *
 * <p><b>Regenerating.</b> Run this test, copy the "actual" block out of the failure message into
 * {@code src/test/resources/connector-plugin-surface.txt}, and bump the major of {@code connector.plugin.api.version} in
 * {@code fe/fe-connector/pom.xml} in the SAME commit.
 *
 * <p>{@code Plugin} / {@code PluginFactory} / {@code PluginContext} from fe-extension-spi are frozen here
 * too. They are loaded parent-first for every family (see
 * {@code ChildFirstClassLoader.DEFAULT_PARENT_FIRST_PACKAGES}), so a change to them breaks all five plugin
 * kinds at once — but it does not turn all five baselines red at once, and waiting for four more red tests
 * is the wrong way to read one. This renderer records erased signatures: no declaration kind, no
 * constructors, no modifiers, no type parameters. A method signature changing does turn all five red;
 * a {@code final} removed from {@code PluginContext}, a constructor added to it, or one of its type
 * parameters changed shows up in the AUTHORIZATION baseline alone, which is the only renderer that records
 * those. Until this one records what that one does, treat a change to a shared type as a five-family bump by
 * reading the change. See {@code fe/fe-authorization/AGENTS.md}, obligation 1.
 *
 * <p>Signatures are recorded with their return type, unlike the older
 * {@code connector-metadata-methods.txt} baseline: a changed return type is a MAJOR change by the same
 * definition, and a name-and-parameters-only record cannot see it.
 */
public class ConnectorPluginSurfaceTest {

    private static final String BASELINE_RESOURCE = "/connector-plugin-surface.txt";

    @Test
    public void connectorApiMajorTracksTheRecordedSurfaceChange() throws IOException {
        Properties version = new Properties();
        try (InputStream in = ConnectorProvider.class.getResourceAsStream(
                "/META-INF/doris/connector-plugin-api-version.properties")) {
            Assertions.assertNotNull(in, "missing connector plugin API version resource");
            version.load(in);
        }
        // Major 56 adds snapshot-scoped range partition row estimates.
        Assertions.assertEquals("56.0", version.getProperty("api.version"));
    }

    @Test
    public void mvccPartitionKeepsPublicConstructors() throws NoSuchMethodException {
        Class<ConnectorMvccPartition> type = ConnectorMvccPartition.class;
        type.getConstructor(String.class, List.class, List.class, long.class);
        type.getConstructor(String.class, List.class, List.class, long.class, long.class);
    }

    @Test
    public void snapshotStatisticsKeepPublicConstructionAndFieldIdLookup() throws ReflectiveOperationException {
        Class<ConnectorSnapshotStatistics> type = ConnectorSnapshotStatistics.class;
        type.getConstructor(long.class, Map.class);
        ColumnNdv.class.getConstructor(long.class, long.class);
        Field empty = type.getField("EMPTY");
        Assertions.assertEquals(type, empty.getType());
        Assertions.assertTrue(Modifier.isStatic(empty.getModifiers()) && Modifier.isFinal(empty.getModifiers()));
        Assertions.assertEquals(new ConnectorSnapshotStatistics(-1, Map.of()), empty.get(null));

        // Erased signatures cannot detect a change from stable integer field IDs to names.
        ParameterizedType map = (ParameterizedType) type.getMethod("columnNdvs").getGenericReturnType();
        Assertions.assertEquals(Map.class, map.getRawType());
        Assertions.assertArrayEquals(new Class<?>[] {Integer.class, ColumnNdv.class}, map.getActualTypeArguments());
    }

    @Test
    public void connectorViewDefinitionKeepsBothPublicConstructors() throws NoSuchMethodException {
        ConnectorViewDefinition.class.getConstructor(String.class, String.class, List.class);
        ConnectorViewDefinition.class.getConstructor(String.class, String.class, List.class, String.class);
    }

    /** Root entry points plus provider/handle types returned to connector plugins. */
    private static final List<Class<?>> FROZEN_TYPES = Arrays.asList(
            ConnectorTaskScheduler.class,
            DiagnosticException.class,
            ConnectorTableNotFoundException.class,
            ConnectorProvider.class,
            ConnectorFileSource.class,
            ConnectorFileSourceOps.class,
            ConnectorSearchOps.class,
            ConnectorSearchRequest.class,
            ConnectorSearch.class,
            ConnectorSearchFilter.class,
            ConnectorSearchFunction.class,
            org.apache.doris.connector.spi.index.ConnectorIndexOps.class,
            org.apache.doris.connector.spi.index.ConnectorIndex.class,
            org.apache.doris.connector.spi.metadatatable.ConnectorMetadataTableOps.class,
            org.apache.doris.connector.spi.metadatatable.ConnectorMetadataTableFunction.class,
            ConnectorSecuritySurface.class,
            ConnectorContext.class,
            ConnectorStorageContext.class,
            ConnectorSession.class,
            ConnectorStatementScope.class,
            ConnectorStatementScopes.class,
            Connector.class,
            SiblingConnector.class,
            org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest.class,
            org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest.Builder.class,
            ConnectorColumnHandle.class,
            ConnectorColumn.class,
            ConnectorViewOps.class,
            ConnectorViewDefinition.class,
            ConnectorViewMetadata.class,
            ConnectorViewMetadata.Representation.class,
            ConnectorViewMetadata.Version.class,
            ConnectorViewDialectChange.class,
            ConnectorType.class,
            ConnectorTableSchema.class,
            ConnectorTableSchema.Delegation.class,
            org.apache.doris.connector.spi.procedure.ConnectorRewriteGroup.class,
            ConnectorMvccPartition.class,
            org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot.class,
            ConnectorSnapshotStatistics.class,
            ColumnNdv.class,
            org.apache.doris.connector.spi.mvcc.ConnectorSqlCacheVersion.class,
            org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot.Builder.class,
            ConnectorScanPlanProvider.class,
            org.apache.doris.connector.spi.scan.ConnectorScanRange.class,
            ConnectorScanRequest.class,
            ConnectorVectorSearch.class,
            ConnectorScanRequest.Builder.class,
            org.apache.doris.connector.spi.scan.ConnectorScanContext.class,
            ConnectorWriteHandle.class,
            org.apache.doris.connector.spi.handle.ConnectorTransaction.class,
            ConnectorChangelogMode.class,
            ConnectorRowLevelDmlRequest.class,
            org.apache.doris.connector.spi.write.ConnectorWriteDistribution.class,
            ConnectorWritePlanProvider.class,
            org.apache.doris.extension.spi.Plugin.class,
            org.apache.doris.extension.spi.PluginFactory.class,
            org.apache.doris.extension.spi.PluginContext.class,
            org.apache.doris.connector.spi.scan.ConnectorSplitSource.class);

    /** Public enum constants linked directly by connector plugin bytecode. */
    private static final List<Class<? extends Enum<?>>> FROZEN_ENUM_TYPES =
            Arrays.asList(ConnectorCapability.class, ConnectorTaskScheduler.Stage.class,
                    ConnectorSearchFunction.class, ConnectorSearchLazyMaterialization.class,
                    ConnectorSearchFilter.Placement.class,
                    ConnectorViewMetadata.Kind.class,
                    ConnectorViewDialectChange.Operation.class,
                    org.apache.doris.connector.spi.write.ConnectorRowChangeStyle.class,
                    org.apache.doris.connector.spi.write.ConnectorWriteDistribution.Mode.class,
                    org.apache.doris.connector.spi.write.ConnectorWriteDistribution.WriterAssignment.class);

    @Test
    public void pluginApiSurfaceMatchesRecordedBaseline() throws IOException, IllegalAccessException {
        TreeSet<String> actual = renderSurface();
        TreeSet<String> expected = readBaseline();

        TreeSet<String> missing = new TreeSet<>(expected);
        missing.removeAll(actual);
        TreeSet<String> added = new TreeSet<>(actual);
        added.removeAll(expected);

        Assertions.assertTrue(missing.isEmpty() && added.isEmpty(),
                "The CONNECTOR plugin API surface changed.\n"
                        + "  gone from the baseline (removed, renamed, or re-signed): " + missing + "\n"
                        + "  new since the baseline: " + added + "\n"
                        + "THIS IS A MAJOR CHANGE - the same commit that refreshes src/test/resources"
                        + BASELINE_RESOURCE + " must increment the major of <connector.plugin.api.version>"
                        + " in fe/fe-connector/pom.xml (and zero its minor).\n"
                        + "Full actual surface:\n" + String.join("\n", actual));
    }

    /**
     * One line per method reachable on a frozen type, keyed by that type rather than by the interface that
     * happens to declare it: what matters is what a plugin can call on the type it was handed, so moving a
     * default method up or down a super-interface chain is not by itself a surface change.
     */
    private static TreeSet<String> renderSurface() throws IllegalAccessException {
        TreeSet<String> rendered = new TreeSet<>();
        // String constants are inlined into plugins, so both their names and wire values are API surface.
        for (Field field : ScanNodePropertyKeys.class.getFields()) {
            Assertions.assertEquals(String.class, field.getType());
            Assertions.assertTrue(Modifier.isStatic(field.getModifiers()) && Modifier.isFinal(field.getModifiers()));
            rendered.add(ScanNodePropertyKeys.class.getName() + "#field:" + field.getName()
                    + ":" + field.getType().getTypeName() + "=" + field.get(null));
        }
        for (Class<? extends Enum<?>> frozen : FROZEN_ENUM_TYPES) {
            for (Enum<?> constant : frozen.getEnumConstants()) {
                rendered.add(frozen.getName() + "#enum:" + constant.name());
            }
        }
        for (Class<?> frozen : FROZEN_TYPES) {
            for (Method m : frozen.getMethods()) {
                // What every class or every enum has is no part of the plugin API.
                if (m.isSynthetic() || m.getDeclaringClass() == Object.class || m.getDeclaringClass() == Enum.class) {
                    continue;
                }
                StringBuilder sb = new StringBuilder(frozen.getName()).append('#')
                        .append(m.getName()).append('(');
                Class<?>[] params = m.getParameterTypes();
                for (int i = 0; i < params.length; i++) {
                    if (i > 0) {
                        sb.append(',');
                    }
                    sb.append(params[i].getTypeName());
                }
                rendered.add(sb.append("):").append(m.getReturnType().getTypeName()).toString());
            }
        }
        return rendered;
    }

    private static TreeSet<String> readBaseline() throws IOException {
        TreeSet<String> baseline = new TreeSet<>();
        try (InputStream in = ConnectorPluginSurfaceTest.class.getResourceAsStream(BASELINE_RESOURCE)) {
            Assertions.assertNotNull(in, "missing test resource " + BASELINE_RESOURCE);
            BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
            String line;
            while ((line = reader.readLine()) != null) {
                if (!line.trim().isEmpty()) {
                    baseline.add(line.trim());
                }
            }
        }
        return baseline;
    }
}
