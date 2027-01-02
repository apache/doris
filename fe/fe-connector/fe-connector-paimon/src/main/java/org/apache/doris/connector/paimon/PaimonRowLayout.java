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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.spi.DorisConnectorException;

import com.github.luben.zstd.ZstdDecompressCtx;
import com.github.luben.zstd.ZstdException;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValue;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.PrimaryKeyTableUtils;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VectorType;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.StreamCorruptedException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Set;

/** Distinguish the two positional layouts of a primary-key Row file before picking a reader. */
final class PaimonRowLayout {
    // One writer fixes the layout for the entire file, but a per-write override leaves
    // the schema ID unchanged. Inspect the first block, bounded independently of file size.
    private static final int MAX_BLOCK = 8 * 1024 * 1024;
    private final byte[] chunk = new byte[64 * 1024];
    private final ByteBuffer compressed = ByteBuffer.allocateDirect(chunk.length);
    private ByteBuffer block = ByteBuffer.allocateDirect(128 * 1024).order(ByteOrder.LITTLE_ENDIAN);

    void validate(FileIO io, Path path, TableSchema schema, CoreOptions options, DataFileMeta file) {
        try (InputStream in = io.newInputStream(path); ZstdDecompressCtx decoder = new ZstdDecompressCtx()) {
            readFirstBlock(in, decoder);
            // Row v1 ends a block with one little-endian offset per row and a row count.
            if (block.remaining() < 8) {
                throw new EOFException("Truncated Row block");
            }
            int rows = block.getInt(block.limit() - 4);
            if (rows <= 0 || rows > (block.limit() - 4) / 4) {
                throw new StreamCorruptedException("Invalid Row block count");
            }
            int offsets = block.limit() - 4 - rows * 4;
            RowType values = schema.logicalRowType();
            RowType keys = PrimaryKeyTableUtils.addKeyNamePrefix(schema.logicalTrimmedPrimaryKeysType());
            // A writer may override sequence.field without changing the schema ID.
            // Only the primary key is invariant across all physical deletes.
            Set<String> requiredOnDelete = Set.copyOf(schema.primaryKeys());
            RowType full = KeyValue.schema(keys, values);
            RowType thin = KeyValue.schema(RowType.of(), values);
            // A nullable value preceding a required key can make the first record
            // fit both widths. Use the remaining offsets before declaring ambiguity.
            int start = 0;
            for (int row = 0; row < rows; row++) {
                int end = row + 1 == rows ? offsets : block.getInt(offsets + (row + 1) * 4);
                if (block.getInt(offsets) != 0 || end <= start || end > offsets) {
                    throw new StreamCorruptedException("Invalid Row record boundary");
                }
                if (!matches(full, start, end, keys.getFieldCount() + 1, requiredOnDelete)) {
                    break;
                }
                if (!matches(thin, start, end, 1, requiredOnDelete)) {
                    return;
                }
                if (row == 0 && firstKeyRulesOutThin(file, schema, full, thin)) {
                    return;
                }
                start = end;
            }
            throw new DorisConnectorException("Cannot safely read a thin or ambiguous primary-key Paimon Row "
                    + "file. Check data-file.thin-mode and rewrite the affected files.");
        } catch (IOException | ZstdException e) {
            // Leave genuinely missing or unreadable files to the SDK's scan policy.
            // Neither an ambiguous layout nor a probe limit is evidence of corruption.
            try {
                if (options.scanIgnoreLostFile() || options.scanIgnoreCorruptFile()) {
                    boolean corrupt = e instanceof EOFException || e instanceof ZstdException
                            || e instanceof StreamCorruptedException;
                    if (io.exists(path) ? corrupt && options.scanIgnoreCorruptFile() : options.scanIgnoreLostFile()) {
                        return;
                    }
                }
            } catch (IOException checkFailure) {
                e.addSuppressed(checkFailure);
            }
            throw new DorisConnectorException("Cannot verify primary-key Paimon Row layout", e);
        }
    }

    // APPEND writers record the first physical key in minKey. Compaction may store clustering
    // columns instead. Only accept a tie when the full prefix agrees and the thin value key cannot.
    private boolean firstKeyRulesOutThin(DataFileMeta file, TableSchema schema, RowType full, RowType thin) {
        var keys = schema.trimmedPrimaryKeys();
        var first = file.minKey();
        if (file.fileSource().orElse(null) != FileSource.APPEND || keys.isEmpty() || first == null
                || first.getFieldCount() != keys.size() || first.isNullAt(0) || isNull(0, 0)) {
            return false;
        }
        int index = thin.getFieldIndex(keys.get(0));
        if (index < 0 || isNull(0, index)) {
            return false;
        }
        // Both complete walks already fit the first record. Locate the value key without
        // decoding a possibly misaligned record or allocating its variable-length fields.
        int prefix = (full.getFieldCount() + 7) / 8;
        block.position((thin.getFieldCount() + 7) / 8);
        for (int i = 0; i < index; i++) {
            if (!isNull(0, i)) {
                skipField(thin.getTypeAt(i));
            }
        }
        return switch (full.getTypeAt(0).getTypeRoot()) {
            case TINYINT -> block.get(prefix) == first.getByte(0) && block.get() != first.getByte(0);
            case SMALLINT -> block.getShort(prefix) == first.getShort(0) && block.getShort() != first.getShort(0);
            case INTEGER -> block.getInt(prefix) == first.getInt(0) && block.getInt() != first.getInt(0);
            case BIGINT -> block.getLong(prefix) == first.getLong(0) && block.getLong() != first.getLong(0);
            default -> false;
        };
    }

    private void readFirstBlock(InputStream in, ZstdDecompressCtx decoder) throws IOException {
        block.clear();
        compressed.limit(0);
        int compressedBytes = 0;
        // A Row block is exactly one Zstandard frame. Stop at the frame boundary
        // even if the last read includes bytes from the next block or file index.
        while (true) {
            if (!compressed.hasRemaining()) {
                int n = in.read(chunk);
                if (n <= 0) {
                    throw new EOFException("Incomplete Row block");
                }
                compressedBytes += n;
                if (compressedBytes > MAX_BLOCK + 2 * chunk.length) {
                    throw new IOException("Compressed Row block exceeds the layout probe limit");
                }
                compressed.clear().put(chunk, 0, n).flip();
            }
            if (decoder.decompressDirectByteBufferStream(block, compressed)) {
                block.flip();
                return;
            }
            if (!block.hasRemaining()) {
                if (block.capacity() >= MAX_BLOCK) {
                    throw new IOException("Row block exceeds the layout probe limit");
                }
                ByteBuffer next = ByteBuffer.allocateDirect(block.capacity() * 2).order(ByteOrder.LITTLE_ENDIAN);
                next.put(block.flip());
                block = next;
            }
        }
    }

    private boolean matches(RowType type, int start, int end, int kindIndex, Set<String> requiredOnDelete) {
        int limit = block.limit();
        block.position(start).limit(end);
        try {
            skipRow(type, kindIndex, requiredOnDelete);
            return !block.hasRemaining();
        } catch (BufferUnderflowException | IllegalArgumentException e) {
            return false;
        } finally {
            block.limit(limit);
        }
    }

    // The SDK's positional decoder can advance into the next record and allocate
    // arrays from misaligned lengths. Walk widths without materializing any values.
    private void skipRow(RowType type, int kindIndex, Set<String> requiredOnDelete) {
        int start = block.position();
        skip((type.getFieldCount() + 7) / 8);
        // Writers zero unused null bits. A NULL last value can otherwise make a
        // full row exactly as long as a thin row with no NULLs.
        int used = type.getFieldCount() % 8;
        if (used != 0 && (block.get(block.position() - 1) & (0xff << used)) != 0) {
            throw new BufferUnderflowException();
        }
        boolean delete = false;
        for (int i = 0; i < type.getFieldCount(); i++) {
            if (!isNull(start, i)) {
                if (i == kindIndex) {
                    byte kind = block.get();
                    if (kind < 0 || kind > RowKind.DELETE.toByteValue()) {
                        throw new BufferUnderflowException();
                    }
                    delete = kind == RowKind.DELETE.toByteValue();
                } else {
                    skipField(type.getTypeAt(i));
                }
            } else if (!type.getTypeAt(i).isNullable()
                    && (!delete || requiredOnDelete.contains(type.getFields().get(i).name()))) {
                // TableWriteImpl permits omitted non-key values on DELETE. Rejecting a
                // valid thin delete here can make it look like a full insert instead.
                throw new BufferUnderflowException();
            }
        }
    }

    private boolean isNull(int start, int i) {
        return (block.get(start + i / 8) & (1 << (i % 8))) != 0;
    }

    private void skipField(DataType type) {
        switch (type.getTypeRoot()) {
            case BOOLEAN, TINYINT -> skip(1);
            case SMALLINT -> skip(2);
            case INTEGER, DATE, TIME_WITHOUT_TIME_ZONE, FLOAT -> skip(4);
            case BIGINT, DOUBLE -> skip(8);
            case CHAR, VARCHAR, BINARY, VARBINARY, BLOB -> skip(varInt());
            case VARIANT -> {
                skip(varInt());
                skip(varInt());
            }
            case DECIMAL -> skip(Decimal.isCompact(DataTypeChecks.getPrecision(type)) ? 8 : varInt());
            case TIMESTAMP_WITHOUT_TIME_ZONE, TIMESTAMP_WITH_LOCAL_TIME_ZONE -> {
                skip(8);
                if (!Timestamp.isCompact(DataTypeChecks.getPrecision(type))) {
                    varInt();
                }
            }
            case ARRAY -> skipArray(((ArrayType) type).getElementType(), true);
            case VECTOR -> skipArray(((VectorType) type).getElementType(), false);
            case MAP -> {
                skipArray(((MapType) type).getKeyType(), true);
                skipArray(((MapType) type).getValueType(), true);
            }
            case MULTISET -> {
                skipArray(((MultisetType) type).getElementType(), true);
                skipArray(new IntType(), true);
            }
            case ROW -> skipRow((RowType) type, -1, Set.of());
            default -> throw new DorisConnectorException("Unsupported Row field type " + type.getTypeRoot());
        }
    }

    private void skipArray(DataType element, boolean nullable) {
        int count = varInt();
        int start = block.position();
        if (count < 0 || count > 8 * block.remaining()) {
            throw new BufferUnderflowException();
        }
        if (nullable) {
            skip((count + 7) / 8);
        }
        for (int i = 0; i < count; i++) {
            if (!nullable || !isNull(start, i)) {
                skipField(element);
            }
        }
    }

    private int varInt() {
        int result = 0;
        for (int shift = 0; shift < 32; shift += 7) {
            int b = block.get() & 0xff;
            result |= (b & 0x7f) << shift;
            if (b < 128) {
                return result;
            }
        }
        throw new BufferUnderflowException();
    }

    private void skip(int bytes) {
        if (bytes < 0 || bytes > block.remaining()) {
            throw new BufferUnderflowException();
        }
        block.position(block.position() + bytes);
    }
}
