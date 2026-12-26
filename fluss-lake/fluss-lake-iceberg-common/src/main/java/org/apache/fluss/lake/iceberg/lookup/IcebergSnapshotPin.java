/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.iceberg.lookup;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.UUID;

/**
 * Versioned Iceberg-only snapshot identity for explicit historical replay.
 *
 * <p>This token does not retain a snapshot or capture Fluss KV state, source offsets, or
 * tombstones. Only use it with a trusted checkpoint and a separately established consistency
 * boundary.
 */
public final class IcebergSnapshotPin {

    private static final int VERSION = 1;
    private static final int MAX_BYTES = 256 * 1024;

    final String tableUuid;
    final long snapshotId;
    final int icebergSchemaId;
    final int specId;
    final short flussSchemaId;
    final String rowType;
    final String kvFormat;
    final String kvFormatVersion;

    IcebergSnapshotPin(
            String tableUuid,
            long snapshotId,
            int icebergSchemaId,
            int specId,
            short flussSchemaId,
            String rowType,
            String kvFormat,
            String kvFormatVersion) {
        this.tableUuid = UUID.fromString(tableUuid).toString();
        this.snapshotId = snapshotId;
        this.icebergSchemaId = icebergSchemaId;
        this.specId = specId;
        this.flussSchemaId = flussSchemaId;
        this.rowType = rowType;
        this.kvFormat = kvFormat;
        this.kvFormatVersion = kvFormatVersion;
    }

    /** The exact Iceberg snapshot selected by the caller. */
    public long snapshotId() {
        return snapshotId;
    }

    /** Encodes the pin into a bounded, versioned byte array suitable for trusted state. */
    public byte[] serialize() throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(buffer)) {
            out.writeInt(VERSION);
            out.writeUTF(tableUuid);
            out.writeLong(snapshotId);
            out.writeInt(icebergSchemaId);
            out.writeInt(specId);
            out.writeShort(flussSchemaId);
            out.writeUTF(rowType);
            out.writeUTF(kvFormat);
            out.writeUTF(kvFormatVersion);
        }
        if (buffer.size() > MAX_BYTES) {
            throw new IOException("Iceberg snapshot pin is too large");
        }
        return buffer.toByteArray();
    }

    /** Restores a pin from trusted checkpoint bytes; unknown versions or trailing bytes fail. */
    public static IcebergSnapshotPin deserialize(byte[] bytes) throws IOException {
        if (bytes == null || bytes.length > MAX_BYTES) {
            throw new IOException("Invalid Iceberg snapshot pin length");
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes))) {
            int version = in.readInt();
            if (version != VERSION) {
                throw new IOException("Unsupported Iceberg snapshot pin version: " + version);
            }
            IcebergSnapshotPin pin;
            try {
                pin =
                        new IcebergSnapshotPin(
                                in.readUTF(),
                                in.readLong(),
                                in.readInt(),
                                in.readInt(),
                                in.readShort(),
                                in.readUTF(),
                                in.readUTF(),
                                in.readUTF());
            } catch (IllegalArgumentException e) {
                throw new IOException("Invalid Iceberg snapshot pin identity", e);
            }
            if (in.read() != -1) {
                throw new IOException("Unexpected trailing Iceberg snapshot pin bytes");
            }
            return pin;
        }
    }
}
