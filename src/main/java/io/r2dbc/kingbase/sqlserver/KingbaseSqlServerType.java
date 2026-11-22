/*
 * Copyright 2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.r2dbc.kingbase.sqlserver;

import io.r2dbc.kingbase.codec.KingbaseESObjectId;

/**
 * Logical SQL Server-style types for Kingbase SQL Server mode on the <strong>PostgreSQL wire</strong>.
 * <p>
 * Default encode OIDs seed from stock {@link KingbaseESObjectId}; at connect time
 * {@link KingbaseSqlServerTypeOids} replaces them with OIDs from {@code pg_type} when Kingbase
 * exposes SQL Server-named types under non-standard OIDs.
 * <p>
 * Java mappings follow r2dbc-mssql / JDBC habits (e.g. {@code BIT}→boolean 0/1,
 * {@code UNIQUEIDENTIFIER}→{@link java.util.UUID}, {@code FLOAT}→{@code Double}).
 */
enum KingbaseSqlServerType {

    TINYINT(KingbaseESObjectId.INT2),
    SMALLINT(KingbaseESObjectId.INT2),
    INT(KingbaseESObjectId.INT4),
    BIGINT(KingbaseESObjectId.INT8),
    /** SQL Server {@code real} → 4-byte float. */
    REAL(KingbaseESObjectId.FLOAT4),
    /** SQL Server {@code float} → 8-byte double. */
    FLOAT(KingbaseESObjectId.FLOAT8),
    DECIMAL(KingbaseESObjectId.NUMERIC),
    MONEY(KingbaseESObjectId.NUMERIC),
    /**
     * SQL Server {@code bit}; r2dbc-mssql encodes boolean as TINYINT 0/1 → INT2 on the PostgreSQL wire.
     */
    BIT(KingbaseESObjectId.INT2),
    VARBIT(KingbaseESObjectId.VARBIT),
    BOOLEAN(KingbaseESObjectId.INT2),
    DATE(KingbaseESObjectId.DATE),
    TIME(KingbaseESObjectId.TIME),
    DATETIME(KingbaseESObjectId.TIMESTAMP),
    DATETIME2(KingbaseESObjectId.TIMESTAMP),
    SMALLDATETIME(KingbaseESObjectId.TIMESTAMP),
    DATETIMEOFFSET(KingbaseESObjectId.TIMESTAMPTZ),
    CHAR(KingbaseESObjectId.BPCHAR),
    VARCHAR(KingbaseESObjectId.VARCHAR),
    NCHAR(KingbaseESObjectId.BPCHAR),
    NVARCHAR(KingbaseESObjectId.VARCHAR),
    TEXT(KingbaseESObjectId.TEXT),
    NTEXT(KingbaseESObjectId.TEXT),
    BINARY(KingbaseESObjectId.BYTEA),
    VARBINARY(KingbaseESObjectId.BYTEA),
    IMAGE(KingbaseESObjectId.BYTEA),
    /** SQL Server {@code uniqueidentifier}. */
    UNIQUEIDENTIFIER(KingbaseESObjectId.UUID),
    /** SQL Server {@code timestamp}/{@code rowversion} (binary). */
    ROWVERSION(KingbaseESObjectId.BYTEA),
    /** SQL Server {@code xml} represented as XML text on the PostgreSQL wire. */
    XML(KingbaseESObjectId.XML);

    private final KingbaseESObjectId oid;

    KingbaseSqlServerType(KingbaseESObjectId oid) {
        this.oid = oid;
    }

    int getObjectId() {
        return this.oid.getObjectId();
    }

    KingbaseESObjectId getOid() {
        return this.oid;
    }

}
