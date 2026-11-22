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

package io.r2dbc.kingbase.mysql;

import io.r2dbc.kingbase.codec.KingbaseESObjectId;

/**
 * Logical MySQL-style Java types for Kingbase MySQL mode on the <strong>PostgreSQL wire</strong>.
 * <p>
 * Default encode OIDs seed from stock {@link KingbaseESObjectId}; at connect time
 * {@link KingbaseMysqlTypeOids} replaces them with OIDs from {@code pg_type} when Kingbase
 * exposes MySQL-named types under non-standard OIDs (e.g. {@code date=7944}).
 */
enum KingbaseMysqlType {

    TINYINT(KingbaseESObjectId.INT2),
    SMALLINT(KingbaseESObjectId.INT2),
    INT(KingbaseESObjectId.INT4),
    BIGINT(KingbaseESObjectId.INT8),
    FLOAT(KingbaseESObjectId.FLOAT4),
    DOUBLE(KingbaseESObjectId.FLOAT8),
    DECIMAL(KingbaseESObjectId.NUMERIC),
    MONEY(KingbaseESObjectId.MONEY),
    BIT(KingbaseESObjectId.INT8), // MySQL BIT ↔ integer on Kingbase wire (not pg_catalog.bit)
    VARBIT(KingbaseESObjectId.VARBIT),
    YEAR(KingbaseESObjectId.INT2),
    DATE(KingbaseESObjectId.DATE),
    TIME(KingbaseESObjectId.TIME),
    TIMETZ(KingbaseESObjectId.TIMETZ),
    DATETIME(KingbaseESObjectId.TIMESTAMP),
    TIMESTAMP(KingbaseESObjectId.TIMESTAMPTZ),
    TIMESTAMPTZ(KingbaseESObjectId.TIMESTAMPTZ),
    VARCHAR(KingbaseESObjectId.VARCHAR),
    TEXT(KingbaseESObjectId.TEXT),
    BLOB(KingbaseESObjectId.BYTEA),
    ROWID(KingbaseESObjectId.VARCHAR),
    /** r2dbc-mysql encodes boolean as TINYINT → INT2 on the PostgreSQL wire. */
    BOOLEAN(KingbaseESObjectId.INT2);

    private final KingbaseESObjectId oid;

    KingbaseMysqlType(KingbaseESObjectId oid) {
        this.oid = oid;
    }

    int getObjectId() {
        return this.oid.getObjectId();
    }

    KingbaseESObjectId getOid() {
        return this.oid;
    }

}
