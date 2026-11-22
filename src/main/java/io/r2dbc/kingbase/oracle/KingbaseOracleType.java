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

package io.r2dbc.kingbase.oracle;

import io.r2dbc.kingbase.codec.KingbaseESObjectId;

/**
 * Logical Oracle-style types for Kingbase Oracle mode on the <strong>PostgreSQL wire</strong>.
 * <p>
 * Default encode OIDs seed from stock {@link KingbaseESObjectId}; at connect time
 * {@link KingbaseOracleTypeOids} replaces them with OIDs from {@code pg_type} when Kingbase
 * exposes Oracle-named types under non-standard OIDs.
 * <p>
 * Java mappings follow oracle-r2dbc / JDBC habits (e.g. {@code NUMBER}→{@code BigDecimal},
 * Oracle {@code DATE}→{@code LocalDateTime} because Oracle DATE includes time).
 */
enum KingbaseOracleType {

    NUMBER(KingbaseESObjectId.NUMERIC),
    BINARY_FLOAT(KingbaseESObjectId.FLOAT4),
    BINARY_DOUBLE(KingbaseESObjectId.FLOAT8),
    INTEGER(KingbaseESObjectId.INT4),
    BIGINT(KingbaseESObjectId.INT8),
    SMALLINT(KingbaseESObjectId.INT2),
    BOOLEAN(KingbaseESObjectId.BOOL),
    CHAR(KingbaseESObjectId.BPCHAR),
    VARCHAR2(KingbaseESObjectId.VARCHAR),
    CLOB(KingbaseESObjectId.TEXT),
    RAW(KingbaseESObjectId.BYTEA),
    BLOB(KingbaseESObjectId.BYTEA),
    /**
     * Oracle DATE includes time-of-day; default Java mapping is {@link java.time.LocalDateTime}.
     */
    DATE(KingbaseESObjectId.TIMESTAMP),
    TIME(KingbaseESObjectId.TIME),
    TIMESTAMP(KingbaseESObjectId.TIMESTAMP),
    TIMESTAMPTZ(KingbaseESObjectId.TIMESTAMPTZ),
    INTERVAL_DS(KingbaseESObjectId.INTERVAL),
    INTERVAL_YM(KingbaseESObjectId.INTERVAL),
    /** Oracle {@code TIMESTAMP WITH LOCAL TIME ZONE} → {@link java.time.LocalDateTime}. */
    TIMESTAMP_LTZ(KingbaseESObjectId.TIMESTAMP),
    /** Oracle {@code LONG} character type (legacy). */
    LONG(KingbaseESObjectId.TEXT),
    /** Oracle {@code LONG RAW} (legacy binary). */
    LONG_RAW(KingbaseESObjectId.BYTEA),
    /** Oracle {@code ROWID} / {@code UROWID}. */
    ROWID(KingbaseESObjectId.VARCHAR),
    /** Oracle {@code JSON} (string payload on PostgreSQL wire). */
    JSON(KingbaseESObjectId.JSON);

    private final KingbaseESObjectId oid;

    KingbaseOracleType(KingbaseESObjectId oid) {
        this.oid = oid;
    }

    int getObjectId() {
        return this.oid.getObjectId();
    }

    KingbaseESObjectId getOid() {
        return this.oid;
    }

}
