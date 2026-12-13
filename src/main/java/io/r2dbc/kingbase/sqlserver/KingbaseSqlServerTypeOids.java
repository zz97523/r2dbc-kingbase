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

import io.r2dbc.kingbase.api.KingbaseESConnection;
import io.r2dbc.kingbase.codec.KingbaseESTypeIdentifier;
import io.r2dbc.kingbase.codec.KingbaseESObjectId;
import io.r2dbc.kingbase.message.Format;
import io.r2dbc.spi.R2dbcNonTransientResourceException;
import io.r2dbc.spi.R2dbcType;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static io.r2dbc.kingbase.codec.KingbaseESObjectId.BIT;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.BOOL;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.BPCHAR;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.BYTEA;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.CHAR;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.DATE;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.FLOAT4;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.FLOAT8;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.INT2;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.INT4;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.INT8;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.INTERVAL;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.MONEY;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.MONEY_ARRAY;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.NUMERIC;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.OID;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TEXT;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TIME;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TIMESTAMP;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TIMESTAMPTZ;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TIMETZ;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.UUID;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.VARBIT;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.VARCHAR;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.XML;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.XML_ARRAY;
import static io.r2dbc.kingbase.message.Format.FORMAT_TEXT;

/**
 * OID catalog for KingbaseES <strong>SQL Server compatibility mode</strong> on the PostgreSQL wire.
 * <p>
 * Kingbase reuses the PostgreSQL protocol but may expose SQL Server-named types under non-standard OIDs.
 * Codecs resolve OIDs from {@code pg_catalog.pg_type} at connect time.
 */
final class KingbaseSqlServerTypeOids {

    private static final String SYSTEM_CATALOG = "pg_catalog";

    /**
     * Only single-token typenames — lookup rejects spaces.
     */
    private static final List<String> LOOKUP_TYPENAMES = Collections.unmodifiableList(Arrays.asList(
        "tinyint", "smallint", "int", "integer", "bigint",
        "real", "float", "double", "decimal", "numeric", "money", "smallmoney",
        "bit", "bool", "boolean", "varbit",
        "date", "time", "datetime", "datetime2", "smalldatetime", "datetimeoffset",
        // KES SQL Server CHAR/VARCHAR are exposed as bpcharbyte/varcharbyte in pg_type.
        // Omit bare "char" — PostgreSQL internal char must not become the encode default.
        "nchar", "varchar", "nvarchar", "text", "ntext", "bpchar", "bpcharbyte", "varcharbyte",
        "binary", "varbinary", "image", "bytea",
        "uniqueidentifier", "uuid",
        "timestamp", "rowversion",
        "clob", "nclob", "xml", "cidr"
    ));

    private final Set<Integer> dateOids = new HashSet<>();

    private final Set<Integer> timeOids = new HashSet<>();

    private final Set<Integer> timestampOids = new HashSet<>();

    private final Set<Integer> numericOids = new HashSet<>();

    /** Preferred Java number class for Row.get(index) and column metadata. */
    private final Map<Integer, Class<?>> numericJavaTypes = new HashMap<>();

    /** PostgreSQL-wire binary representation used by Kingbase SQL Server-mode aliases/domains. */
    private final Map<Integer, KingbaseESObjectId> binaryProtocolTypes = new HashMap<>();

    private final Set<Integer> textOids = new HashSet<>();

    /** Character types whose default Java representation is String (excludes CLOB/NCLOB). */
    private final Set<Integer> characterOids = new HashSet<>();

    private final Set<Integer> binaryOids = new HashSet<>();

    /** SQL Server {@code timestamp}/{@code rowversion}; these are binary row versions, not time values. */
    private final Set<Integer> rowVersionOids = new HashSet<>();

    private final Set<Integer> bitOids = new HashSet<>();

    private final Set<Integer> cidrOids = new HashSet<>();

    private final Set<Integer> booleanOids = new HashSet<>();

    private final Set<Integer> uuidOids = new HashSet<>();

    private final Set<Integer> xmlOids = new HashSet<>();

    private final Set<Integer> moneyOids = new HashSet<>();

    private final Map<String, Integer> arrayOids = new HashMap<>();

    private final Map<String, Integer> namedOids = new HashMap<>();

    private int encodeDate = DATE.getObjectId();

    private int encodeTime = TIME.getObjectId();

    private int encodeTimestamp = TIMESTAMP.getObjectId();

    private int encodeTimestamptz = TIMESTAMPTZ.getObjectId();

    /** Kingbase T-SQL {@code datetime}/{@code smalldatetime} — never {@code pg_catalog.datetime}. */
    private int encodeDatetime = TIMESTAMP.getObjectId();

    /** Kingbase T-SQL {@code datetime2}. */
    private int encodeDatetime2 = TIMESTAMP.getObjectId();

    /** r2dbc-mssql encodes boolean as TINYINT 0/1 → INT2 on the PostgreSQL wire. */
    private int encodeBoolean = INT2.getObjectId();

    private int encodeBitAsInt = INT2.getObjectId();

    private int encodeVarbit = VARBIT.getObjectId();

    private int encodeText = VARCHAR.getObjectId();

    private int encodeBinary = BYTEA.getObjectId();

    private int encodeUuid = UUID.getObjectId();

    private int encodeXml = XML.getObjectId();

    private int encodeMoney = MONEY.getObjectId();

    private KingbaseSqlServerTypeOids() {
    }

    static KingbaseSqlServerTypeOids protocolDefaults() {
        KingbaseSqlServerTypeOids oids = new KingbaseSqlServerTypeOids();
        oids.seedKingbaseES();
        return oids;
    }

    /**
     * Test / fixture helper: seed OIDs as if {@code pg_type} had returned the given typenames.
     */
    public static KingbaseSqlServerTypeOids withNamedTypes(Map<String, Integer> types) {
        KingbaseSqlServerTypeOids oids = protocolDefaults();
        if (types != null) {
            types.forEach((name, oid) -> {
                if (name != null && name.startsWith("_")) {
                    oids.acceptArray(name.substring(1), oid);
                } else {
                    oids.accept(name, oid, null, 0);
                }
            });
        }
        return oids;
    }

    /**
     * Register one typename/OID pair (for tests simulating {@code pg_type} row order).
     */
    public void registerType(String typname, int oid) {
        accept(typname, oid, null, 0);
    }

    public void registerType(String typname, int oid, String namespace) {
        accept(typname, oid, namespace, 0);
    }

    public void registerType(String typname, int oid, int arrayOid, String namespace) {
        accept(typname, oid, namespace, arrayOid);
    }

    static Mono<KingbaseSqlServerTypeOids> load(KingbaseESConnection connection) {
        KingbaseSqlServerTypeOids oids = protocolDefaults();
        return KingbaseSqlServerTypeLoader.loadInto(oids, connection, LOOKUP_TYPENAMES)
            .thenReturn(oids)
            .onErrorMap(error -> new R2dbcNonTransientResourceException(
                "Cannot resolve Kingbase SQL Server compatibility type OIDs", error));
    }

    boolean needsTextFallback() {
        return equalsProtocolType(this.encodeText, VARCHAR) || equalsProtocolType(this.encodeText, TEXT)
            || equalsProtocolType(this.encodeText, BPCHAR) || equalsProtocolType(this.encodeText, CHAR);
    }

    boolean needsDateFallback() {
        return equalsProtocolType(this.encodeDate, DATE);
    }

    boolean needsBinaryFallback() {
        return equalsProtocolType(this.encodeBinary, BYTEA) || equalsProtocolType(this.encodeBinary, TIMESTAMP);
    }

    boolean needsBitFallback() {
        return this.encodeBitAsInt == INT2.getObjectId() || equalsProtocolType(this.encodeBitAsInt, BIT);
    }

    boolean needsDatetimeFallback() {
        return isStockTemporalEncode(this.encodeDatetime);
    }

    boolean needsDatetime2Fallback() {
        return isStockTemporalEncode(this.encodeDatetime2);
    }

    private static boolean isStockTemporalEncode(int oid) {
        return oid == TIMESTAMP.getObjectId() || oid == TIMESTAMPTZ.getObjectId();
    }

    private void seedKingbaseES() {
        addAll(this.dateOids, DATE);
        addAll(this.timeOids, TIME, TIMETZ, INTERVAL);
        addAll(this.timestampOids, TIMESTAMP, TIMESTAMPTZ, DATE);
        addAll(this.numericOids, INT2, INT4, INT8, FLOAT4, FLOAT8, NUMERIC, OID);
        this.numericJavaTypes.put(INT2.getObjectId(), Short.class);
        this.numericJavaTypes.put(INT4.getObjectId(), Integer.class);
        this.numericJavaTypes.put(INT8.getObjectId(), Long.class);
        this.numericJavaTypes.put(OID.getObjectId(), Long.class);
        this.numericJavaTypes.put(FLOAT4.getObjectId(), Float.class);
        this.numericJavaTypes.put(FLOAT8.getObjectId(), Double.class);
        this.numericJavaTypes.put(NUMERIC.getObjectId(), BigDecimal.class);
        addAll(this.textOids, TEXT, VARCHAR, BPCHAR);
        addAll(this.characterOids, TEXT, VARCHAR, BPCHAR);
        addAll(this.binaryOids, BYTEA);
        addAll(this.bitOids, BIT, VARBIT, BYTEA, INT2, INT4, INT8);
        addAll(this.booleanOids, BOOL, INT2, INT4, INT8, NUMERIC);
        addAll(this.uuidOids, UUID);
        addAll(this.xmlOids, XML);
        addAll(this.moneyOids, MONEY);
        this.namedOids.put("money", MONEY.getObjectId());
        this.arrayOids.put("xml", XML_ARRAY.getObjectId());
        this.arrayOids.put("money", MONEY_ARRAY.getObjectId());
        this.dateOids.addAll(this.textOids);
        this.timeOids.addAll(this.textOids);
        this.timestampOids.addAll(this.textOids);
        this.bitOids.addAll(this.textOids);
        this.numericOids.addAll(this.textOids);
        this.booleanOids.addAll(this.textOids);
        this.uuidOids.addAll(this.textOids);
        for (KingbaseESObjectId oid : KingbaseESObjectId.values()) {
            this.binaryProtocolTypes.put(oid.getObjectId(), oid);
        }
    }

    void accept(String typname, int oid, String namespace) {
        accept(typname, oid, namespace, 0);
    }

    void accept(String typname, int oid, String namespace, int arrayOid) {
        if (typname == null) {
            return;
        }
        boolean systemCatalog = SYSTEM_CATALOG.equals(namespace);
        String name = typname.toLowerCase(Locale.ROOT);
        Integer previousNamedOid = this.namedOids.get(name);
        if (previousNamedOid == null || !systemCatalog) {
            this.namedOids.put(name, oid);
        }
        if (arrayOid > 0) {
            if (!this.arrayOids.containsKey(name) || !systemCatalog) {
                this.arrayOids.put(name, arrayOid);
            }
        }
        switch (name) {
            case "date":
                registerBinaryProtocolType(oid, DATE);
                this.dateOids.add(oid);
                this.timestampOids.add(oid);
                if (!systemCatalog) {
                    this.encodeDate = oid;
                } else {
                    setEncodeDate(oid);
                }
                break;
            case "time":
                registerBinaryProtocolType(oid, TIME);
                this.timeOids.add(oid);
                setEncodeTime(oid);
                break;
            case "datetime":
            case "smalldatetime":
                registerBinaryProtocolType(oid, TIMESTAMP);
                this.timestampOids.add(oid);
                this.dateOids.add(oid);
                if (!systemCatalog) {
                    this.encodeDatetime = oid;
                }
                break;
            case "datetime2":
                registerBinaryProtocolType(oid, TIMESTAMP);
                this.timestampOids.add(oid);
                this.dateOids.add(oid);
                if (!systemCatalog) {
                    this.encodeDatetime2 = oid;
                }
                break;
            case "timestamp":
                if (systemCatalog) {
                    this.timestampOids.add(oid);
                    setEncodeTimestamp(oid);
                } else {
                    // KES JDBC SQLServerTypeInfoCache maps SQL Server TIMESTAMP (OID 5043)
                    // to JDBC BINARY / byte[].  It is the ROWVERSION synonym, not a date-time.
                    this.binaryOids.add(oid);
                    this.rowVersionOids.add(oid);
                }
                break;
            case "datetimeoffset":
                registerBinaryProtocolType(oid, TIMESTAMPTZ);
                this.timestampOids.add(oid);
                if (!systemCatalog) {
                    this.encodeTimestamptz = oid;
                } else {
                    setEncodeTimestamptz(oid);
                }
                break;
            case "bit":
                registerBinaryProtocolType(oid, BIT);
                this.bitOids.add(oid);
                this.booleanOids.add(oid);
                if (!systemCatalog) {
                    this.encodeBitAsInt = oid;
                    this.encodeBoolean = oid;
                } else {
                    setEncodeBitAsIntForBit(oid);
                    setEncodeBooleanForBit(oid);
                }
                break;
            case "varbit":
                registerBinaryProtocolType(oid, VARBIT);
                this.bitOids.add(oid);
                if (!systemCatalog || !KingbaseESObjectId.isValid(oid)) {
                    this.encodeVarbit = oid;
                }
                break;
            case "tinyint":
            case "smallint":
                registerBinaryProtocolType(oid, INT2);
                addNumericType(oid, Short.class);
                break;
            case "int":
            case "integer":
                registerBinaryProtocolType(oid, INT4);
                addNumericType(oid, Integer.class);
                break;
            case "bigint":
                registerBinaryProtocolType(oid, INT8);
                addNumericType(oid, Long.class);
                break;
            case "real":
                registerBinaryProtocolType(oid, FLOAT4);
                addNumericType(oid, Float.class);
                break;
            case "float":
            case "double":
                registerBinaryProtocolType(oid, FLOAT8);
                addNumericType(oid, Double.class);
                break;
            case "decimal":
            case "numeric":
                registerBinaryProtocolType(oid, NUMERIC);
                addNumericType(oid, BigDecimal.class);
                break;
            case "smallmoney":
                addNumericType(oid, BigDecimal.class);
                this.moneyOids.add(oid);
                break;
            case "money":
                this.moneyOids.add(oid);
                setEncodeMoney(oid);
                break;
            case "nchar":
                this.textOids.add(oid);
                this.characterOids.add(oid);
                this.dateOids.add(oid);
                this.timeOids.add(oid);
                this.timestampOids.add(oid);
                setPreferredEncodeText(oid, systemCatalog);
                break;
            case "varchar":
                this.textOids.add(oid);
                this.characterOids.add(oid);
                if (!systemCatalog) {
                    this.encodeText = oid;
                } else {
                    setEncodeText(oid, VARCHAR);
                }
                break;
            case "char":
                this.textOids.add(oid);
                this.characterOids.add(oid);
                break;
            case "bpchar":
                this.textOids.add(oid);
                this.characterOids.add(oid);
                setEncodeText(oid, BPCHAR);
                break;
            case "bpcharbyte":
            case "varcharbyte":
                this.textOids.add(oid);
                this.characterOids.add(oid);
                this.dateOids.add(oid);
                this.timeOids.add(oid);
                this.timestampOids.add(oid);
                break;
            case "nvarchar":
                this.textOids.add(oid);
                this.characterOids.add(oid);
                this.dateOids.add(oid);
                this.timeOids.add(oid);
                this.timestampOids.add(oid);
                setPreferredEncodeText(oid, systemCatalog);
                break;
            case "ntext":
                this.textOids.add(oid);
                this.characterOids.add(oid);
                this.dateOids.add(oid);
                this.timeOids.add(oid);
                this.timestampOids.add(oid);
                setEncodeText(oid, TEXT);
                break;
            case "text":
                this.textOids.add(oid);
                this.characterOids.add(oid);
                this.dateOids.add(oid);
                this.timeOids.add(oid);
                this.timestampOids.add(oid);
                setEncodeText(oid, TEXT);
                break;
            case "clob":
            case "nclob":
                this.textOids.add(oid);
                break;
            case "binary":
            case "varbinary":
            case "image":
                this.binaryOids.add(oid);
                this.encodeBinary = oid;
                break;
            case "bytea":
                this.binaryOids.add(oid);
                setEncodeBinary(oid, BYTEA);
                break;
            case "rowversion":
                this.binaryOids.add(oid);
                this.rowVersionOids.add(oid);
                break;
            case "uniqueidentifier":
            case "uuid":
                registerBinaryProtocolType(oid, UUID);
                this.uuidOids.add(oid);
                this.textOids.add(oid);
                setEncodeUuid(oid);
                break;
            case "xml":
                this.xmlOids.add(oid);
                this.textOids.add(oid);
                if (!systemCatalog) {
                    this.encodeXml = oid;
                } else if (this.encodeXml == XML.getObjectId()) {
                    setEncodeXml(oid);
                }
                break;
            case "cidr":
                this.cidrOids.add(oid);
                break;
            case "bool":
            case "boolean":
                this.numericOids.add(oid);
                this.booleanOids.add(oid);
                break;
            default:
                break;
        }
    }

    private void acceptArray(String typname, int oid) {
        if (typname != null && oid > 0) {
            this.arrayOids.put(typname.toLowerCase(Locale.ROOT), oid);
        }
    }

    private void addNumericType(int oid, Class<?> javaType) {
        this.numericOids.add(oid);
        this.bitOids.add(oid);
        this.booleanOids.add(oid);
        this.numericJavaTypes.put(oid, javaType);
    }

    private void registerBinaryProtocolType(int oid, KingbaseESObjectId protocolType) {
        this.binaryProtocolTypes.put(oid, protocolType);
    }

    KingbaseESObjectId binaryProtocolType(int oid) {
        return this.binaryProtocolTypes.get(oid);
    }

    int oid(String typname) {
        Integer oid = this.namedOids.get(typname.toLowerCase(Locale.ROOT));
        return oid == null ? 0 : oid;
    }

    /**
     * Prefer Kingbase SQL Server-mode OIDs over stock {@link KingbaseESObjectId} catalog values.
     * {@code pg_type} often returns both (e.g. {@code nvarchar} + {@code pg_catalog.varchar}).
     */
    private void setEncodeDate(int oid) {
        if (preferEncodeOid(this.encodeDate, oid, DATE)) {
            this.encodeDate = oid;
        }
    }

    private void setEncodeTime(int oid) {
        if (preferEncodeOid(this.encodeTime, oid, TIME)) {
            this.encodeTime = oid;
        }
    }

    private void setEncodeTimestamp(int oid) {
        if (preferEncodeOid(this.encodeTimestamp, oid, TIMESTAMP)) {
            this.encodeTimestamp = oid;
        }
    }

    private void setEncodeTimestamptz(int oid) {
        if (preferEncodeOid(this.encodeTimestamptz, oid, TIMESTAMPTZ)) {
            this.encodeTimestamptz = oid;
        }
    }

    private void setEncodeText(int oid, KingbaseESObjectId protocolDefault) {
        if (!KingbaseESObjectId.isValid(this.encodeText) && !KingbaseESObjectId.isValid(oid)) {
            return;
        }
        if (preferEncodeOid(this.encodeText, oid, protocolDefault)) {
            this.encodeText = oid;
        }
    }

    private void setEncodeBinary(int oid, KingbaseESObjectId protocolDefault) {
        if (preferEncodeOid(this.encodeBinary, oid, protocolDefault)) {
            this.encodeBinary = oid;
        }
    }

    private void setEncodeUuid(int oid) {
        if (preferEncodeOid(this.encodeUuid, oid, UUID)) {
            this.encodeUuid = oid;
        }
    }

    private void setEncodeXml(int oid) {
        if (preferEncodeOid(this.encodeXml, oid, XML)) {
            this.encodeXml = oid;
        }
    }

    private void setEncodeMoney(int oid) {
        if (preferEncodeOid(this.encodeMoney, oid, MONEY)) {
            this.encodeMoney = oid;
        }
    }

    private void setPreferredEncodeText(int oid, boolean systemCatalog) {
        if (!systemCatalog) {
            this.encodeText = oid;
        } else {
            setEncodeText(oid, VARCHAR);
        }
    }

    private void setEncodeBitAsIntForBit(int oid) {
        if (preferEncodeOid(this.encodeBitAsInt, oid, BIT)) {
            this.encodeBitAsInt = oid;
        }
    }

    private void setEncodeBooleanForBit(int oid) {
        if (preferEncodeOid(this.encodeBoolean, oid, BIT)) {
            this.encodeBoolean = oid;
        }
    }

    private void setEncodeBitAsInt(int oid) {
        if (preferEncodeOid(this.encodeBitAsInt, oid, INT2)) {
            this.encodeBitAsInt = oid;
        }
    }

    private void setEncodeBoolean(int oid) {
        if (preferEncodeOid(this.encodeBoolean, oid, INT2)) {
            this.encodeBoolean = oid;
        }
    }

    private static boolean preferEncodeOid(int current, int candidate, KingbaseESObjectId protocolDefault) {
        int protocolOid = protocolDefault.getObjectId();
        boolean currentIsStock = current == protocolOid;
        boolean candidateIsStock = isStockProtocolOid(candidate, protocolDefault);
        if (currentIsStock && !candidateIsStock) {
            return true;
        }
        if (!currentIsStock && candidateIsStock) {
            return false;
        }
        return true;
    }

    private static boolean isStockProtocolOid(int oid, KingbaseESObjectId protocolDefault) {
        return KingbaseESObjectId.isValid(oid) && KingbaseESObjectId.valueOf(oid) == protocolDefault;
    }

    boolean isDate(int oid) {
        return this.dateOids.contains(oid);
    }

    boolean isTime(int oid) {
        return this.timeOids.contains(oid);
    }

    boolean isTimestamp(int oid) {
        return this.timestampOids.contains(oid);
    }

    boolean isNumeric(int oid) {
        return this.numericOids.contains(oid);
    }

    boolean isDefaultNumeric(int oid, Class<?> javaType) {
        return javaType.equals(this.numericJavaTypes.get(oid));
    }

    boolean isText(int oid) {
        return this.textOids.contains(oid);
    }

    boolean isCharacter(int oid) {
        return this.characterOids.contains(oid);
    }

    boolean isBinary(int oid) {
        return this.binaryOids.contains(oid) || equalsProtocolType(oid, BYTEA);
    }

    boolean isRowVersion(int oid) {
        return this.rowVersionOids.contains(oid);
    }

    boolean isBit(int oid) {
        return this.bitOids.contains(oid);
    }

    boolean isCidr(int oid) {
        return this.cidrOids.contains(oid);
    }

    boolean isBoolean(int oid) {
        return this.booleanOids.contains(oid);
    }

    boolean isDefaultBoolean(int oid) {
        return oid == this.encodeBitAsInt || equalsProtocolType(oid, BOOL);
    }

    boolean isUuid(int oid) {
        return this.uuidOids.contains(oid);
    }

    boolean isXml(int oid) {
        return this.xmlOids.contains(oid);
    }

    boolean isMoney(int oid) {
        return this.moneyOids.contains(oid);
    }

    int encodeDate() {
        return this.encodeDate;
    }

    int encodeTime() {
        return this.encodeTime;
    }

    int encodeTimestamp() {
        return this.encodeTimestamp;
    }

    /**
     * Default OID for {@link java.time.LocalDateTime} / {@link java.time.Instant} binds.
     * Prefers Kingbase {@code datetime2} so second and fractional-second precision are retained.
     */
    int encodeLocalDateTime() {
        if (!isStockTemporalEncode(this.encodeDatetime2)) {
            return this.encodeDatetime2;
        }
        if (!isStockTemporalEncode(this.encodeDatetime)) {
            return this.encodeDatetime;
        }
        return this.encodeTimestamp;
    }

    /**
     * Default OID for {@link java.time.OffsetDateTime}/{@link java.time.ZonedDateTime} on the PostgreSQL wire.
     * Prefers Kingbase {@code datetimeoffset}, then {@code datetime2}/{@code datetime}.
     */
    int encodeOffsetDateTime() {
        if (!isStockTemporalEncode(this.encodeTimestamptz)) {
            return this.encodeTimestamptz;
        }
        if (!isStockTemporalEncode(this.encodeDatetime2)) {
            return this.encodeDatetime2;
        }
        if (!isStockTemporalEncode(this.encodeDatetime)) {
            return this.encodeDatetime;
        }
        return this.encodeTimestamp;
    }

    int encodeDatetime() {
        return this.encodeDatetime;
    }

    int encodeDatetime2() {
        return this.encodeDatetime2;
    }

    /**
     * {@code true} when {@code bindOid} is the loaded Kingbase {@code datetimeoffset} encode default.
     */
    boolean isDatetimeoffsetEncodeOid(int bindOid) {
        return bindOid == this.encodeTimestamptz && !isStockTemporalEncode(this.encodeTimestamptz);
    }

    int encodeTimestamptz() {
        return this.encodeTimestamptz;
    }

    int encodeBoolean() {
        return this.encodeBoolean;
    }

    int encodeBitAsInt() {
        return this.encodeBitAsInt;
    }

    int encodeVarbit() {
        return this.encodeVarbit;
    }

    int encodeText() {
        return this.encodeText;
    }

    int encodeBinary() {
        return this.encodeBinary;
    }

    int encodeUuid() {
        return this.encodeUuid;
    }

    int encodeXml() {
        return this.encodeXml;
    }

    int encodeMoney() {
        return this.encodeMoney;
    }

    int arrayOid(String typname) {
        Integer oid = this.arrayOids.get(typname.toLowerCase(Locale.ROOT));
        return oid == null ? 0 : oid;
    }

    KingbaseESTypeIdentifier r2dbcType(R2dbcType type) {
        final int oid;
        switch (type) {
            case NCHAR:
                oid = firstOid(this.encodeText, "nchar", "nvarchar", "bpcharbyte");
                break;
            case CHAR:
                oid = firstOid(this.encodeText, "bpcharbyte", "nchar", "bpchar");
                break;
            case NVARCHAR:
                oid = firstOid(this.encodeText, "nvarchar", "ntext", "varcharbyte");
                break;
            case VARCHAR:
                oid = firstOid(this.encodeText, "varcharbyte", "nvarchar", "varchar");
                break;
            case CLOB:
                oid = firstOid(this.encodeText, "text", "ntext", "varcharbyte");
                break;
            case NCLOB:
                oid = firstOid(this.encodeText, "ntext", "text", "nvarchar");
                break;
            case BOOLEAN:
                oid = this.encodeBoolean;
                break;
            case BINARY:
                oid = firstOid(this.encodeBinary, "binary", "varbinary", "bytea");
                break;
            case VARBINARY:
                oid = firstOid(this.encodeBinary, "varbinary", "binary", "bytea");
                break;
            case BLOB:
                oid = firstOid(this.encodeBinary, "image", "varbinary", "binary", "bytea");
                break;
            case TINYINT:
                oid = firstOid(INT2.getObjectId(), "tinyint", "smallint");
                break;
            case SMALLINT:
                oid = firstOid(INT2.getObjectId(), "smallint", "tinyint");
                break;
            case INTEGER:
                oid = firstOid(INT4.getObjectId(), "int", "integer");
                break;
            case BIGINT:
                oid = firstOid(INT8.getObjectId(), "bigint");
                break;
            case NUMERIC:
            case DECIMAL:
                oid = firstOid(NUMERIC.getObjectId(), "numeric", "decimal");
                break;
            case REAL:
                oid = firstOid(FLOAT4.getObjectId(), "real");
                break;
            case FLOAT:
            case DOUBLE:
                oid = firstOid(FLOAT8.getObjectId(), "float", "double");
                break;
            case DATE:
                oid = this.encodeDate;
                break;
            case TIME:
            case TIME_WITH_TIME_ZONE:
                oid = this.encodeTime;
                break;
            case TIMESTAMP:
                oid = encodeLocalDateTime();
                break;
            case TIMESTAMP_WITH_TIME_ZONE:
                oid = encodeOffsetDateTime();
                break;
            default:
                oid = KingbaseESObjectId.valueOf(type).getObjectId();
                break;
        }
        return () -> oid;
    }

    private int firstOid(int fallback, String... names) {
        for (String name : names) {
            int oid = oid(name);
            if (oid > 0 && !isSystemCatalogAlias(name, oid)) {
                return oid;
            }
        }
        return fallback;
    }

    private static boolean isSystemCatalogAlias(String name, int oid) {
        if (!KingbaseESObjectId.isValid(oid)) {
            return false;
        }
        KingbaseESObjectId protocolType = KingbaseESObjectId.valueOf(oid);
        return protocolType.name().equalsIgnoreCase(name)
            || ("int".equals(name) && protocolType == INT4)
            || ("float".equals(name) && protocolType == FLOAT8);
    }

    int encodeOid(KingbaseSqlServerType type) {
        switch (type) {
            case TINYINT:
                return firstOid(INT2.getObjectId(), "tinyint", "smallint");
            case SMALLINT:
                return firstOid(INT2.getObjectId(), "smallint", "tinyint");
            case INT:
                return firstOid(INT4.getObjectId(), "int", "integer");
            case BIGINT:
                return firstOid(INT8.getObjectId(), "bigint");
            case REAL:
                return firstOid(FLOAT4.getObjectId(), "real");
            case FLOAT:
                return firstOid(FLOAT8.getObjectId(), "float", "double");
            case DECIMAL:
                return firstOid(NUMERIC.getObjectId(), "numeric", "decimal");
            case BIT:
                return this.encodeBitAsInt;
            case VARBIT:
                return this.encodeVarbit;
            case BOOLEAN:
                return this.encodeBoolean;
            case DATE:
                return this.encodeDate;
            case TIME:
                return this.encodeTime;
            case DATETIME:
            case DATETIME2:
            case SMALLDATETIME:
                return encodeLocalDateTime();
            case DATETIMEOFFSET:
                return encodeOffsetDateTime();
            case CHAR:
            case VARCHAR:
            case NCHAR:
            case NVARCHAR:
            case TEXT:
            case NTEXT:
                return this.encodeText;
            case BINARY:
            case VARBINARY:
            case IMAGE:
            case ROWVERSION:
                return this.encodeBinary;
            case UNIQUEIDENTIFIER:
                return this.encodeUuid;
            case XML:
                return this.encodeXml;
            case MONEY:
                return this.encodeMoney;
            default:
                return type.getObjectId();
        }
    }

    boolean canDecodeTextExtension(int dataType, Format format, boolean categoryMatch) {
        if (categoryMatch) {
            return true;
        }
        return format == FORMAT_TEXT && !KingbaseESObjectId.isValid(dataType);
    }

    static boolean equalsProtocolType(int dataType, KingbaseESObjectId expected) {
        return KingbaseESObjectId.isValid(dataType) && KingbaseESObjectId.valueOf(dataType) == expected;
    }

    static boolean isProtocolOid(int dataType, Set<KingbaseESObjectId> set) {
        return KingbaseESObjectId.isValid(dataType) && set.contains(KingbaseESObjectId.valueOf(dataType));
    }

    private static void addAll(Set<Integer> target, KingbaseESObjectId... ids) {
        for (KingbaseESObjectId id : ids) {
            target.add(id.getObjectId());
        }
    }

}
