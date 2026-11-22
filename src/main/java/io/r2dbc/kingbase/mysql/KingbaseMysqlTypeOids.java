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

import io.r2dbc.kingbase.api.KingbaseESConnection;
import io.r2dbc.kingbase.codec.KingbaseESTypeIdentifier;
import io.r2dbc.kingbase.codec.KingbaseESObjectId;
import io.r2dbc.kingbase.message.Format;
import io.r2dbc.spi.R2dbcNonTransientResourceException;
import io.r2dbc.spi.R2dbcType;
import reactor.core.publisher.Mono;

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
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.DATE;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.FLOAT4;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.FLOAT8;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.INT2;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.INT4;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.INT8;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.INTERVAL;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.JSON;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.JSONB;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.JSONB_ARRAY;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.JSON_ARRAY;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.MONEY;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.MONEY_ARRAY;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.NUMERIC;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.OID;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.POINT;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.POINT_ARRAY;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TEXT;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TIME;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TIMESTAMP;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TIMESTAMPTZ;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TIMETZ;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.VARBIT;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.VARCHAR;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.XML;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.XML_ARRAY;
import static io.r2dbc.kingbase.message.Format.FORMAT_TEXT;

/**
 * OID catalog for KingbaseES <strong>MySQL compatibility mode</strong> on the PostgreSQL wire.
 * <p>
 * Kingbase reuses the PostgreSQL protocol but may expose MySQL-named types under <em>non-standard</em> OIDs
 * (e.g. {@code date=7944}, {@code time≈7950}). Codecs must not assume only {@link KingbaseESObjectId}
 * values — those are the stock PostgreSQL catalog, not Kingbase's MySQL-mode catalog.
 * <p>
 * OIDs are resolved from {@code pg_catalog.pg_type} at connect time (same pattern as
 * {@link io.r2dbc.kingbase.codec.BuiltinDynamicCodecs}). Hardcoded JDBC OID numbers are
 * <strong>not</strong> used as defaults — versions/builds may differ; {@code pg_type} is authoritative.
 */
final class KingbaseMysqlTypeOids {

    private static final String SYSTEM_CATALOG = "pg_catalog";

    /**
     * MySQL-mode typenames commonly present in Kingbase {@code pg_type}.
     */
    private static final List<String> LOOKUP_TYPENAMES = Collections.unmodifiableList(Arrays.asList(
        "date", "time", "timetz", "datetime", "timestamp", "timestamptz", "year", "bit", "varbit",
        "tinyint", "int1", "smallint", "mediumint", "int3", "middleint",
        "int", "integer", "bigint", "int unsigned", "bigint unsigned",
        "float", "double", "decimal", "numeric", "money",
        // intentionally omit bare "char" (PostgreSQL 1-byte type); use varchar/text for strings
        "varchar", "text", "tinytext", "mediumtext", "longtext", "bpchar",
        "binary", "varbinary",
        "blob", "tinyblob", "mediumblob", "longblob", "bytea",
        "clob", "nclob", "bpcharbyte", "varcharbyte", "rowid",
        "bool", "boolean",
        "enum", "set", "json", "jsonb", "xml", "point", "cidr"
    ));

    private final Set<Integer> dateOids = new HashSet<>();

    private final Set<Integer> timeOids = new HashSet<>();

    private final Set<Integer> timestampOids = new HashSet<>();

    private final Set<Integer> numericOids = new HashSet<>();

    private final Set<Integer> intUnsignedOids = new HashSet<>();

    private final Set<Integer> bigintUnsignedOids = new HashSet<>();

    private final Set<Integer> textOids = new HashSet<>();

    private final Set<Integer> binaryOids = new HashSet<>();

    private final Set<Integer> bitOids = new HashSet<>();

    private final Set<Integer> cidrOids = new HashSet<>();

    private final Set<Integer> yearOids = new HashSet<>();

    private final Set<Integer> booleanOids = new HashSet<>();

    private final Set<Integer> rowidOids = new HashSet<>();

    private final Set<Integer> moneyOids = new HashSet<>();

    private final Set<Integer> enumOids = new HashSet<>();

    private final Set<Integer> setOids = new HashSet<>();

    private final Set<Integer> jsonOids = new HashSet<>();

    private final Set<Integer> jsonbOids = new HashSet<>();

    private final Set<Integer> xmlOids = new HashSet<>();

    private final Set<Integer> pointOids = new HashSet<>();

    private final Map<String, Integer> arrayOids = new HashMap<>();

    private final Map<String, Integer> namedOids = new HashMap<>();

    private int encodeDate = DATE.getObjectId();

    private int encodeTime = TIME.getObjectId();

    private int encodeTimetz = TIMETZ.getObjectId();

    private int encodeTimestamp = TIMESTAMP.getObjectId();

    private int encodeMysqlTimestamp = TIMESTAMPTZ.getObjectId();

    private int encodeTimestamptz = TIMESTAMPTZ.getObjectId();

    private int encodeYear = INT2.getObjectId();

    /**
     * r2dbc-mysql encodes boolean as TINYINT 0/1 → INT2 on the PostgreSQL wire.
     * Kingbase tinyint OIDs from {@code pg_type} are used for decode categories.
     */
    private int encodeBoolean = INT2.getObjectId();

    private int encodeBigintUnsigned = NUMERIC.getObjectId();

    private int encodeBitAsInt = INT8.getObjectId();

    private int encodeVarbit = VARBIT.getObjectId();

    private int encodeText = VARCHAR.getObjectId();

    private int encodeBinary = BYTEA.getObjectId();

    private int encodeRowid = VARCHAR.getObjectId();

    private int encodeMoney = MONEY.getObjectId();

    private int encodeJson = JSON.getObjectId();

    private int encodeJsonb = JSONB.getObjectId();

    private int encodeXml = XML.getObjectId();

    private int encodePoint = POINT.getObjectId();

    private KingbaseMysqlTypeOids() {
    }

    /**
     * Stock PostgreSQL OIDs only (unit tests / fallback when {@code pg_type} lookup fails).
     */
    static KingbaseMysqlTypeOids protocolDefaults() {
        KingbaseMysqlTypeOids oids = new KingbaseMysqlTypeOids();
        oids.seedKingbaseES();
        return oids;
    }

    static KingbaseMysqlTypeOids withNamedTypes(Map<String, Integer> types) {
        KingbaseMysqlTypeOids oids = protocolDefaults();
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
     * Load Kingbase MySQL-mode type OIDs from {@code pg_type}, then merge with PostgreSQL defaults.
     */
    static Mono<KingbaseMysqlTypeOids> load(KingbaseESConnection connection) {
        KingbaseMysqlTypeOids oids = protocolDefaults();
        return KingbaseMysqlTypeLoader.loadInto(oids, connection, LOOKUP_TYPENAMES)
            .thenReturn(oids)
            .onErrorMap(error -> new R2dbcNonTransientResourceException(
                "Cannot resolve Kingbase MySQL compatibility type OIDs", error));
    }

    private void seedKingbaseES() {
        addAll(this.dateOids, DATE);
        addAll(this.timeOids, TIME, TIMETZ, INTERVAL);
        addAll(this.timestampOids, TIMESTAMP, TIMESTAMPTZ, DATE);
        addAll(this.numericOids, INT2, INT4, INT8, FLOAT4, FLOAT8, NUMERIC, OID);
        addAll(this.textOids, TEXT, VARCHAR, BPCHAR);
        addAll(this.binaryOids, BYTEA);
        addAll(this.bitOids, BIT, VARBIT, BYTEA, INT2, INT4, INT8);
        addAll(this.yearOids, INT2, INT4, INT8, NUMERIC);
        addAll(this.booleanOids, BOOL, INT2, INT4, INT8, NUMERIC);
        addAll(this.moneyOids, MONEY);
        addAll(this.jsonOids, JSON, JSONB);
        addAll(this.jsonbOids, JSONB);
        addAll(this.xmlOids, XML);
        addAll(this.pointOids, POINT);
        this.namedOids.put("money", MONEY.getObjectId());
        this.namedOids.put("json", JSON.getObjectId());
        this.namedOids.put("jsonb", JSONB.getObjectId());
        this.namedOids.put("xml", XML.getObjectId());
        this.namedOids.put("point", POINT.getObjectId());
        this.arrayOids.put("money", MONEY_ARRAY.getObjectId());
        this.arrayOids.put("json", JSON_ARRAY.getObjectId());
        this.arrayOids.put("jsonb", JSONB_ARRAY.getObjectId());
        this.arrayOids.put("xml", XML_ARRAY.getObjectId());
        this.arrayOids.put("point", POINT_ARRAY.getObjectId());
        // date/time columns also readable as text on the wire
        this.dateOids.addAll(this.textOids);
        this.timeOids.addAll(this.textOids);
        this.timestampOids.addAll(this.textOids);
        this.yearOids.addAll(this.textOids);
        this.bitOids.addAll(this.textOids);
        this.numericOids.addAll(this.textOids);
        this.booleanOids.addAll(this.textOids);
    }

    private void accept(String typname, int oid) {
        accept(typname, oid, null, 0);
    }

    void accept(String typname, int oid, String namespace, int arrayOid) {
        if (typname == null) {
            return;
        }
        boolean systemCatalog = SYSTEM_CATALOG.equals(namespace);
        String name = typname.toLowerCase(Locale.ROOT);
        if (!this.namedOids.containsKey(name) || !systemCatalog) {
            this.namedOids.put(name, oid);
        }
        if (arrayOid > 0 && (!this.arrayOids.containsKey(name) || !systemCatalog)) {
            this.arrayOids.put(name, arrayOid);
        }
        switch (name) {
            case "date":
                this.dateOids.add(oid);
                this.timestampOids.add(oid);
                if (!systemCatalog) {
                    this.encodeDate = oid;
                }
                break;
            case "time":
                this.timeOids.add(oid);
                if (!systemCatalog) {
                    this.encodeTime = oid;
                }
                break;
            case "timetz":
                this.timeOids.add(oid);
                if (!systemCatalog || !KingbaseESObjectId.isValid(oid)) {
                    this.encodeTimetz = oid;
                }
                break;
            case "datetime":
                this.timestampOids.add(oid);
                this.dateOids.add(oid);
                if (!systemCatalog) {
                    this.encodeTimestamp = oid;
                }
                break;
            case "timestamp":
                this.timestampOids.add(oid);
                if (!systemCatalog) {
                    this.encodeMysqlTimestamp = oid;
                }
                break;
            case "timestamptz":
                this.timestampOids.add(oid);
                if (!systemCatalog || !KingbaseESObjectId.isValid(oid)) {
                    this.encodeTimestamptz = oid;
                }
                break;
            case "year":
                this.yearOids.add(oid);
                this.numericOids.add(oid);
                this.dateOids.add(oid);
                if (!systemCatalog || !KingbaseESObjectId.isValid(oid)) {
                    this.encodeYear = oid;
                }
                break;
            case "bit":
                this.bitOids.add(oid);
                this.booleanOids.add(oid);
                break;
            case "varbit":
                this.bitOids.add(oid);
                if (!systemCatalog || !KingbaseESObjectId.isValid(oid)) {
                    this.encodeVarbit = oid;
                }
                break;
            case "tinyint":
            case "int1":
                this.encodeBoolean = oid;
                this.numericOids.add(oid);
                this.bitOids.add(oid);
                this.yearOids.add(oid);
                this.booleanOids.add(oid);
                break;
            case "smallint":
            case "mediumint":
            case "int3":
            case "middleint":
            case "int":
            case "integer":
            case "bigint":
            case "float":
            case "double":
            case "decimal":
            case "numeric":
                this.numericOids.add(oid);
                this.bitOids.add(oid);
                this.yearOids.add(oid);
                this.booleanOids.add(oid);
                break;
            case "money":
                this.moneyOids.add(oid);
                this.encodeMoney = oid;
                break;
            case "int unsigned":
                this.numericOids.add(oid);
                this.intUnsignedOids.add(oid);
                break;
            case "bigint unsigned":
                this.numericOids.add(oid);
                this.bigintUnsignedOids.add(oid);
                this.encodeBigintUnsigned = oid;
                break;
            case "bpchar":
            case "bpcharbyte":
                this.textOids.add(oid);
                break;
            case "varchar":
            case "varcharbyte":
            case "text":
            case "tinytext":
            case "mediumtext":
            case "longtext":
            case "clob":
            case "nclob":
                this.textOids.add(oid);
                this.dateOids.add(oid);
                this.timeOids.add(oid);
                this.timestampOids.add(oid);
                // Prefer unbounded text types for default string encode
                if ("text".equals(name) || "longtext".equals(name) || "mediumtext".equals(name)
                    || "tinytext".equals(name) || "clob".equals(name) || "nclob".equals(name)
                    || this.encodeText == VARCHAR.getObjectId()) {
                    this.encodeText = oid;
                }
                break;
            case "binary":
            case "varbinary":
            case "blob":
            case "tinyblob":
            case "mediumblob":
            case "longblob":
            case "bytea":
                this.binaryOids.add(oid);
                this.bitOids.add(oid);
                if (!"bytea".equals(name) && (this.encodeBinary == BYTEA.getObjectId()
                    || "varbinary".equals(name))) {
                    this.encodeBinary = oid;
                }
                break;
            case "bool":
            case "boolean":
                this.numericOids.add(oid);
                this.booleanOids.add(oid);
                break;
            case "rowid":
                this.rowidOids.add(oid);
                this.textOids.add(oid);
                this.encodeRowid = oid;
                break;
            case "enum":
                this.enumOids.add(oid);
                this.textOids.add(oid);
                break;
            case "set":
                this.setOids.add(oid);
                this.textOids.add(oid);
                break;
            case "json":
                this.jsonOids.add(oid);
                this.encodeJson = oid;
                break;
            case "jsonb":
                this.jsonOids.add(oid);
                this.jsonbOids.add(oid);
                this.encodeJsonb = oid;
                break;
            case "xml":
                this.xmlOids.add(oid);
                this.encodeXml = oid;
                break;
            case "point":
                this.pointOids.add(oid);
                this.encodePoint = oid;
                break;
            case "cidr":
                this.cidrOids.add(oid);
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

    boolean isIntUnsigned(int oid) {
        return this.intUnsignedOids.contains(oid);
    }

    boolean isBigintUnsigned(int oid) {
        return this.bigintUnsignedOids.contains(oid);
    }

    boolean isText(int oid) {
        return this.textOids.contains(oid);
    }

    boolean isBinary(int oid) {
        return this.binaryOids.contains(oid) || equalsProtocolType(oid, BYTEA);
    }

    boolean isBit(int oid) {
        return this.bitOids.contains(oid);
    }

    boolean isCidr(int oid) {
        return this.cidrOids.contains(oid);
    }

    boolean isYear(int oid) {
        return this.yearOids.contains(oid);
    }

    boolean isBoolean(int oid) {
        return this.booleanOids.contains(oid);
    }

    boolean isRowid(int oid) {
        return this.rowidOids.contains(oid);
    }

    boolean isMoney(int oid) {
        return this.moneyOids.contains(oid);
    }

    boolean isEnum(int oid) {
        return this.enumOids.contains(oid);
    }

    boolean isSet(int oid) {
        return this.setOids.contains(oid);
    }

    boolean isJson(int oid) {
        return this.jsonOids.contains(oid);
    }

    boolean isJsonb(int oid) {
        return this.jsonbOids.contains(oid);
    }

    boolean isXml(int oid) {
        return this.xmlOids.contains(oid);
    }

    boolean isPoint(int oid) {
        return this.pointOids.contains(oid);
    }

    int encodeDate() {
        return this.encodeDate;
    }

    int encodeTime() {
        return this.encodeTime;
    }

    int encodeTimetz() {
        return this.encodeTimetz;
    }

    int encodeTimestamp() {
        return this.encodeTimestamp;
    }

    int encodeMysqlTimestamp() {
        return this.encodeMysqlTimestamp;
    }

    int encodeTimestamptz() {
        return this.encodeTimestamptz;
    }

    int encodeYear() {
        return this.encodeYear;
    }

    int encodeBoolean() {
        return firstOid(this.encodeBoolean, "tinyint", "int1");
    }

    int encodeBigintUnsigned() {
        return this.encodeBigintUnsigned;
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
        return firstOid(this.encodeBinary, "varbinary", "binary", "blob", "bytea");
    }

    int encodeRowid() {
        return this.encodeRowid;
    }

    int encodeMoney() {
        return this.encodeMoney;
    }

    int encodeJson() {
        return this.encodeJson;
    }

    int encodeJsonb() {
        return this.encodeJsonb;
    }

    int encodeXml() {
        return this.encodeXml;
    }

    int encodePoint() {
        return this.encodePoint;
    }

    KingbaseESTypeIdentifier r2dbcType(R2dbcType type) {
        final int oid;
        switch (type) {
            case NCHAR:
            case CHAR:
                oid = firstOid(this.encodeText, "bpcharbyte", "bpchar", "varchar");
                break;
            case NVARCHAR:
            case VARCHAR:
                oid = firstOid(this.encodeText, "varcharbyte", "varchar", "text");
                break;
            case CLOB:
            case NCLOB:
                oid = firstOid(this.encodeText, "clob", "nclob", "longtext", "text");
                break;
            case BOOLEAN:
                oid = encodeBoolean();
                break;
            case BINARY:
                oid = firstOid(encodeBinary(), "binary", "varbinary", "bytea");
                break;
            case VARBINARY:
                oid = firstOid(encodeBinary(), "varbinary", "binary", "bytea");
                break;
            case BLOB:
                oid = firstOid(encodeBinary(), "blob", "longblob", "mediumblob", "tinyblob", "varbinary", "bytea");
                break;
            case TINYINT:
                oid = firstOid(INT2.getObjectId(), "tinyint", "int1");
                break;
            case SMALLINT:
                oid = firstOid(INT2.getObjectId(), "smallint");
                break;
            case INTEGER:
                oid = firstOid(INT4.getObjectId(), "int", "integer");
                break;
            case BIGINT:
                oid = firstOid(INT8.getObjectId(), "bigint");
                break;
            case NUMERIC:
            case DECIMAL:
                oid = firstOid(NUMERIC.getObjectId(), "decimal", "numeric");
                break;
            case REAL:
            case FLOAT:
                oid = firstOid(FLOAT4.getObjectId(), "float");
                break;
            case DOUBLE:
                oid = firstOid(FLOAT8.getObjectId(), "double");
                break;
            case DATE:
                oid = this.encodeDate;
                break;
            case TIME:
                oid = this.encodeTime;
                break;
            case TIME_WITH_TIME_ZONE:
                oid = this.encodeTimetz;
                break;
            case TIMESTAMP:
                oid = this.encodeTimestamp;
                break;
            case TIMESTAMP_WITH_TIME_ZONE:
                oid = this.encodeTimestamptz;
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
            if (oid > 0) {
                return oid;
            }
        }
        return fallback;
    }

    int encodeOid(KingbaseMysqlType type) {
        switch (type) {
            case TINYINT:
                return firstOid(INT2.getObjectId(), "tinyint", "int1");
            case SMALLINT:
                return firstOid(INT2.getObjectId(), "smallint");
            case INT:
                return firstOid(INT4.getObjectId(), "int", "integer");
            case BIGINT:
                return firstOid(INT8.getObjectId(), "bigint");
            case FLOAT:
                return firstOid(FLOAT4.getObjectId(), "float");
            case DOUBLE:
                return firstOid(FLOAT8.getObjectId(), "double");
            case DECIMAL:
                return firstOid(NUMERIC.getObjectId(), "decimal", "numeric");
            case MONEY:
                return this.encodeMoney;
            case BIT:
                return encodeBitAsInt();
            case VARBIT:
                return encodeVarbit();
            case YEAR:
                return this.encodeYear;
            case DATE:
                return this.encodeDate;
            case TIME:
                return this.encodeTime;
            case TIMETZ:
                return this.encodeTimetz;
            case DATETIME:
                return this.encodeTimestamp;
            case TIMESTAMP:
                return this.encodeMysqlTimestamp;
            case TIMESTAMPTZ:
                return this.encodeTimestamptz;
            case VARCHAR:
            case TEXT:
                return this.encodeText;
            case BLOB:
                return encodeBinary();
            case ROWID:
                return this.encodeRowid;
            case BOOLEAN:
                return encodeBoolean();
            default:
                return type.getObjectId();
        }
    }

    int oid(String typname) {
        Integer oid = this.namedOids.get(typname.toLowerCase(Locale.ROOT));
        return oid == null ? 0 : oid;
    }

    int arrayOid(String typname) {
        Integer oid = this.arrayOids.get(typname.toLowerCase(Locale.ROOT));
        return oid == null ? 0 : oid;
    }

    /**
     * Whether this OID may be decoded for {@code javaType} using PostgreSQL-wire <strong>text</strong> payloads.
     * <p>
     * Kingbase MySQL-mode types often use OIDs outside {@link KingbaseESObjectId}; the wire format is
     * still PostgreSQL text/binary, not the MySQL client protocol.
     */
    boolean canDecodeTextExtension(int dataType, Format format, boolean categoryMatch) {
        if (categoryMatch) {
            return true;
        }
        // Unknown / Kingbase-specific OID: accept text format and parse as PostgreSQL text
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
