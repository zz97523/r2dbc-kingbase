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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.r2dbc.kingbase.client.EncodedParameter;
import io.r2dbc.kingbase.codec.Codec;
import io.r2dbc.kingbase.codec.CodecMetadata;
import io.r2dbc.kingbase.codec.KingbaseESTypeIdentifier;
import io.r2dbc.kingbase.codec.KingbaseESObjectId;
import io.r2dbc.kingbase.message.Format;
import io.r2dbc.kingbase.util.Assert;
import io.r2dbc.kingbase.util.ByteBufUtils;
import javax.annotation.Nullable;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;

import static io.r2dbc.kingbase.client.EncodedParameter.NULL_VALUE;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.BIT;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.BOOL;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.BPCHAR;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.INT2;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.INT4;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.INT8;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.NUMERIC;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TEXT;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.VARCHAR;
import static io.r2dbc.kingbase.message.Format.FORMAT_BINARY;
import static io.r2dbc.kingbase.message.Format.FORMAT_TEXT;

/**
 * SQL Server-oriented boolean codec for KingbaseES SQL Server mode (aligned with r2dbc-mssql
 * {@code BooleanCodec}).
 * <p>
 * Encodes as text {@code "1"}/{@code "0"} with OID {@code int2} (BIT/TINYINT stand-in on the PostgreSQL wire).
 * Decodes numeric/text as nonzero → {@code true}.
 */
final class KingbaseSqlServerBooleanCodec implements Codec<Boolean>, CodecMetadata {

    private static final Set<KingbaseESObjectId> DECODE_TYPES = EnumSet.of(
        BOOL, INT2, INT4, INT8, NUMERIC, TEXT, VARCHAR, BPCHAR
    );

    private final ByteBufAllocator allocator;

    private final KingbaseSqlServerTypeOids typeOids;

    KingbaseSqlServerBooleanCodec(ByteBufAllocator allocator) {
        this(allocator, KingbaseSqlServerTypeOids.protocolDefaults());
    }

    KingbaseSqlServerBooleanCodec(ByteBufAllocator allocator, KingbaseSqlServerTypeOids typeOids) {
        this.allocator = Assert.requireNonNull(allocator, "allocator must not be null");
        this.typeOids = Assert.requireNonNull(typeOids, "typeOids must not be null");
    }

    @Override
    public Class<?> type() {
        return Boolean.class;
    }

    @Override
    public Iterable<KingbaseESTypeIdentifier> getDataTypes() {
        return Collections.singleton((KingbaseESTypeIdentifier) () -> this.typeOids.encodeBitAsInt());
    }

    @Override
    public boolean canDecode(int dataType, Format format, Class<?> type) {
        Assert.requireNonNull(format, "format must not be null");
        Assert.requireNonNull(type, "type must not be null");

        if (type == Object.class) {
            return this.typeOids.isDefaultBoolean(dataType);
        }
        if (!(type == Boolean.class || type == Boolean.TYPE)) {
            return false;
        }
        boolean known = KingbaseESObjectId.isValid(dataType)
            && DECODE_TYPES.contains(KingbaseESObjectId.valueOf(dataType));
        return this.typeOids.canDecodeTextExtension(dataType, format,
            known || this.typeOids.isBoolean(dataType) || this.typeOids.isNumeric(dataType)
                || this.typeOids.isBit(dataType) || this.typeOids.isText(dataType));
    }

    @Override
    public boolean canEncode(Object value) {
        return value instanceof Boolean;
    }

    @Override
    public boolean canEncodeNull(Class<?> type) {
        return type == Boolean.class || type == Boolean.TYPE;
    }

    @Override
    public @Nullable Boolean decode(@Nullable ByteBuf buffer, int dataType, Format format, Class<? extends Boolean> type) {
        if (buffer == null) {
            return null;
        }

        if (format == FORMAT_BINARY) {
            if (dataType == this.typeOids.oid("bit")) {
                return buffer.readUnsignedByte() != 0;
            }
            KingbaseESObjectId oid = this.typeOids.binaryProtocolType(dataType);
            if (oid == null && KingbaseESObjectId.isValid(dataType)) {
                oid = KingbaseESObjectId.valueOf(dataType);
            }
            if (oid != null) {
            switch (oid) {
                case BOOL:
                    return buffer.readBoolean();
                case INT2:
                    return buffer.readShort() != 0;
                case INT4:
                    return buffer.readInt() != 0;
                case INT8:
                    return buffer.readLong() != 0L;
                case NUMERIC:
                    return KingbaseSqlServerCodecSupport.decodeNumber(buffer, dataType, format,
                        this.typeOids).doubleValue() != 0D;
                case BIT:
                case VARBIT:
                    int length = buffer.readInt();
                    return length > 0 && (buffer.readUnsignedByte() & 0x80) != 0;
                default:
                    break;
            }
            }
        }

        String text = ByteBufUtils.decode(buffer).trim();
        if (text.isEmpty()) {
            return false;
        }

        // r2dbc-mssql: BIT is 0/1; also accept common bool literals
        if ("1".equals(text)
            || "t".equalsIgnoreCase(text)
            || "true".equalsIgnoreCase(text)
            || "y".equalsIgnoreCase(text)
            || "yes".equalsIgnoreCase(text)
            || "on".equalsIgnoreCase(text)) {
            return true;
        }
        if ("0".equals(text)
            || "f".equalsIgnoreCase(text)
            || "false".equalsIgnoreCase(text)
            || "n".equalsIgnoreCase(text)
            || "no".equalsIgnoreCase(text)
            || "off".equalsIgnoreCase(text)) {
            return false;
        }

        try {
            return new BigDecimal(text).compareTo(BigDecimal.ZERO) != 0;
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException("Cannot decode boolean from value '" + text + "'", ex);
        }
    }

    @Override
    public EncodedParameter encode(Object value) {
        return encode(value, this.typeOids.encodeBitAsInt());
    }

    @Override
    public EncodedParameter encode(Object value, int dataType) {
        Assert.requireNonNull(value, "value must not be null");
        boolean flag = (Boolean) value;

        // SQL Server BIT/TINYINT：始终 0/1 文本，不用 PostgreSQL bool(t/f) 或 pg_catalog.bit
        int oid = KingbaseSqlServerCodecSupport.resolveBindOid(dataType, this.typeOids.encodeBitAsInt());
        if (KingbaseESObjectId.isValid(oid)) {
            KingbaseESObjectId protocolType = KingbaseESObjectId.valueOf(oid);
            if (protocolType == BOOL || protocolType == BIT) {
                oid = this.typeOids.encodeBitAsInt();
            }
        }
        return new EncodedParameter(FORMAT_TEXT, oid,
            Mono.fromSupplier(() -> ByteBufUtils.encode(this.allocator, flag ? "1" : "0")));
    }

    @Override
    public EncodedParameter encodeNull() {
        return new EncodedParameter(FORMAT_BINARY, this.typeOids.encodeBitAsInt(), NULL_VALUE);
    }

}
