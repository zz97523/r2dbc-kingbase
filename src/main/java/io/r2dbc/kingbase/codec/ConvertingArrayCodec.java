/*
 * Copyright 2021 the original author or authors.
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

package io.r2dbc.kingbase.codec;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.r2dbc.kingbase.message.Format;
import io.r2dbc.kingbase.util.Assert;

import java.lang.reflect.Array;
import java.util.EnumSet;
import java.util.Set;

import static io.r2dbc.kingbase.codec.KingbaseESObjectId.DATE_ARRAY;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.FLOAT4_ARRAY;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.FLOAT8_ARRAY;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.INT2_ARRAY;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.INT4_ARRAY;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.INT8_ARRAY;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.NUMERIC_ARRAY;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.OID_ARRAY;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TIMESTAMPTZ_ARRAY;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TIMESTAMP_ARRAY;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TIMETZ_ARRAY;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TIME_ARRAY;
import static io.r2dbc.kingbase.message.Format.FORMAT_BINARY;

/**
 * Array codec that is capable of conversion by accepting a range of OID's delegating to a specific target codec.
 *
 * @param <T>
 */
final class ConvertingArrayCodec<T> extends ArrayCodec<T> implements PreferredCodec {

    static final Set<KingbaseESObjectId> NUMERIC_ARRAY_TYPES = EnumSet.of(INT2_ARRAY, INT4_ARRAY, INT8_ARRAY, FLOAT4_ARRAY, FLOAT8_ARRAY, NUMERIC_ARRAY, OID_ARRAY);

    static final Set<KingbaseESObjectId> DATE_ARRAY_TYPES = EnumSet.of(DATE_ARRAY, TIMESTAMP_ARRAY, TIMESTAMPTZ_ARRAY, TIME_ARRAY, TIMETZ_ARRAY);

    private final ArrayCodecDelegate<T> delegate;

    private final Class<T> componentType;

    private final Class<?> arrayClass;

    private final Set<KingbaseESObjectId> supportedTypes;

    public ConvertingArrayCodec(ByteBufAllocator byteBufAllocator, ArrayCodecDelegate<T> delegate, Class<T> componentType, Set<KingbaseESObjectId> supportedTypes) {
        super(byteBufAllocator, delegate, componentType);
        this.delegate = delegate;
        this.componentType = componentType;
        this.arrayClass = Array.newInstance(this.componentType, 0).getClass();
        this.supportedTypes = supportedTypes;
    }

    @Override
    public boolean isPreferred(int dataType, Format format, Class<?> type) {
        return type == Object.class && dataType == getDelegate().getArrayDataType().getObjectId();
    }

    @Override
    public boolean canDecode(int dataType, Format format, Class<?> type) {
        return KingbaseESObjectId.isValid(dataType) && this.supportedTypes.contains(KingbaseESObjectId.valueOf(dataType)) &&
            (type.isAssignableFrom(this.arrayClass) || (type.isArray() && getActualComponentType(type).isAssignableFrom(getComponentType())));
    }

    @Override
    Object[] doDecode(ByteBuf buffer, KingbaseESTypeIdentifier dataType, Format format, Class<? extends Object[]> type) {
        Assert.requireNonNull(buffer, "byteBuf must not be null");
        Assert.requireNonNull(format, "format must not be null");
        Assert.requireNonNull(type, "type must not be null");

        if (FORMAT_BINARY == format) {
            return decodeBinary(buffer, dataType, this.delegate, this.componentType, type);
        } else {
            return decodeText(buffer, dataType, ArrayCodec.COMMA, this.delegate, this.componentType, type);
        }
    }

}
