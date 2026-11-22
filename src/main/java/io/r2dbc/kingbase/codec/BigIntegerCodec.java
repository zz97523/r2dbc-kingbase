/*
 * Copyright 2020 the original author or authors.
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
import org.jspecify.annotations.Nullable;

import java.math.BigDecimal;
import java.math.BigInteger;

import static io.r2dbc.kingbase.codec.KingbaseESObjectId.NUMERIC;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.NUMERIC_ARRAY;

final class BigIntegerCodec extends AbstractNumericCodec<BigInteger> {

    public BigIntegerCodec(ByteBufAllocator byteBufAllocator) {
        super(BigInteger.class, byteBufAllocator);
    }

    @Override
    BigInteger doDecode(ByteBuf buffer, KingbaseESTypeIdentifier dataType, @Nullable Format format, @Nullable Class<? extends BigInteger> type) {
        Assert.requireNonNull(buffer, "byteBuf must not be null");

        return this.decodeNumber(buffer, dataType, format, BigInteger.class, it -> {
            return it instanceof BigDecimal ? ((BigDecimal) it).toBigInteger() : BigInteger.valueOf(it.longValue());
        });
    }

    @Override
    KingbaseESObjectId getDefaultType() {
        return NUMERIC;
    }

    @Override
    public KingbaseESTypeIdentifier getArrayDataType() {
        return NUMERIC_ARRAY;
    }

}
