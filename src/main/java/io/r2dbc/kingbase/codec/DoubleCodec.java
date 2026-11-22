/*
 * Copyright 2017 the original author or authors.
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

import static io.r2dbc.kingbase.codec.KingbaseESObjectId.FLOAT8;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.FLOAT8_ARRAY;

final class DoubleCodec extends AbstractNumericCodec<Double> implements PrimitiveWrapperCodecProvider<Double> {

    DoubleCodec(ByteBufAllocator byteBufAllocator) {
        super(Double.class, byteBufAllocator);
    }

    @Override
    public PrimitiveCodec<Double> getPrimitiveCodec() {
        return new PrimitiveCodec<>(Double.TYPE, Double.class, this);
    }

    @Override
    Double doDecode(ByteBuf buffer, KingbaseESTypeIdentifier dataType, Format format, @Nullable Class<? extends Double> type) {
        Assert.requireNonNull(buffer, "byteBuf must not be null");
        Assert.requireNonNull(format, "format must not be null");

        return decodeNumber(buffer, dataType, format, Double.class, Number::doubleValue);
    }

    @Override
    KingbaseESObjectId getDefaultType() {
        return FLOAT8;
    }

    @Override
    public KingbaseESTypeIdentifier getArrayDataType() {
        return FLOAT8_ARRAY;
    }

}
