/*
 * Copyright 2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 */
package io.r2dbc.kingbase.sqlserver;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.r2dbc.kingbase.client.EncodedParameter;
import io.r2dbc.kingbase.codec.Codec;
import io.r2dbc.kingbase.codec.CodecMetadata;
import io.r2dbc.kingbase.codec.KingbaseESTypeIdentifier;
import io.r2dbc.kingbase.message.Format;
import io.r2dbc.kingbase.util.Assert;
import io.r2dbc.kingbase.util.ByteBufUtils;
import org.jspecify.annotations.Nullable;

import java.time.DayOfWeek;
import java.time.Month;
import java.time.MonthDay;
import java.time.Period;
import java.time.Year;
import java.time.YearMonth;
import java.util.Collections;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.ToIntFunction;

import static io.r2dbc.kingbase.sqlserver.KingbaseSqlServerCodecSupport.decodeNumber;
import static io.r2dbc.kingbase.sqlserver.KingbaseSqlServerCodecSupport.encodeText;
import static io.r2dbc.kingbase.sqlserver.KingbaseSqlServerCodecSupport.nullParameter;
import static io.r2dbc.kingbase.sqlserver.KingbaseSqlServerCodecSupport.resolveBindOid;
import static io.r2dbc.kingbase.sqlserver.KingbaseSqlServerCodecSupport.resolveTextBindOid;

/** SQL Server-mode adapters for Java time codecs introduced in the 1.0 line. */
final class KingbaseSqlServerJavaTimeCodecs {

    private KingbaseSqlServerJavaTimeCodecs() {
    }

    static Codec<?> dayOfWeek(ByteBufAllocator allocator, KingbaseSqlServerTypeOids typeOids) {
        return new NumericCodec<>(allocator, typeOids, DayOfWeek.class,
            DayOfWeek::getValue, DayOfWeek::of);
    }

    static Codec<?> month(ByteBufAllocator allocator, KingbaseSqlServerTypeOids typeOids) {
        return new NumericCodec<>(allocator, typeOids, Month.class, Month::getValue, Month::of);
    }

    static Codec<?> year(ByteBufAllocator allocator, KingbaseSqlServerTypeOids typeOids) {
        return new NumericCodec<>(allocator, typeOids, Year.class, Year::getValue, Year::of);
    }

    static Codec<?> monthDay(ByteBufAllocator allocator, KingbaseSqlServerTypeOids typeOids) {
        return new TextCodec<>(allocator, typeOids, MonthDay.class, MonthDay::toString, MonthDay::parse);
    }

    static Codec<?> yearMonth(ByteBufAllocator allocator, KingbaseSqlServerTypeOids typeOids) {
        return new TextCodec<>(allocator, typeOids, YearMonth.class, YearMonth::toString, YearMonth::parse);
    }

    static Codec<?> period(ByteBufAllocator allocator, KingbaseSqlServerTypeOids typeOids) {
        return new TextCodec<>(allocator, typeOids, Period.class, Period::toString, Period::parse);
    }

    private abstract static class BaseCodec<T> implements Codec<T>, CodecMetadata {
        final ByteBufAllocator allocator;
        final KingbaseSqlServerTypeOids typeOids;
        final Class<T> javaType;

        BaseCodec(ByteBufAllocator allocator, KingbaseSqlServerTypeOids typeOids, Class<T> javaType) {
            this.allocator = Assert.requireNonNull(allocator, "allocator must not be null");
            this.typeOids = Assert.requireNonNull(typeOids, "typeOids must not be null");
            this.javaType = Assert.requireNonNull(javaType, "javaType must not be null");
        }

        @Override
        public Class<?> type() {
            return this.javaType;
        }

        @Override
        public boolean canEncode(Object value) {
            return this.javaType.isInstance(value);
        }

        @Override
        public boolean canEncodeNull(Class<?> type) {
            return type == this.javaType;
        }

        @Override
        public @Nullable T decode(@Nullable ByteBuf buffer, int dataType, Format format,
                                  Class<? extends T> type) {
            return buffer == null ? null : decodeValue(buffer, dataType, format);
        }

        abstract T decodeValue(ByteBuf buffer, int dataType, Format format);
    }

    private static final class NumericCodec<T> extends BaseCodec<T> {
        private final ToIntFunction<T> encoder;
        private final IntFunction<T> decoder;

        NumericCodec(ByteBufAllocator allocator, KingbaseSqlServerTypeOids typeOids, Class<T> javaType,
                     ToIntFunction<T> encoder, IntFunction<T> decoder) {
            super(allocator, typeOids, javaType);
            this.encoder = encoder;
            this.decoder = decoder;
        }

        @Override
        public Iterable<? extends KingbaseESTypeIdentifier> getDataTypes() {
            return Collections.singleton((KingbaseESTypeIdentifier) this::numericOid);
        }

        @Override
        public boolean canDecode(int dataType, Format format, Class<?> type) {
            return type == this.javaType && this.typeOids.canDecodeTextExtension(dataType, format,
                this.typeOids.isNumeric(dataType) || this.typeOids.isText(dataType));
        }

        @Override
        T decodeValue(ByteBuf buffer, int dataType, Format format) {
            return this.decoder.apply(decodeNumber(buffer, dataType, format, this.typeOids).intValue());
        }

        @Override
        public EncodedParameter encode(Object value) {
            return encode(value, numericOid());
        }

        @Override
        public EncodedParameter encode(Object value, int dataType) {
            T typed = this.javaType.cast(value);
            int oid = resolveBindOid(dataType, numericOid());
            return encodeText(this.allocator, oid, Integer.toString(this.encoder.applyAsInt(typed)));
        }

        @Override
        public EncodedParameter encodeNull() {
            return nullParameter(numericOid());
        }

        private int numericOid() {
            return this.typeOids.encodeOid(KingbaseSqlServerType.INT);
        }
    }

    private static final class TextCodec<T> extends BaseCodec<T> {
        private final Function<T, String> encoder;
        private final Function<String, T> decoder;

        TextCodec(ByteBufAllocator allocator, KingbaseSqlServerTypeOids typeOids, Class<T> javaType,
                  Function<T, String> encoder, Function<String, T> decoder) {
            super(allocator, typeOids, javaType);
            this.encoder = encoder;
            this.decoder = decoder;
        }

        @Override
        public Iterable<? extends KingbaseESTypeIdentifier> getDataTypes() {
            return Collections.singleton((KingbaseESTypeIdentifier) this.typeOids::encodeText);
        }

        @Override
        public boolean canDecode(int dataType, Format format, Class<?> type) {
            return type == this.javaType && this.typeOids.canDecodeTextExtension(dataType, format,
                this.typeOids.isText(dataType));
        }

        @Override
        T decodeValue(ByteBuf buffer, int dataType, Format format) {
            return this.decoder.apply(ByteBufUtils.decode(buffer).trim());
        }

        @Override
        public EncodedParameter encode(Object value) {
            return encode(value, this.typeOids.encodeText());
        }

        @Override
        public EncodedParameter encode(Object value, int dataType) {
            T typed = this.javaType.cast(value);
            int oid = resolveTextBindOid(dataType, this.typeOids.encodeText());
            return encodeText(this.allocator, oid, this.encoder.apply(typed));
        }

        @Override
        public EncodedParameter encodeNull() {
            return nullParameter(this.typeOids.encodeText());
        }
    }
}
