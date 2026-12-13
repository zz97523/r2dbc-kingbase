/*
 * Copyright 2019 the original author or authors.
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
import io.r2dbc.kingbase.util.ByteBufUtils;
import org.jspecify.annotations.Nullable;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.time.temporal.Temporal;
import java.util.EnumSet;
import java.util.Set;
import java.util.function.Function;

import static io.r2dbc.kingbase.codec.KingbaseESObjectId.DATE;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TIME;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TIMESTAMP;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TIMESTAMPTZ;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.TIMETZ;
import static io.r2dbc.kingbase.message.Format.FORMAT_BINARY;

/**
 * Codec to decode all known temporal types.
 *
 * @param <T> the type that is handled by this {@link Codec}
 */
abstract class AbstractTemporalCodec<T extends Temporal> extends BuiltinCodecSupport<T> implements PreferredCodec {

    private static final Set<KingbaseESObjectId> SUPPORTED_TYPES = EnumSet.of(DATE, TIMESTAMP, TIMESTAMPTZ, TIME, TIMETZ);

    private final KingbaseESObjectId postgresType;

    /**
     * Create a new {@link AbstractTemporalCodec}.
     *
     * @param type the type handled by this codec
     */
    AbstractTemporalCodec(Class<T> type, ByteBufAllocator byteBufAllocator, KingbaseESObjectId postgresType, KingbaseESObjectId postgresArrayType, Function<T, String> toTextEncoder) {
        super(type, byteBufAllocator, postgresType, postgresArrayType, toTextEncoder);
        this.postgresType = postgresType;
    }

    @Override
    public boolean isPreferred(int dataType, Format format, Class<?> type) {
        return isPreferenceType(type) && KingbaseESObjectId.isValid(dataType) && KingbaseESObjectId.valueOf(dataType) == getDefaultType();
    }

    @Override
    final boolean doCanDecode(KingbaseESObjectId type, Format format) {
        Assert.requireNonNull(format, "format must not be null");
        Assert.requireNonNull(type, "type must not be null");

        return SUPPORTED_TYPES.contains(type);
    }

    /**
     * Decode {@code buffer} to {@link Temporal} and potentially convert it to {@link Class expectedType} using {@link Function converter} if the decoded type does not match {@code expectedType}.
     *
     * @param buffer       the buffer
     * @param dataType     the KingbaseES type
     * @param format       value format
     * @param expectedType expected result type
     * @param converter    converter to convert from {@link Temporal} into {@code expectedType}
     * @return the decoded value
     */
    T decodeTemporal(ByteBuf buffer, KingbaseESTypeIdentifier dataType, @Nullable Format format, Class<T> expectedType, Function<Temporal, T> converter) {
        Temporal number = decodeTemporal(buffer, KingbaseESObjectId.from(dataType), format);
        return potentiallyConvert(number, expectedType, converter);
    }

    /**
     * Decode {@code buffer} to {@link Temporal} according to {@link KingbaseESObjectId}.
     *
     * @param buffer   the buffer
     * @param dataType the KingbaseES type
     * @param format   value format
     * @return the decoded value
     */
    private Temporal decodeTemporal(ByteBuf buffer, KingbaseESObjectId dataType, @Nullable Format format) {
        Assert.requireNonNull(buffer, "byteBuf must not be null");

        switch (dataType) {

            case TIMESTAMP:
            case TIMESTAMP_ARRAY:
                if (FORMAT_BINARY == format) {
                    return EpochTime.fromLong(buffer.readLong()).toLocalDateTime();
                }

                return KingbaseESDateTimeFormatter.parseLocalDateTime(ByteBufUtils.decode(buffer));
            case DATE:
            case DATE_ARRAY:
                if (FORMAT_BINARY == format) {
                    return LocalDate.ofEpochDay(EpochTime.fromInt(buffer.readInt()).getJavaDays());
                }

                return KingbaseESDateTimeFormatter.parseLocalDate(ByteBufUtils.decode(buffer));
            case TIME:
            case TIME_ARRAY:
                if (FORMAT_BINARY == format) {
                    return LocalTime.ofNanoOfDay(buffer.readLong() * 1000);
                }

                return KingbaseESTimeFormatter.parseLocalTime(ByteBufUtils.decode(buffer));
            case TIMESTAMPTZ:
            case TIMESTAMPTZ_ARRAY:
                if (FORMAT_BINARY == format) {
                    return EpochTime.fromLong(buffer.readLong()).toInstant().atOffset(OffsetDateTime.now().getOffset());
                }
                String timestampWithTimeZone = ByteBufUtils.decode(buffer);
                try {
                    return KingbaseESDateTimeFormatter.parseOffsetDateTime(timestampWithTimeZone);
                } catch (DateTimeParseException noOffset) {
                    // MySQL compatibility mode can return a TIMESTAMPTZ-typed value without an
                    // offset. Preserve its local date-time fields and use UTC as the explicit zone.
                    return LocalDateTime.parse(timestampWithTimeZone.replace(' ', 'T')).atOffset(ZoneOffset.UTC);
                }
            case TIMETZ:
            case TIMETZ_ARRAY:
                if (FORMAT_BINARY == format) {
                    long timeNano = buffer.readLong() * 1000;
                    int offsetSec = -buffer.readInt();
                    return OffsetTime.of(LocalTime.ofNanoOfDay(timeNano), ZoneOffset.ofTotalSeconds(offsetSec));
                }

                return KingbaseESTimeFormatter.parseOffsetTime(ByteBufUtils.decode(buffer));
        }

        throw new UnsupportedOperationException(String.format("Cannot decode value for type %s, format %s", dataType, format));
    }

    /**
     * Returns the {@link KingbaseESObjectId} for to identify whether this codec is the default codec.
     *
     * @return the {@link KingbaseESObjectId} for to identify whether this codec is the default codec
     */
    @Nullable
    KingbaseESObjectId getDefaultType() {
        return this.postgresType;
    }

    static <T> T potentiallyConvert(Temporal temporal, Class<T> expectedType, Function<Temporal, T> converter) {
        return expectedType.isInstance(temporal) ? expectedType.cast(temporal) : converter.apply(temporal);
    }

    private static boolean isPreferenceType(Class<?> type) {
        return type == Object.class || type == Temporal.class;
    }

}
