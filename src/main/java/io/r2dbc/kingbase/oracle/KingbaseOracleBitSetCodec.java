/*
 * Copyright 2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 */

package io.r2dbc.kingbase.oracle;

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
import java.util.BitSet;
import java.util.Arrays;
import java.util.Collections;

import static io.r2dbc.kingbase.client.EncodedParameter.NULL_VALUE;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.BIT;
import static io.r2dbc.kingbase.codec.KingbaseESObjectId.VARBIT;
import static io.r2dbc.kingbase.message.Format.FORMAT_TEXT;
import static io.r2dbc.kingbase.message.Format.FORMAT_BINARY;

/** Oracle-mode codec for PostgreSQL-wire BIT and VARBIT values. */
final class KingbaseOracleBitSetCodec implements Codec<BitSet>, CodecMetadata {

    private final ByteBufAllocator allocator;

    KingbaseOracleBitSetCodec(ByteBufAllocator allocator) {
        this.allocator = Assert.requireNonNull(allocator, "allocator must not be null");
    }

    @Override
    public Class<?> type() {
        return BitSet.class;
    }

    @Override
    public Iterable<Format> getFormats() {
        return Arrays.asList(FORMAT_TEXT, FORMAT_BINARY);
    }

    @Override
    public Iterable<KingbaseESTypeIdentifier> getDataTypes() {
        return Collections.<KingbaseESTypeIdentifier>singleton(VARBIT);
    }

    @Override
    public boolean canDecode(int dataType, Format format, Class<?> type) {
        return type == BitSet.class && isBitString(dataType);
    }

    @Override
    public boolean canEncode(Object value) {
        return value instanceof BitSet;
    }

    @Override
    public boolean canEncodeNull(Class<?> type) {
        return type == BitSet.class;
    }

    @Override
    public @Nullable BitSet decode(@Nullable ByteBuf buffer, int dataType, Format format,
                                   Class<? extends BitSet> type) {
        if (buffer == null) {
            return null;
        }
        if (format == FORMAT_BINARY) {
            int bitLength = buffer.readInt();
            BitSet result = new BitSet(bitLength);
            for (int bit = 0; bit < bitLength; bit++) {
                int byteIndex = bit / 8;
                int bitInByte = 7 - bit % 8;
                if ((buffer.getUnsignedByte(buffer.readerIndex() + byteIndex) & (1 << bitInByte)) != 0) {
                    result.set(bitLength - 1 - bit);
                }
            }
            return result;
        }
        String text = ByteBufUtils.decode(buffer);
        BitSet result = new BitSet(text.length());
        for (int i = 0; i < text.length(); i++) {
            if (text.charAt(text.length() - 1 - i) == '1') {
                result.set(i);
            }
        }
        return result;
    }

    @Override
    public EncodedParameter encode(Object value) {
        return encode(value, VARBIT.getObjectId());
    }

    @Override
    public EncodedParameter encode(Object value, int dataType) {
        BitSet set = (BitSet) value;
        int length = Math.max(1, set.length());
        StringBuilder text = new StringBuilder(length);
        for (int i = length - 1; i >= 0; i--) {
            text.append(set.get(i) ? '1' : '0');
        }
        int oid = isBitString(dataType) ? dataType : VARBIT.getObjectId();
        return KingbaseOracleCodecSupport.encodeText(this.allocator, oid, text.toString());
    }

    @Override
    public EncodedParameter encodeNull() {
        return new EncodedParameter(FORMAT_TEXT, VARBIT.getObjectId(), NULL_VALUE);
    }

    private static boolean isBitString(int oid) {
        if (!KingbaseESObjectId.isValid(oid)) {
            return false;
        }
        KingbaseESObjectId type = KingbaseESObjectId.valueOf(oid);
        return type == BIT || type == VARBIT;
    }
}
