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

package io.r2dbc.kingbase.api;

import io.r2dbc.kingbase.util.Assert;
import io.r2dbc.spi.IsolationLevel;
import io.r2dbc.spi.Option;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

@SuppressWarnings("unchecked")
final class SimpleTransactionDefinition implements KingbaseESTransactionDefinition {

    public static final SimpleTransactionDefinition EMPTY = new SimpleTransactionDefinition(Collections.emptyMap());

    private final Map<Option<?>, Object> options;

    SimpleTransactionDefinition(Map<Option<?>, Object> options) {
        this.options = options;
    }

    @Override
    public <T> T getAttribute(Option<T> option) {
        return (T) this.options.get(option);
    }

    public KingbaseESTransactionDefinition with(Option<?> option, Object value) {

        Map<Option<?>, Object> options = new HashMap<>(this.options);
        options.put(Assert.requireNonNull(option, "option must not be null"), Assert.requireNonNull(value, "value must not be null"));

        return new SimpleTransactionDefinition(options);
    }

    @Override
    public KingbaseESTransactionDefinition deferrable() {
        return with(KingbaseESTransactionDefinition.DEFERRABLE, true);
    }

    @Override
    public KingbaseESTransactionDefinition notDeferrable() {
        return with(KingbaseESTransactionDefinition.DEFERRABLE, false);
    }

    @Override
    public KingbaseESTransactionDefinition isolationLevel(IsolationLevel isolationLevel) {
        return with(KingbaseESTransactionDefinition.ISOLATION_LEVEL, isolationLevel);
    }

    @Override
    public KingbaseESTransactionDefinition readOnly() {
        return with(KingbaseESTransactionDefinition.READ_ONLY, true);
    }

    @Override
    public KingbaseESTransactionDefinition readWrite() {
        return with(KingbaseESTransactionDefinition.READ_ONLY, false);
    }

}
