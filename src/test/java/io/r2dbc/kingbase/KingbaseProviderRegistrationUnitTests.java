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

package io.r2dbc.kingbase;

import io.r2dbc.spi.ConnectionFactoryProvider;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryOptions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.ServiceLoader;

import static org.assertj.core.api.Assertions.assertThat;
import static io.r2dbc.spi.ConnectionFactoryOptions.DATABASE;
import static io.r2dbc.spi.ConnectionFactoryOptions.DRIVER;
import static io.r2dbc.spi.ConnectionFactoryOptions.HOST;
import static io.r2dbc.spi.ConnectionFactoryOptions.USER;

final class KingbaseProviderRegistrationUnitTests {

    @Test
    void registersOnlyTheKingbaseProvider() {
        List<Class<?>> providers = new ArrayList<>();

        for (ConnectionFactoryProvider provider : ServiceLoader.load(ConnectionFactoryProvider.class)) {
            if (provider.getClass().getName().startsWith("io.r2dbc.kingbase.")) {
                providers.add(provider.getClass());
            }
        }

        assertThat(providers)
            .containsExactly(KingbaseConnectionFactoryProvider.class)
            .doesNotContain(KingbaseESConnectionFactoryProvider.class);
    }

    @Test
    void resolvesKingbaseDriverThroughSpi() {
        ConnectionFactory factory = ConnectionFactories.get(ConnectionFactoryOptions.builder()
            .option(DRIVER, KingbaseConnectionFactoryProvider.KINGBASE_DRIVER)
            .option(HOST, "localhost")
            .option(USER, "test")
            .option(DATABASE, "test")
            .build());

        assertThat(factory).isInstanceOf(KingbaseConnectionFactory.class);
    }
}
