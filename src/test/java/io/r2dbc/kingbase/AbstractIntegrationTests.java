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

package io.r2dbc.kingbase;

import io.r2dbc.kingbase.api.KingbaseESConnection;
import io.r2dbc.kingbase.util.KingbaseESServerExtension;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.RegisterExtension;
import reactor.test.StepVerifier;

import java.util.function.Consumer;

/**
 * Support class for integration tests using {@link KingbaseESConnection}.
 */
public abstract class AbstractIntegrationTests {

    @RegisterExtension
    public static final KingbaseESServerExtension SERVER = new KingbaseESServerExtension();

    public KingbaseESConnectionFactory connectionFactory;

    public KingbaseESConnection connection;

    /**
     * Entry-point to obtain a {@link KingbaseESConnectionFactory}.
     *
     * @return a {@link KingbaseESConnectionFactory}.
     */
    protected KingbaseESConnectionFactory getConnectionFactory() {
        return getConnectionFactory(this::customize);
    }

    /**
     * Entry-point to obtain a {@link KingbaseESConnectionFactory}.
     *
     * @return a {@link KingbaseESConnectionFactory}.
     */
    protected KingbaseESConnectionFactory getConnectionFactory(Consumer<KingbaseESConnectionConfiguration.Builder> customizer) {

        KingbaseESConnectionConfiguration.Builder builder = KingbaseESConnectionConfiguration.builder()
            .database(SERVER.getDatabase())
            .host(SERVER.getHost())
            .port(SERVER.getPort())
            .password(SERVER.getPassword())
            .username(SERVER.getUsername());

        customizer.accept(builder);
        return new KingbaseESConnectionFactory(builder.build());
    }

    /**
     * Template method to customize {@link KingbaseESConnectionConfiguration.Builder}.
     *
     * @param builder builder to customize.
     */
    protected void customize(KingbaseESConnectionConfiguration.Builder builder) {

    }

    @BeforeEach
    void setUp() {
        this.connectionFactory = getConnectionFactory();
        this.connection = this.connectionFactory.create().block();
    }

    @AfterEach
    void tearDown() {
        if (this.connection != null) {
            this.connection.close().as(StepVerifier::create).verifyComplete();
        }
    }

}
