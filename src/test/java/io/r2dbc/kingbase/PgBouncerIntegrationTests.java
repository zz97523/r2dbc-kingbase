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

package io.r2dbc.kingbase;

import io.r2dbc.kingbase.util.PgBouncer;
import io.r2dbc.kingbase.util.KingbaseESServerExtension;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

/**
 * Integration tests for {@link KingbaseESConnectionFactory} through PG Bouncer.
 */
@DisabledOnOs(OS.MAC)
final class PgBouncerIntegrationTests {

    @RegisterExtension
    static final KingbaseESServerExtension SERVER = new KingbaseESServerExtension("postgres:13.3");

    @ParameterizedTest
    @ValueSource(strings = {"transaction", "statement"})
    void disabledCacheWorksWithTransactionAndStatementModes(String poolMode) {
        try (PgBouncer pgBouncer = new PgBouncer(SERVER, poolMode)) {
            KingbaseESConnectionFactory connectionFactory = this.createConnectionFactory(pgBouncer, 0);

            connectionFactory.create().flatMapMany(connection -> {
                Flux<Integer> q1 = connection.createStatement("SELECT 1 WHERE $1 = 1").bind(0, 1).execute().flatMap(r -> r.map((row, rowMetadata) -> row.get(0, Integer.class)));
                Flux<Integer> q2 = connection.createStatement("SELECT 2 WHERE $1 = 2").bind(0, 2).execute().flatMap(r -> r.map((row, rowMetadata) -> row.get(0, Integer.class)));
                Flux<Integer> q3 = connection.createStatement("SELECT 3 WHERE $1 = 3").bind(0, 3).execute().flatMap(r -> r.map((row, rowMetadata) -> row.get(0, Integer.class)));

                return Flux.concat(q1, q1, q2, q2, q3, q3, connection.close());
            })
                .as(StepVerifier::create)
                .expectNext(1, 1, 2, 2, 3, 3)
                .verifyComplete();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 0, 2})
    void sessionModeWorksWithAllCaches(int statementCacheSize) {
        try (PgBouncer pgBouncer = new PgBouncer(SERVER, "session")) {
            KingbaseESConnectionFactory connectionFactory = this.createConnectionFactory(pgBouncer, statementCacheSize);

            connectionFactory.create().flatMapMany(connection -> {
                Flux<Integer> q1 = connection.createStatement("SELECT 1 WHERE $1 = 1").bind(0, 1).execute().flatMap(r -> r.map((row, rowMetadata) -> row.get(0, Integer.class)));
                Flux<Integer> q2 = connection.createStatement("SELECT 2 WHERE $1 = 2").bind(0, 2).execute().flatMap(r -> r.map((row, rowMetadata) -> row.get(0, Integer.class)));
                Flux<Integer> q3 = connection.createStatement("SELECT 3 WHERE $1 = 3").bind(0, 3).execute().flatMap(r -> r.map((row, rowMetadata) -> row.get(0, Integer.class)));

                return Flux.concat(q1, q1, q2, q2, q3, q3, connection.close());
            })
                .as(StepVerifier::create)
                .expectNext(1, 1, 2, 2, 3, 3)
                .verifyComplete();
        }
    }

    private KingbaseESConnectionFactory createConnectionFactory(PgBouncer pgBouncer, int statementCacheSize) {
        return new KingbaseESConnectionFactory(KingbaseESConnectionConfiguration.builder()
            .host(pgBouncer.getHost())
            .port(pgBouncer.getPort())
            .username(SERVER.getUsername())
            .password(SERVER.getPassword())
            .database(SERVER.getDatabase())
            .preparedStatementCacheQueries(statementCacheSize)
            .applicationName(getClass().getName())
            .build());
    }

}
