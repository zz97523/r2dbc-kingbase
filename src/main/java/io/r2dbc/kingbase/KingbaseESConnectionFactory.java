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

package io.r2dbc.kingbase;

import io.netty.buffer.ByteBufAllocator;
import io.netty.channel.unix.DomainSocketAddress;
import io.r2dbc.kingbase.KingbaseDatabaseModeDetector;
import io.r2dbc.kingbase.KingbaseMode;
import io.r2dbc.kingbase.mysql.KingbaseMysqlCodecRegistrar;
import io.r2dbc.kingbase.oracle.KingbaseOracleCodecRegistrar;
import io.r2dbc.kingbase.sqlserver.KingbaseSqlServerCodecRegistrar;
import io.r2dbc.kingbase.api.ErrorDetails;
import io.r2dbc.kingbase.api.KingbaseESException;
import io.r2dbc.kingbase.authentication.AuthenticationHandler;
import io.r2dbc.kingbase.authentication.MacAddressAuthenticationHandler;
import io.r2dbc.kingbase.authentication.PasswordAuthenticationHandler;
import io.r2dbc.kingbase.authentication.SASLAuthenticationHandler;
import io.r2dbc.kingbase.authentication.TrustAuthenticationHandler;
import io.r2dbc.kingbase.client.Client;
import io.r2dbc.kingbase.client.ConnectionSettings;
import io.r2dbc.kingbase.client.ReactorNettyClient;
import io.r2dbc.kingbase.client.SSLConfig;
import io.r2dbc.kingbase.client.SSLMode;
import io.r2dbc.kingbase.client.StartupMessageFlow;
import io.r2dbc.kingbase.codec.DefaultCodecs;
import io.r2dbc.kingbase.extension.CodecRegistrar;
import io.r2dbc.kingbase.message.backend.AuthenticationMessage;
import io.r2dbc.kingbase.util.Assert;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryMetadata;
import io.r2dbc.spi.IsolationLevel;
import io.r2dbc.spi.R2dbcException;
import io.r2dbc.spi.R2dbcNonTransientResourceException;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.annotation.Nullable;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * An implementation of {@link ConnectionFactory} for creating connections to a PostgreSQL database.
 */
public final class KingbaseESConnectionFactory implements ConnectionFactory {

    private static final String REPLICATION_OPTION = "replication";

    private static final String REPLICATION_DATABASE = "database";

    private final Function<ConnectionSettings, Mono<? extends Client>> clientFactory;

    private final KingbaseESConnectionConfiguration configuration;

    private final SocketAddress endpoint;

    private final Extensions extensions;

    /**
     * Create a new connection factory.
     *
     * @param configuration the configuration to use connections
     * @throws IllegalArgumentException if {@code configuration} is {@code null}
     */
    public KingbaseESConnectionFactory(KingbaseESConnectionConfiguration configuration) {
        this.configuration = Assert.requireNonNull(configuration, "configuration must not be null");
        this.endpoint = createSocketAddress(configuration);
        this.clientFactory = settings -> ReactorNettyClient.connect(this.endpoint, settings).cast(Client.class);
        this.extensions = getExtensions(configuration);
    }

    KingbaseESConnectionFactory(Function<ConnectionSettings, Mono<? extends Client>> clientFactory, KingbaseESConnectionConfiguration configuration) {
        this.configuration = Assert.requireNonNull(configuration, "configuration must not be null");
        this.endpoint = createSocketAddress(configuration);
        this.clientFactory = Assert.requireNonNull(clientFactory, "clientFactory must not be null");
        this.extensions = getExtensions(configuration);
    }

    private static SocketAddress createSocketAddress(KingbaseESConnectionConfiguration configuration) {

        if (!configuration.isUseSocket()) {
            return InetSocketAddress.createUnresolved(configuration.getRequiredHost(), configuration.getPort());
        }

        return DomainSocketFactory.getDomainSocketAddress(configuration);
    }

    private static Extensions getExtensions(KingbaseESConnectionConfiguration configuration) {
        Extensions extensions = Extensions.from(configuration.getExtensions());

        if (configuration.isAutodetectExtensions()) {
            extensions = extensions.mergeWith(Extensions.autodetect());
        }

        return extensions;
    }

    @Override
    public Mono<io.r2dbc.kingbase.api.KingbaseESConnection> create() {

        if (isReplicationConnection()) {
            throw new UnsupportedOperationException("Cannot create replication connection through create(). Use replication() method instead.");
        }

        return doCreateConnection(false, this.configuration.getOptions()).cast(io.r2dbc.kingbase.api.KingbaseESConnection.class);
    }

    /**
     * Create a new {@link io.r2dbc.kingbase.api.KingbaseESReplicationConnection} for interaction with replication streams.
     *
     * @return a new {@link io.r2dbc.kingbase.api.KingbaseESReplicationConnection} for interaction with replication streams.
     */
    public Mono<io.r2dbc.kingbase.api.KingbaseESReplicationConnection> replication() {

        Map<String, String> options = new LinkedHashMap<>(this.configuration.getOptions());
        options.put(REPLICATION_OPTION, REPLICATION_DATABASE);

        return doCreateConnection(true, options).map(DefaultKingbaseESReplicationConnection::new);
    }

    private Mono<KingbaseESConnection> doCreateConnection(boolean forReplication, @Nullable Map<String, String> options) {

        SSLConfig sslConfig = this.configuration.getSslConfig();
        ConnectionSettings connectionSettings = this.configuration.getConnectionSettings();
        Predicate<Throwable> isAuthSpecificationError = e -> e instanceof ExceptionFactory.KingbaseESAuthenticationFailure;
        Mono<KingbaseESConnection> connectionMono = this.tryConnectWithConfig(connectionSettings, options)
            .onErrorResume(
                isAuthSpecificationError.and(e -> sslConfig.getSslMode() == SSLMode.ALLOW),
                e -> this.tryConnectWithConfig(connectionSettings.mutate(builder -> builder.sslConfig(sslConfig.mutateMode(SSLMode.REQUIRE))), options)
                    .onErrorResume(sslAuthError -> {
                        e.addSuppressed(sslAuthError);
                        return Mono.error(e);
                    })
            )
            .onErrorResume(
                isAuthSpecificationError.and(e -> sslConfig.getSslMode() == SSLMode.PREFER),
                e -> this.tryConnectWithConfig(connectionSettings.mutate(builder -> builder.sslConfig(sslConfig.mutateMode(SSLMode.DISABLE))), options)
                    .onErrorResume(sslAuthError -> {
                        e.addSuppressed(sslAuthError);
                        return Mono.error(e);
                    })
            )
            .flatMap(client -> {

                DefaultCodecs codecs = new DefaultCodecs(client.getByteBufAllocator(), this.configuration.isPreferAttachedBuffers());
                StatementCache statementCache = StatementCache.fromPreparedStatementCacheQueries(client, this.configuration.getPreparedStatementCacheQueries());

                // early connection object to retrieve initialization details
                KingbaseESConnection earlyConnection = new KingbaseESConnection(client, codecs, DefaultPortalNameSupplier.INSTANCE, statementCache, IsolationLevel.READ_COMMITTED,
                    this.configuration);

                Mono<IsolationLevel> isolationLevelMono = Mono.just(IsolationLevel.READ_COMMITTED);
                if (!forReplication) {
                    isolationLevelMono = getIsolationLevel(earlyConnection);
                }
                return isolationLevelMono
                    // actual connection to be used
                    .map(isolationLevel -> new KingbaseESConnection(client, codecs, DefaultPortalNameSupplier.INSTANCE, statementCache, isolationLevel, this.configuration))
                    .delayUntil(connection -> {
                        return prepareConnection(connection, client.getByteBufAllocator(), codecs, forReplication);
                    })
                    .doFinally(client::closeOnCancel)
                    .onErrorResume(throwable -> this.closeWithError(client, throwable));
            }).onErrorMap(this::cannotConnect);

        Duration connectTimeout = this.configuration.getConnectTimeout();
        return connectTimeout == null ? connectionMono : connectionMono.timeout(connectTimeout);
    }

    private boolean isReplicationConnection() {
        Map<String, String> options = this.configuration.getOptions();
        return REPLICATION_DATABASE.equalsIgnoreCase(options.get(REPLICATION_OPTION));
    }

    private Mono<Client> tryConnectWithConfig(ConnectionSettings settings, @Nullable Map<String, String> options) {
        return this.clientFactory.apply(settings)
            .delayUntil(client -> StartupMessageFlow
                .exchange(this.configuration.getApplicationName(), this::getAuthenticationHandler, client, this.configuration.getDatabase(), this.configuration.getUsername(),
                    options)
                .handle(ExceptionFactory.INSTANCE::handleErrorResponse)
                .doFinally(signal -> client.closeOnCancel(signal)))
            .cast(Client.class);
    }

    private Publisher<?> prepareConnection(KingbaseESConnection connection, ByteBufAllocator byteBufAllocator, DefaultCodecs codecs, boolean forReplication) {

        List<Publisher<?>> publishers = new ArrayList<>();

        if (!forReplication) {
            publishers.add(applyKingbaseMapping(connection, byteBufAllocator, codecs));
            this.extensions.forEach(CodecRegistrar.class, it -> {
                publishers.add(it.register(connection, byteBufAllocator, codecs));
            });
        }

        return Flux.concat(publishers).then();
    }

    /**
     * Resolve Kingbase mapping mode via {@code SHOW database_mode} and register mode-specific
     * codecs. AUTO selects the detected mode; an explicit mode is treated as the expected mode
     * and must match the server mode. No mode silently falls back to PostgreSQL.
     */
    private Mono<Void> applyKingbaseMapping(KingbaseESConnection connection, ByteBufAllocator allocator,
                                            DefaultCodecs codecs) {
        KingbaseMode configured = this.configuration.getKingbaseMode();

        // Preserve the stock PostgreSQL factory path unless Kingbase compatibility was requested.
        if (configured == KingbaseMode.POSTGRESQL) {
            return Mono.empty();
        }

        return KingbaseDatabaseModeDetector.detect(connection)
            .flatMap(detection -> {
                if (!configured.isAutoDetect() && configured != detection.getMode()) {
                    return Mono.error(new R2dbcNonTransientResourceException(
                        "Kingbase mode mismatch: configured mode=" + configured
                            + ", actual database_mode=" + detection.getDatabaseMode()
                            + " (resolved mode=" + detection.getMode() + ")"));
                }

                KingbaseMode resolved = configured.isAutoDetect() ? detection.getMode() : configured;
                connection.getResources().applyKingbaseMode(resolved, detection.getDatabaseMode());
                return registerModeCodecs(resolved, connection, allocator, codecs);
            });
    }

    private static Mono<Void> registerModeCodecs(KingbaseMode mode, KingbaseESConnection connection,
                                                 ByteBufAllocator allocator, DefaultCodecs codecs) {
        if (mode == KingbaseMode.MYSQL) {
            return Mono.from(new KingbaseMysqlCodecRegistrar().register(connection, allocator, codecs));
        }
        if (mode == KingbaseMode.ORACLE) {
            return Mono.from(new KingbaseOracleCodecRegistrar().register(connection, allocator, codecs));
        }
        if (mode == KingbaseMode.SQLSERVER) {
            return Mono.from(new KingbaseSqlServerCodecRegistrar().register(connection, allocator, codecs));
        }
        return Mono.empty();
    }

    private Mono<KingbaseESConnection> closeWithError(Client client, Throwable throwable) {
        return client.close().then(Mono.error(throwable));
    }

    private Throwable cannotConnect(Throwable throwable) {

        if (throwable instanceof R2dbcException) {
            return throwable;
        }

        return new KingbaseESConnectionException(
            String.format("Cannot connect to %s", this.endpoint), throwable
        );
    }

    @Override
    public ConnectionFactoryMetadata getMetadata() {
        return KingbaseESConnectionFactoryMetadata.INSTANCE;
    }

    KingbaseESConnectionConfiguration getConfiguration() {
        return this.configuration;
    }

    @Override
    public String toString() {
        return "KingbaseESConnectionFactory{" +
            "clientFactory=" + this.clientFactory +
            ", configuration=" + this.configuration +
            ", extensions=" + this.extensions +
            '}';
    }

    private AuthenticationHandler getAuthenticationHandler(AuthenticationMessage message) {
        if (TrustAuthenticationHandler.supports(message)) {
            return TrustAuthenticationHandler.INSTANCE;
        } else if (MacAddressAuthenticationHandler.supports(message)) {
            return new MacAddressAuthenticationHandler();
        } else if (PasswordAuthenticationHandler.supports(message)) {
            CharSequence password = Assert.requireNonNull(this.configuration.getPassword(), "Password must not be null");
            return new PasswordAuthenticationHandler(password, this.configuration.getUsername());
        } else if (SASLAuthenticationHandler.supports(message)) {
            CharSequence password = Assert.requireNonNull(this.configuration.getPassword(), "Password must not be null");
            return new SASLAuthenticationHandler(password, this.configuration.getUsername());
        } else {
            throw new IllegalStateException(String.format("Unable to provide AuthenticationHandler capable of handling %s", message));
        }
    }

    private Mono<IsolationLevel> getIsolationLevel(io.r2dbc.kingbase.api.KingbaseESConnection connection) {
        return connection.createStatement("SHOW TRANSACTION ISOLATION LEVEL")
            .fetchSize(0)
            .execute()
            .flatMap(it -> it.map((row, rowMetadata) -> {
                String level = row.get(0, String.class);

                if (level == null) {
                    return IsolationLevel.READ_COMMITTED; // Best guess.
                }

                return IsolationLevel.valueOf(level.toUpperCase(Locale.US));
            })).defaultIfEmpty(IsolationLevel.READ_COMMITTED).last();
    }

    static class KingbaseESConnectionException extends R2dbcNonTransientResourceException implements KingbaseESException {

        private static final String CONNECTION_DOES_NOT_EXIST = "08003";

        private final ErrorDetails errorDetails;

        public KingbaseESConnectionException(String reason, @Nullable Throwable cause) {
            super(reason, CONNECTION_DOES_NOT_EXIST, 0, null, cause);
            this.errorDetails = ErrorDetails.fromCodeAndMessage(CONNECTION_DOES_NOT_EXIST, reason);
        }

        @Override
        public ErrorDetails getErrorDetails() {
            return this.errorDetails;
        }

    }

    static class DomainSocketFactory {

        private static SocketAddress getDomainSocketAddress(KingbaseESConnectionConfiguration configuration) {
            return new DomainSocketAddress(configuration.getRequiredSocket());
        }

    }

}
