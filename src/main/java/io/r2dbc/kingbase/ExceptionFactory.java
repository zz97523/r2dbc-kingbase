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

import io.r2dbc.kingbase.api.ErrorDetails;
import io.r2dbc.kingbase.api.KingbaseESException;
import io.r2dbc.kingbase.message.backend.BackendMessage;
import io.r2dbc.kingbase.message.backend.ErrorResponse;
import io.r2dbc.spi.R2dbcBadGrammarException;
import io.r2dbc.spi.R2dbcDataIntegrityViolationException;
import io.r2dbc.spi.R2dbcException;
import io.r2dbc.spi.R2dbcNonTransientResourceException;
import io.r2dbc.spi.R2dbcPermissionDeniedException;
import io.r2dbc.spi.R2dbcRollbackException;
import io.r2dbc.spi.R2dbcTransientException;
import org.jspecify.annotations.Nullable;
import reactor.core.publisher.SynchronousSink;

/**
 * Factory for KingbaseES-specific {@link R2dbcException}s.
 */
final class ExceptionFactory {

    public static final ExceptionFactory INSTANCE = new ExceptionFactory("");

    private final String sql;

    private ExceptionFactory(String sql) {
        this.sql = sql;
    }

    /**
     * Create a {@link ExceptionFactory} associated with a SQL query.
     *
     * @param sql
     * @return
     */
    static ExceptionFactory withSql(String sql) {
        return new ExceptionFactory(sql);
    }

    /**
     * Create a {@link R2dbcException} from an {@link ErrorResponse}.
     *
     * @param response the response that contains the error details.
     * @param sql      underlying SQL.
     * @return the {@link R2dbcException}.
     * @see ErrorResponse
     */
    static R2dbcException createException(ErrorResponse response, String sql) {
        return createException(new ErrorDetails(response.getFields()), sql);
    }

    /**
     * Create a {@link R2dbcException} from an {@link ErrorDetails}.
     *
     * @param errorDetails the error details.
     * @param sql          underlying SQL.
     * @return the {@link R2dbcException}.
     * @see ErrorResponse
     */
    private static R2dbcException createException(ErrorDetails errorDetails, String sql) {

        // Server diagnostics can include user data, even for statements with only placeholders.
        errorDetails = safeDetails(errorDetails);
        if (sql != null && (sql.indexOf('\'') >= 0 || sql.indexOf('"') >= 0
            || sql.indexOf('[') >= 0 || sql.indexOf('$') >= 0 || sql.contains("--") || sql.contains("/*")
            || sql.matches("(?is).*\\b(?:password|0x[0-9a-f]+)\\b.*"))) {
            sql = null;
        }

        switch (errorDetails.getCode()) {
            case "42501":
                return new KingbaseESPermissionDeniedException(errorDetails, sql);
            case "40000":
            case "40001":
                return new KingbaseESRollbackException(errorDetails, sql);
            case "28000":
            case "28P01":
                return new KingbaseESAuthenticationFailure(errorDetails, sql);
        }

        String codeClass = errorDetails.getCode().length() > 2 ? errorDetails.getCode().substring(0, 2) : "99";

        switch (codeClass) {
            case "03": // SQL Statement Not Yet Complete
            case "42": // Syntax Error or Access Rule Violation
            case "22": // Data Exception
            case "26": // Invalid SQL Statement Name
                return new KingbaseESBadGrammarException(errorDetails, sql);
            case "08": // Connection Exception
                return new KingbaseESNonTransientResourceException(errorDetails, sql);
            case "21": // Cardinality Violation
            case "23": // Integrity Constraint Violation
            case "27": // Integrity Constraint Violation
                return new KingbaseESDataIntegrityViolationException(errorDetails, sql);
            case "28": // Invalid Authorization Specification
                return new KingbaseESPermissionDeniedException(errorDetails, sql);
            case "40": // Invalid Authorization Specification
                return new KingbaseESTransientException(errorDetails, sql);
        }

        return new KingbaseESNonTransientResourceException(errorDetails, sql);
    }

    /**
     * Create a {@link R2dbcException} from an {@link ErrorDetails}.
     *
     * @param errorDetails the error details.
     * @return the {@link R2dbcException}.
     * @see ErrorResponse
     */
    public R2dbcException createException(ErrorDetails errorDetails) {
        return createException(errorDetails, this.sql);
    }

    /**
     * Handle {@link BackendMessage}s and inspect for {@link ErrorResponse} to emit a {@link R2dbcException}.
     *
     * @param message the message.
     * @param sink    the outbound sink.
     */
    void handleErrorResponse(BackendMessage message, SynchronousSink<BackendMessage> sink) {

        if (message instanceof ErrorResponse) {
            sink.error(createException((ErrorResponse) message, this.sql));
        } else {
            sink.next(message);
        }
    }

    static ErrorDetails safeDetails(ErrorDetails details) {
        String code = details.getCode();
        String message;
        if (code.startsWith("28")) {
            message = "Authentication or authorization failed";
        } else if (code.startsWith("22") || "42804".equals(code)) {
            message = "Invalid data or incompatible parameter type";
        } else if (code.startsWith("23")) {
            message = "Data integrity constraint violated";
        } else if ("P0013".equals(code)) {
            message = "Invalid ROWID";
        } else if ("57014".equals(code)) {
            message = "canceling statement due to user request";
        } else {
            message = "Database error (SQLState " + code + ")";
        }
        return ErrorDetails.fromCodeAndMessage(code, message);
    }

    /**
     * KingbaseES-specific {@link R2dbcBadGrammarException}.
     */
    static final class KingbaseESBadGrammarException extends R2dbcBadGrammarException implements KingbaseESException {

        private final ErrorDetails errorDetails;

        KingbaseESBadGrammarException(ErrorDetails errorDetails, String sql) {
            super(errorDetails.getMessage(), errorDetails.getCode(), 0, sql);
            this.errorDetails = errorDetails;
        }

        @Override
        public ErrorDetails getErrorDetails() {
            return this.errorDetails;
        }

    }

    /**
     * KingbaseES-specific {@link R2dbcDataIntegrityViolationException}.
     */
    static final class KingbaseESDataIntegrityViolationException extends R2dbcDataIntegrityViolationException implements KingbaseESException {

        private final ErrorDetails errorDetails;

        KingbaseESDataIntegrityViolationException(ErrorDetails errorDetails, @Nullable String sql) {
            super(errorDetails.getMessage(), errorDetails.getCode(), 0, sql);
            this.errorDetails = errorDetails;
        }

        @Override
        public ErrorDetails getErrorDetails() {
            return this.errorDetails;
        }

    }

    /**
     * KingbaseES-specific {@link R2dbcNonTransientResourceException}.
     */
    static final class KingbaseESNonTransientResourceException extends R2dbcNonTransientResourceException implements KingbaseESException {

        private final ErrorDetails errorDetails;

        KingbaseESNonTransientResourceException(ErrorDetails errorDetails, @Nullable String sql) {
            super(errorDetails.getMessage(), errorDetails.getCode(), 0, sql);
            this.errorDetails = errorDetails;
        }

        @Override
        public ErrorDetails getErrorDetails() {
            return this.errorDetails;
        }

    }

    /**
     * KingbaseES-specific {@link R2dbcPermissionDeniedException}.
     */
    static final class KingbaseESPermissionDeniedException extends R2dbcPermissionDeniedException implements KingbaseESException {

        private final ErrorDetails errorDetails;

        KingbaseESPermissionDeniedException(ErrorDetails errorDetails, @Nullable String sql) {
            super(errorDetails.getMessage(), errorDetails.getCode(), 0, sql);
            this.errorDetails = errorDetails;
        }

        @Override
        public ErrorDetails getErrorDetails() {
            return this.errorDetails;
        }

    }

    /**
     * KingbaseES-specific {@link R2dbcRollbackException}.
     */
    static final class KingbaseESRollbackException extends R2dbcRollbackException implements KingbaseESException {

        private final ErrorDetails errorDetails;

        KingbaseESRollbackException(ErrorDetails errorDetails, @Nullable String sql) {
            super(errorDetails.getMessage(), errorDetails.getCode(), 0, sql);
            this.errorDetails = errorDetails;
        }

        @Override
        public ErrorDetails getErrorDetails() {
            return this.errorDetails;
        }

    }

    /**
     * KingbaseES-specific {@link R2dbcTransientException}.
     */
    static final class KingbaseESTransientException extends R2dbcTransientException implements KingbaseESException {

        private final ErrorDetails errorDetails;

        KingbaseESTransientException(ErrorDetails errorDetails, @Nullable String sql) {
            super(errorDetails.getMessage(), errorDetails.getCode(), 0, sql);
            this.errorDetails = errorDetails;
        }

        @Override
        public ErrorDetails getErrorDetails() {
            return this.errorDetails;
        }

    }

    /**
     * KingbaseES-specific {@link R2dbcPermissionDeniedException}.
     */
    static final class KingbaseESAuthenticationFailure extends R2dbcPermissionDeniedException implements KingbaseESException {

        private final ErrorDetails errorDetails;

        KingbaseESAuthenticationFailure(ErrorDetails errorDetails, @Nullable String sql) {
            super(errorDetails.getMessage(), errorDetails.getCode(), 0, sql);
            this.errorDetails = errorDetails;
        }

        @Override
        public ErrorDetails getErrorDetails() {
            return this.errorDetails;
        }

    }

}
