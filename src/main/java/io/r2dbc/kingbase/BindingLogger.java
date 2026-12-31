package io.r2dbc.kingbase;

import io.r2dbc.kingbase.client.ConnectionContext;
import reactor.util.Logger;
import reactor.util.Loggers;

/**
 * Binding logger to log parameter bindings
 *
 * @since 0.8.6
 */
final class BindingLogger {

    private static final Logger BINDING_LOGGER = Loggers.getLogger("io.r2dbc.kingbase.PARAM");

    private static final boolean LOGGING_ENABLED = BINDING_LOGGER.isDebugEnabled();

    static void logBind(ConnectionContext connectionContext, int index, Object bindValue) {

        if (LOGGING_ENABLED) {
            BINDING_LOGGER.debug(connectionContext.getMessage("Bind parameter [{}] with type {}"), index, bindValue.getClass().getName());
        }
    }

    static void logBind(ConnectionContext connectionContext, String name, Object bindValue) {

        if (LOGGING_ENABLED) {
            BINDING_LOGGER.debug(connectionContext.getMessage("Bind parameter [{}] with type {}"), name, bindValue.getClass().getName());
        }
    }

    static void logBindNull(ConnectionContext connectionContext, int index, Class<?> type) {

        if (LOGGING_ENABLED) {
            BINDING_LOGGER.debug(connectionContext.getMessage("Bind parameter [{}] to null, type: {}"), index, type.getName());
        }
    }

    static void logBindNull(ConnectionContext connectionContext, String name, Class<?> type) {

        if (LOGGING_ENABLED) {
            BINDING_LOGGER.debug(connectionContext.getMessage("Bind parameter [{}] to null, type: {}"), name, type.getName());
        }
    }

}
