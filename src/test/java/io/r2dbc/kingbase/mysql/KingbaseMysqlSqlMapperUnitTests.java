package io.r2dbc.kingbase.mysql;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

final class KingbaseMysqlSqlMapperUnitTests {

    @Test
    void shouldNormalizeBackslashEscapedQuoteAndIgnoreLiteralPlaceholder() {
        String mapped = KingbaseMysqlSqlMapper.INSTANCE.map(
            "SELECT ? AS value, 'it\\'s ?' AS literal_value /* ? */");

        assertThat(mapped)
            .isEqualTo("SELECT $1 AS value, 'it''s ?' AS literal_value /* ? */");
    }
}
