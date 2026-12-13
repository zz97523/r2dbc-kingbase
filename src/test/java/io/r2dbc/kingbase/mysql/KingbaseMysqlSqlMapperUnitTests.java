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

    @Test
    void shouldIgnorePlaceholderInHashComment() {
        assertThat(KingbaseMysqlSqlMapper.INSTANCE.map("SELECT ? AS value # ignored ?\n"))
            .isEqualTo("SELECT $1 AS value # ignored ?\n");
    }

    @Test
    void shouldNormalizeEscapedQuoteWithoutBindMarker() {
        assertThat(KingbaseMysqlSqlMapper.INSTANCE.map("SELECT 'a\\'b?'"))
            .isEqualTo("SELECT 'a''b?'");
    }

    @Test
    void shouldIgnorePlaceholderInBacktickIdentifier() {
        assertThat(KingbaseMysqlSqlMapper.INSTANCE.map("SELECT `column?`, ?"))
            .isEqualTo("SELECT `column?`, $1");
    }
}
