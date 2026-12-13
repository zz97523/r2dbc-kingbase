package io.r2dbc.kingbase.oracle;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class KingbaseOracleSqlMapperUnitTests {

    @Test
    void alternativeQuoteContentsAreNotTreatedAsParametersOrStatements() {
        assertThat(KingbaseOracleSqlMapper.INSTANCE.map(
            "SELECT q'[text;$1:?]' AS value, ? AS bound_value FROM dual"))
            .isEqualTo("SELECT q'[text;$1:?]' AS value, $1 AS bound_value FROM dual");
    }

    @Test
    void namedParametersOutsideAlternativeQuotesAreStillRewritten() {
        assertThat(KingbaseOracleSqlMapper.INSTANCE.map(
            "SELECT q'{:inside}' AS value, :outside AS bound_value FROM dual"))
            .isEqualTo("SELECT q'{:inside}' AS value, $1 AS bound_value FROM dual");
    }
}
