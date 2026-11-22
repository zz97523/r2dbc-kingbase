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

import io.r2dbc.kingbase.codec.MockCodecs;
import io.r2dbc.kingbase.message.backend.RowDescription;
import io.r2dbc.kingbase.message.backend.RowDescription.Field;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.NoSuchElementException;

import static io.r2dbc.kingbase.message.Format.FORMAT_TEXT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

/**
 * Unit tests for {@link KingbaseESRowMetadata}.
 */
final class KingbaseESRowMetadataUnitTests {

    private final List<KingbaseESColumnMetadata> columnMetadatas = Arrays.asList(
        new KingbaseESColumnMetadata(MockCodecs.empty(), "test-name-2", 400, (short) 300),
        new KingbaseESColumnMetadata(MockCodecs.empty(), "test-name-1", 200, (short) 100)
    );

    @Test
    void constructorNoColumnMetadata() {
        assertThatIllegalArgumentException().isThrownBy(() -> new KingbaseESRowMetadata(null))
            .withMessage("columnMetadatas must not be null");
    }

    @Test
    void getColumnMetadataIndex() {
        assertThat(new KingbaseESRowMetadata(this.columnMetadatas).getColumnMetadata(0))
            .isEqualTo(new KingbaseESColumnMetadata(MockCodecs.empty(), "test-name-2", 400, (short) 300));
    }

    @Test
    void getColumnMetadataInvalidIndex() {
        assertThatExceptionOfType(IndexOutOfBoundsException.class).isThrownBy(() -> new KingbaseESRowMetadata(this.columnMetadatas).getColumnMetadata(2))
            .withMessage("Column index 2 is larger than the number of columns 2");
    }

    @Test
    void getColumnMetadataInvalidName() {
        assertThatExceptionOfType(NoSuchElementException.class).isThrownBy(() -> new KingbaseESRowMetadata(this.columnMetadatas).getColumnMetadata("test-name-3"))
            .withMessage("Column name 'test-name-3' does not exist in column names [test-name-2, test-name-1]");
    }

    @Test
    void getColumnMetadataName() {
        assertThat(new KingbaseESRowMetadata(this.columnMetadatas).getColumnMetadata("test-name-2"))
            .isEqualTo(new KingbaseESColumnMetadata(MockCodecs.empty(), "test-name-2", 400, (short) 300));
    }

    @Test
    void getColumnMetadataNoIdentifier() {
        assertThatIllegalArgumentException().isThrownBy(() -> new KingbaseESRowMetadata(this.columnMetadatas).getColumnMetadata(null))
            .withMessage("name must not be null");
    }

    @Test
    void getColumnMetadatas() {
        assertThat(new KingbaseESRowMetadata(this.columnMetadatas).getColumnMetadatas()).containsAll(this.columnMetadatas);
    }

    @Test
    void getColumnNames() {
        Collection<String> columnNames = new KingbaseESRowMetadata(this.columnMetadatas).getColumnNames();

        assertThat(columnNames.contains("TEST-NAME-1")).isTrue();
        assertThat(columnNames).containsExactly("test-name-2", "test-name-1");
    }

    @Test
    void getColumnNamesRetainsOrdering() {

        List<KingbaseESColumnMetadata> columnMetadatas = Arrays.asList(
            new KingbaseESColumnMetadata(MockCodecs.empty(), "id", 400, (short) 300),
            new KingbaseESColumnMetadata(MockCodecs.empty(), "age", 200, (short) 100),
            new KingbaseESColumnMetadata(MockCodecs.empty(), "name", 200, (short) 100)
        );

        Collection<String> columnNames = new KingbaseESRowMetadata(columnMetadatas).getColumnNames();

        assertThat(columnNames).containsSequence("id", "age", "name");
    }

    @Test
    void getColumnNamesRetainsMayContainDuplicates() {

        List<KingbaseESColumnMetadata> columnMetadatas = Arrays.asList(
            new KingbaseESColumnMetadata(MockCodecs.empty(), "age", 200, (short) 100),
            new KingbaseESColumnMetadata(MockCodecs.empty(), "name", 200, (short) 100),
            new KingbaseESColumnMetadata(MockCodecs.empty(), "age", 200, (short) 100)
        );

        Collection<String> columnNames = new KingbaseESRowMetadata(columnMetadatas).getColumnNames();

        assertThat(columnNames).containsSequence("age", "name", "age");
    }

    @Test
    void getColumnNamesModify() {
        assertThatExceptionOfType(UnsupportedOperationException.class).isThrownBy(() -> new KingbaseESRowMetadata(this.columnMetadatas).getColumnNames().remove("test-name-1"));
    }

    @Test
    void toRowMetadata() {
        MockCodecs codecs = MockCodecs.builder()
            .preferredType(200, FORMAT_TEXT, String.class)
            .build();

        KingbaseESRowMetadata rowMetadata = KingbaseESRowMetadata.toRowMetadata(codecs,
            new RowDescription(Collections.singletonList(new Field((short) 100, 200, 300, (short) 400, FORMAT_TEXT, "test-name", 500))));

        assertThat(rowMetadata.getColumnMetadatas()).hasSize(1);
    }

    @Test
    void toRowMetadataNoCodecs() {
        assertThatIllegalArgumentException().isThrownBy(() -> KingbaseESRowMetadata.toRowMetadata(null,
            new RowDescription(Collections.singletonList(new Field((short) 100, 200, 300, (short) 400, FORMAT_TEXT, "test-name", 500)))))
            .withMessage("codecs must not be null");
    }

    @Test
    void toRowMetadataNoRowDescription() {
        assertThatIllegalArgumentException().isThrownBy(() -> KingbaseESRowMetadata.toRowMetadata(MockCodecs.empty(), null))
            .withMessage("rowDescription must not be null");
    }

}
