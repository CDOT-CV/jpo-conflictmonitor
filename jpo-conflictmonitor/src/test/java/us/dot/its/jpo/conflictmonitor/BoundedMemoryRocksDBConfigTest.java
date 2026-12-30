package us.dot.its.jpo.conflictmonitor;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.Options;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class BoundedMemoryRocksDBConfigTest {

    @ParameterizedTest
    @CsvSource({
            "16777216, 16777216",
            ", 16777216",
            "0, ",
            "-1, ",
            "invalid, 16777216"
    })
    void appliesOnlyPositiveManifestThresholds(String value, Long expectedBytes) {
        var config = new BoundedMemoryRocksDBConfig(value);
        try (var options = new Options().setTableFormatConfig(new BlockBasedTableConfig())) {
            long expected = expectedBytes == null ? options.maxManifestFileSize() : expectedBytes;
            config.setConfig("test-store", options, Map.of());

            assertEquals(expected, options.maxManifestFileSize());
            assertEquals(65536L, options.manifestPreallocationSize());
        }
    }
}
