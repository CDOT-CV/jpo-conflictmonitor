package us.dot.its.jpo.conflictmonitor.monitor.serialization.deserialization;

import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import us.dot.its.jpo.conflictmonitor.monitor.models.config.DefaultConfig;
import us.dot.its.jpo.conflictmonitor.monitor.models.config.UnitsEnum;
import us.dot.its.jpo.conflictmonitor.monitor.models.config.UpdateType;

import java.time.temporal.ChronoUnit;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Slf4j
public class GenericJsonDeserializerTest extends BaseGenericJsonDeserializerTest {

    // Test for method: public T deserialize(String topic, byte[] data)
    @ParameterizedTest
    @MethodSource("getParams")
    @Override
    public void testDeserialize(String configString, Object expectedValue, String expectedType) {
        log.info("testDeserialize: {}", configString);
        try (GenericJsonDeserializer<DefaultConfig<?>> deserializer = new GenericJsonDeserializer<>(DefaultConfig.class)) {
            DefaultConfig<?> config = deserializer.deserialize("test", configString.getBytes());
            assertThat(config, notNullValue());
            assertThat("type", config.getType(), equalTo(expectedType));
            assertThat("value", config.getValue(), equalTo(expectedValue));
            assertThat("units", config.getUnits(), equalTo(UnitsEnum.SECONDS));
            assertThat("description", config.getDescription(), equalTo("description"));
            assertThat("category", config.getCategory(), equalTo("category"));
            assertThat("updateType", config.getUpdateType(), equalTo(UpdateType.INTERSECTION));
            assertThat("key", config.getKey(), equalTo("key"));
        }
    }

    @Test
    public void testDeserialize_DisallowedTypeIsNotLoaded() {
        String configString = getConfig("{}", GadgetProbe.Target.class.getName());
        try (GenericJsonDeserializer<DefaultConfig<?>> deserializer = new GenericJsonDeserializer<>(DefaultConfig.class)) {
            assertThrows(RuntimeException.class, () -> deserializer.deserialize("test", configString.getBytes()));
        }
        assertThat("static initializer ran", GadgetProbe.INITIALIZED.get(), is(false));
    }

    @Test
    public void testDeserialize_UnknownType() {
        String configString = getConfig(1, "does.not.Exist");
        try (GenericJsonDeserializer<DefaultConfig<?>> deserializer = new GenericJsonDeserializer<>(DefaultConfig.class)) {
            assertThrows(RuntimeException.class, () -> deserializer.deserialize("test", configString.getBytes()));
        }
    }

    @Test
    public void testDeserialize_AllowedCustomType() {
        String configString = getConfig("\"SECONDS\"", ChronoUnit.class.getName());
        try (GenericJsonDeserializer<DefaultConfig<?>> deserializer = new GenericJsonDeserializer<>(DefaultConfig.class)) {
            DefaultConfig<?> config = deserializer.deserialize("test", configString.getBytes());
            assertThat(config, notNullValue());
            assertThat("value", config.getValue(), equalTo(ChronoUnit.SECONDS));
        }
    }


}
