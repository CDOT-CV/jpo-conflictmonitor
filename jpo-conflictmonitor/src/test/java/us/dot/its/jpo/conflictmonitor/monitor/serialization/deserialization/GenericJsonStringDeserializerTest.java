package us.dot.its.jpo.conflictmonitor.monitor.serialization.deserialization;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.module.SimpleModule;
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
public class GenericJsonStringDeserializerTest
    extends BaseGenericJsonDeserializerTest {

    @ParameterizedTest
    @MethodSource("getParams")
    @Override
    public void testDeserialize(String configString, Object expectedValue, String expectedType) {
        log.info("testDeserialize: {}", configString);
        GenericJsonStringDeserializer<DefaultConfig<?>> deserializer
                = new GenericJsonStringDeserializer<>(DefaultConfig.class);
        var module = new SimpleModule();
        module.addDeserializer(DefaultConfig.class, deserializer);
        var mapper = JsonMapper.builder().addModule(module).build();
        DefaultConfig<?> config = null;
        try {
            config = mapper.readValue(configString, DefaultConfig.class);
        } catch (JacksonException e) {
            throw new RuntimeException(e);
        }
        assertThat(config, notNullValue());
        assertThat("type", config.getType(), equalTo(expectedType));
        assertThat("value", config.getValue(), equalTo(expectedValue));
        assertThat("units", config.getUnits(), equalTo(UnitsEnum.SECONDS));
        assertThat("description", config.getDescription(), equalTo("description"));
        assertThat("category", config.getCategory(), equalTo("category"));
        assertThat("updateType", config.getUpdateType(), equalTo(UpdateType.INTERSECTION));
        assertThat("key", config.getKey(), equalTo("key"));
    }

    @Test
    public void testDeserialize_DisallowedTypeIsNotLoaded() {
        String configString = getConfig("{}", GadgetProbe.Target.class.getName());
        assertThrows(JacksonException.class, () -> createMapper().readValue(configString, DefaultConfig.class));
        assertThat("static initializer ran", GadgetProbe.INITIALIZED.get(), is(false));
    }

    @Test
    public void testDeserialize_UnknownType() {
        String configString = getConfig(1, "does.not.Exist");
        assertThrows(JacksonException.class, () -> createMapper().readValue(configString, DefaultConfig.class));
    }

    @Test
    public void testDeserialize_AllowedCustomType() {
        String configString = getConfig("\"SECONDS\"", ChronoUnit.class.getName());
        DefaultConfig<?> config = createMapper().readValue(configString, DefaultConfig.class);
        assertThat(config, notNullValue());
        assertThat("value", config.getValue(), equalTo(ChronoUnit.SECONDS));
    }

    private static JsonMapper createMapper() {
        var module = new SimpleModule();
        module.addDeserializer(DefaultConfig.class, new GenericJsonStringDeserializer<DefaultConfig<?>>(DefaultConfig.class));
        return JsonMapper.builder().addModule(module).build();
    }
}
