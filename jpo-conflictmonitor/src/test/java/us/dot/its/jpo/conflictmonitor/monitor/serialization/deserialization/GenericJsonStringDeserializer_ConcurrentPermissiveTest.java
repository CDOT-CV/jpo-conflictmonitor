package us.dot.its.jpo.conflictmonitor.monitor.serialization.deserialization;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.module.SimpleModule;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import us.dot.its.jpo.conflictmonitor.monitor.models.config.IntersectionConfig;

@Slf4j
public class GenericJsonStringDeserializer_ConcurrentPermissiveTest
    extends BaseGenericJsonDeserializer_ConcurrentPermissiveTest {

    @Test
    @Override
    public void testDeserialize_ConcurrentPermissive() {
        log.info("testDeserialize: {}", configString);
        var deserializer = new GenericJsonStringDeserializer<IntersectionConfig<?>>(IntersectionConfig.class);
        var module = new SimpleModule();
        module.addDeserializer(IntersectionConfig.class, deserializer);
        var mapper = JsonMapper.builder().addModule(module).build();
        IntersectionConfig<?> config = null;
        try {
            config = mapper.readValue(configString, IntersectionConfig.class);
        } catch (JacksonException e) {
            throw new RuntimeException(e);
        }

        testConfigResult(config);
    }
}
