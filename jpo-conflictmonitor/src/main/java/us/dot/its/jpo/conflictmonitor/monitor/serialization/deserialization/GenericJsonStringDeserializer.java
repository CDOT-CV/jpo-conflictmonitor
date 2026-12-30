package us.dot.its.jpo.conflictmonitor.monitor.serialization.deserialization;

import lombok.extern.slf4j.Slf4j;
import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonParser;
import tools.jackson.databind.DatabindException;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ValueDeserializer;
import tools.jackson.databind.json.JsonMapper;
import us.dot.its.jpo.conflictmonitor.monitor.models.config.ConfigValueTypes;
import us.dot.its.jpo.geojsonconverter.DateJsonMapper;

/**
 * Generic JSON deserializer for REST controllers, deserializes from string.
 */
@Slf4j
public class GenericJsonStringDeserializer<T> extends ValueDeserializer<T> {

    protected final JsonMapper mapper = DateJsonMapper.getInstance();

    final Class<?> genericClass;

    public GenericJsonStringDeserializer(Class<?> genericClass) {
        this.genericClass = genericClass;
    }

    @Override
    @SuppressWarnings("unchecked")
    public T deserialize(JsonParser jsonParser, DeserializationContext deserializationContext) throws JacksonException {


        JsonNode node = mapper.readTree(jsonParser);
        if (node.has("type")) {
            String type = node.get("type").asString();
            Class<?> nestedClass = null;
            try {
                // Only allow-listed config types; never Class.forName on untrusted input.
                nestedClass = ConfigValueTypes.resolve(type);
            } catch (IllegalArgumentException e) {
                throw DatabindException.from(jsonParser, e.getMessage(), e);
            }
            JavaType javaType = mapper.getTypeFactory().constructParametricType(genericClass, nestedClass);
            return (T)mapper.treeToValue(node, javaType);
        }
        return null;

    }
}
