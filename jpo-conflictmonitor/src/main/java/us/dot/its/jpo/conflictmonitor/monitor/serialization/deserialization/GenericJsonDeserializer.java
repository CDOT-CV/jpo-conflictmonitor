package us.dot.its.jpo.conflictmonitor.monitor.serialization.deserialization;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import us.dot.its.jpo.conflictmonitor.monitor.models.config.ConfigValueTypes;
import us.dot.its.jpo.geojsonconverter.DateJsonMapper;

/**
 * Generic JSON deserializer for Kafka, deserializes from byte[] data.
 */
public class GenericJsonDeserializer<T> implements Deserializer<T> {

    private static Logger logger = LoggerFactory.getLogger(GenericJsonDeserializer.class);

    protected final JsonMapper mapper = DateJsonMapper.getInstance();

    final Class<?> genericClass;

    public GenericJsonDeserializer(Class<?> genericClass) {
        this.genericClass = genericClass;
    }

    @SuppressWarnings("unchecked")
    @Override
    public T deserialize(String topic, byte[] data) {
       if (data == null) {
            return null;
       }
       try {
            JsonNode node = mapper.readTree(data);
            if (node.isNull()) {
                // The geojsonconverter JsonSerializer writes a null value as the JSON literal null, so treat it
                // as a tombstone.  The config topology relies on this to delete merged default configs.
                return null;
            }
            if (!node.isObject() || !node.has("type")) {
                // Fail on anything else that can't produce a value, including empty content (a MissingNode),
                // rather than returning null, which would delete the record.
                String reason = node.isMissingNode() ? "No content" : "Missing type";
                String errMsg = String.format("Exception deserializing for topic %s: %s", topic, reason);
                logger.error(errMsg);
                throw new SerializationException(errMsg);
            }
            String type = node.get("type").asString();
            // Only allow-listed config types; never Class.forName on untrusted input.
            Class<?> nestedClass = ConfigValueTypes.resolve(type);
            JavaType javaType = mapper.getTypeFactory().constructParametricType(genericClass, nestedClass);
            return (T)mapper.readValue(data, javaType);
        } catch (JacksonException | IllegalArgumentException e) {
            String errMsg = String.format("Exception deserializing for topic %s: %s", topic, e.getMessage());
            logger.error(errMsg, e);
            throw new SerializationException(errMsg, e);
        } 
    }
    
}
