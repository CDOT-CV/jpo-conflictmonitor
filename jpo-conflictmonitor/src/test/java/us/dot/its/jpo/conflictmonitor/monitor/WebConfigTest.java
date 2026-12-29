package us.dot.its.jpo.conflictmonitor.monitor;

import org.junit.jupiter.api.Test;
import org.springframework.http.converter.HttpMessageConverter;
import org.springframework.http.converter.HttpMessageConverters;
import org.springframework.http.converter.json.JacksonJsonHttpMessageConverter;
import tools.jackson.databind.json.JsonMapper;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

public class WebConfigTest {

    record Bean(String nullField, Map<String, Integer> map) {}

    @Test
    public void testNullPropertiesAndMapEntriesOmitted() {
        JsonMapper mapper = configuredMapper();
        Map<String, Integer> map = new LinkedHashMap<>();
        map.put("nullEntry", null);
        map.put("liveEntry", 1);

        assertThat(mapper.writeValueAsString(map), is("{\"liveEntry\":1}"));
        assertThat(mapper.writeValueAsString(new Bean(null, map)), is("{\"map\":{\"liveEntry\":1}}"));
    }

    private static JsonMapper configuredMapper() {
        HttpMessageConverters.ServerBuilder builder = HttpMessageConverters.forServer();
        new WebConfig().configureMessageConverters(builder);
        JsonMapper mapper = null;
        for (HttpMessageConverter<?> converter : builder.build()) {
            if (converter instanceof JacksonJsonHttpMessageConverter jsonConverter) {
                mapper = jsonConverter.getMapper();
            }
        }
        assertThat(mapper, notNullValue());
        return mapper;
    }
}
