package us.dot.its.jpo.conflictmonitor.monitor;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.converter.HttpMessageConverters;
import org.springframework.http.converter.StringHttpMessageConverter;
import org.springframework.http.converter.json.JacksonJsonHttpMessageConverter;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.cfg.DateTimeFeature;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.module.SimpleModule;
import us.dot.its.jpo.conflictmonitor.monitor.models.config.IntersectionConfig;
import us.dot.its.jpo.conflictmonitor.monitor.serialization.deserialization.GenericJsonStringDeserializer;

@Configuration
@EnableWebMvc
public class WebConfig implements WebMvcConfigurer {

    @Override
    public void configureMessageConverters(HttpMessageConverters.ServerBuilder builder) {
        // java.time support is built into Jackson 3, so no JavaTimeModule is needed
        SimpleModule module = new SimpleModule();
        module.addDeserializer(IntersectionConfig.class, new GenericJsonStringDeserializer<IntersectionConfig<?>>(IntersectionConfig.class));
        JsonMapper mapper = JsonMapper.builderWithJackson2Defaults()
                .addModule(module)
                .disable(DateTimeFeature.WRITE_DATES_AS_TIMESTAMPS)
                .disable(SerializationFeature.FAIL_ON_EMPTY_BEANS)
                // Content inclusion also omits null Map entries, matching Jackson 2 setSerializationInclusion
                .changeDefaultPropertyInclusion(incl -> incl
                        .withValueInclusion(JsonInclude.Include.NON_NULL)
                        .withContentInclusion(JsonInclude.Include.NON_NULL))
                .build();
        // Spring registers the default converters (incl. XML/YAML) before calling this; accept only text and JSON
        builder.disableDefaults()
                .withStringConverter(new StringHttpMessageConverter())  // Allow text/plain responses
                .withJsonConverter(new JacksonJsonHttpMessageConverter(mapper));
    }
}
