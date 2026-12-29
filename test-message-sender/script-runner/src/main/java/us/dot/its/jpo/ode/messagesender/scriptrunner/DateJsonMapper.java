package us.dot.its.jpo.ode.messagesender.scriptrunner;

import com.fasterxml.jackson.annotation.JsonInclude.Include;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.cfg.DateTimeFeature;
import tools.jackson.databind.json.JsonMapper;

public class DateJsonMapper {
    final static ObjectMapper objectMapper;
    
    static {
        objectMapper = JsonMapper.builderWithJackson2Defaults()
                .disable(DateTimeFeature.WRITE_DATES_AS_TIMESTAMPS)
                .changeDefaultPropertyInclusion(incl -> incl.withValueInclusion(Include.NON_NULL))
                .build();
    }

    public static ObjectMapper getInstance() {
        return objectMapper;
    }
}