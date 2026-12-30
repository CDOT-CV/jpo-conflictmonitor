package us.dot.its.jpo.conflictmonitor.monitor.algorithms.aggregation;

import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.time.temporal.ChronoUnit;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;

@SpringBootTest
@ActiveProfiles("test")
@DirtiesContext
@Slf4j
public class AggregationParametersTest {

    @MockitoBean(name = "createKafkaTopics")
    private KafkaAdmin.NewTopics createKafkaTopics;

    @Autowired
    private AggregationParameters params;

    @Test
    public void testPropertiesLoaded() {
        log.info("CommonAggregationParameters: {}", params);
        assertThat(params, notNullValue());
        assertThat(params, hasProperty("interval", greaterThan(0)));
        assertThat(params, hasProperty("intervalUnits", instanceOf(ChronoUnit.class)));
        var eventTopicMap = params.getEventTopicMap();
        assertThat("eventTopicMap", eventTopicMap, notNullValue());
        assertThat(eventTopicMap, hasEntry("SpatMinimumDataAggregation", "topic.CmSpatMinimumDataEventAggregation"));
        assertThat(eventTopicMap, hasEntry("MapMinimumDataAggregation", "topic.CmMapMinimumDataEventAggregation"));
    }


}
