package us.dot.its.jpo.conflictmonitor;

import org.apache.commons.lang3.SystemUtils;
import org.apache.kafka.streams.StreamsConfig;
import org.junit.jupiter.api.Test;

import static org.hamcrest.Matchers.*;
import static org.hamcrest.MatcherAssert.assertThat;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;

import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest(properties = "CM_STREAMS_CONFIG_STATE_DIR=")
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, brokerProperties = { "listeners=PLAINTEXT://localhost:9092", "port=9092"})
@DirtiesContext
public class KafkaConfigurationTest {

    @Autowired
    private KafkaConfiguration kafkaConfig;

    @Autowired
    private ConflictMonitorProperties properties;

    @Test
    public void testIntersectionEventInheritsSharedWorkerCount() {
        var defaultThreads = properties.createStreamProperties("testStream").get(StreamsConfig.NUM_STREAM_THREADS_CONFIG);
        assertThat(properties.createStreamProperties("intersectionEvent").get(StreamsConfig.NUM_STREAM_THREADS_CONFIG),
                equalTo(defaultThreads));
    }

    @Test
    public void testStateDirectoryDefaults() {
        String expected = null;
        if (SystemUtils.IS_OS_LINUX) {
            expected = "/var/lib/ode/kafka-streams";
        } else if (SystemUtils.IS_OS_WINDOWS) {
            expected = "C:/temp/ode";
        }
        assertThat(properties.createStreamProperties("config").getProperty(StreamsConfig.STATE_DIR_CONFIG),
                equalTo(expected));
    }

    @Test
    public void testKafkaConfigurationInjected() {
        assertThat(kafkaConfig, notNullValue());
    }

    @Test
    public void testConfigurationsLoaded() {
        assertThat(kafkaConfig.getNumPartitions(), greaterThan(0));
        assertThat(kafkaConfig.getNumReplicas(), greaterThan(0));
        assertThat(kafkaConfig.getCreateTopics(), notNullValue());
    }
    
}
