package us.dot.its.jpo.conflictmonitor;

import org.apache.commons.lang3.SystemUtils;
import org.apache.kafka.streams.StreamsConfig;
import org.junit.jupiter.api.Test;

import static org.hamcrest.Matchers.*;
import static org.hamcrest.MatcherAssert.assertThat;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.context.ConfigurationPropertiesAutoConfiguration;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest(properties = "CM_STREAMS_CONFIG_STATE_DIR=")
@ActiveProfiles("test")
@DirtiesContext
public class KafkaConfigurationTest {

    @MockitoBean(name = "createKafkaTopics")
    private KafkaAdmin.NewTopics createKafkaTopics;

    @Autowired
    private KafkaConfiguration kafkaConfig;

    @Autowired
    private ConflictMonitorProperties properties;

    @Test
    public void testIntersectionEventDefaultsToTenWorkers() {
        assertThat(properties.createStreamProperties("intersectionEvent").get(StreamsConfig.NUM_STREAM_THREADS_CONFIG),
                equalTo(10));
    }

    @Test
    public void testIntersectionEventWorkerSettingOverridesBundledDefault() {
        new ApplicationContextRunner()
                .withInitializer(new ConfigDataApplicationContextInitializer())
                .withConfiguration(AutoConfigurations.of(ConfigurationPropertiesAutoConfiguration.class))
                .withUserConfiguration(TopologyStreamsConfig.class)
                .withPropertyValues("CM_INTERSECTION_EVENT_NUM_STREAM_THREADS=4")
                .run(context -> assertThat(context.getBean(TopologyStreamsConfig.class).getTopologies(),
                        contains(new TopologyStreamsConfig.TopologyConfig("intersectionEvent", 4))));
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
