package us.dot.its.jpo.conflictmonitor;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import us.dot.its.jpo.conflictmonitor.monitor.algorithms.BaseStreamsTopology;
import us.dot.its.jpo.conflictmonitor.monitor.topologies.NotificationTopology;

import java.util.List;
import java.util.Properties;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static us.dot.its.jpo.conflictmonitor.monitor.algorithms.validation.ValidationConstants.*;

@SpringBootTest(properties = {
        "CM_STREAMS_CONFIG_NUM_STREAM_THREADS=4",
        "CM_STREAMS_CONFIG_STATE_DIR=conflictmonitor-test-state",
        "CM_STREAMS_CONFIG_CLEANUP_ON_STOP=true",
        "streams.config.topologies[0].topology=mapValidation",
        "streams.config.topologies[0].threads=1",
        "streams.config.topologies[1].topology=spatValidation",
        "streams.config.topologies[1].threads=0"
})
@ActiveProfiles("test")
@DirtiesContext
public class ConflictMonitorPropertiesTest {

    @MockitoBean(name = "createKafkaTopics")
    private KafkaAdmin.NewTopics createKafkaTopics;

    private final static Logger logger = LoggerFactory.getLogger(ConflictMonitorPropertiesTest.class);
    
    @Autowired
    private ConflictMonitorProperties properties;

    @Autowired
    private KafkaAdmin kafkaAdmin;

    @Test
    public void testPropertiesInjected() {
        assertThat(properties, notNullValue());
    }

    @Test
    public void testMapBroadcastRateAlgorithm() {
        assertThat(properties.getMapValidationAlgorithm(), anyOf(equalTo(DEFAULT_MAP_VALIDATION_ALGORITHM), equalTo(ALTERNATE_MAP_VALIDATION_ALGORITHM)));
    }

    @Test
    public void testMapBroadcastRateParameters() {
        var props = properties.getMapValidationParameters();
        assertThat(props, notNullValue());
        assertThat(props.getInputTopicName(), equalTo("topic.ProcessedMap"));
        assertThat(props.getBroadcastRateTopicName(), equalTo("topic.CmMapBroadcastRateEvents"));
        assertThat(props.getMinimumDataTopicName(), equalTo("topic.CmMapMinimumDataEvents"));
    }

    @Test
    public void testSpatBroadcastRateAlgorithm() {
        assertThat(properties.getSpatValidationAlgorithm(), anyOf(equalTo(DEFAULT_SPAT_VALIDATION_ALGORITHM), equalTo(ALTERNATE_SPAT_VALIDATION_ALGORITHM)));
    }

    @Test
    public void testSpatBroadcastRateParameters() {
        var props = properties.getSpatValidationParameters();
        assertThat(props, notNullValue());
        assertThat(props.getInputTopicName(), equalTo("topic.ProcessedSpat"));
        assertThat(props.getBroadcastRateTopicName(), equalTo("topic.CmSpatBroadcastRateEvents"));
        assertThat(props.getMinimumDataTopicName(), equalTo("topic.CmSpatMinimumDataEvents"));
    }



    @Test
    public void testKafkaAdminInjected() {
        assertThat(kafkaAdmin, notNullValue()); 
    }

    @Test
    public void testKafkaAdminHasBootstrapServerProperty() {
        var kProps = kafkaAdmin.getConfigurationProperties();
        assertThat(kProps, notNullValue());
        logger.info("KafkaAdmin exists: Props: {}", kProps);
        assertThat(kProps, hasKey("bootstrap.servers"));
        var servers = kProps.get("bootstrap.servers");
        assertThat(servers, instanceOf(List.class));
        assertThat((List<String>)servers, anyOf(hasItem("localhost:9092"), hasItem("127.0.0.1:9092")));
    }

    @Test
    public void testCreateStreamProperties() {
        final String streamName = "testStream";
        Properties streamProps = properties.createStreamProperties(streamName);
        assertThat(streamProps, notNullValue());
        assertThat(streamProps.getProperty(StreamsConfig.APPLICATION_ID_CONFIG), equalTo(streamName));
        assertThat(streamProps.getProperty(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG), notNullValue());
        assertThat(streamProps.getProperty(StreamsConfig.STATE_DIR_CONFIG), equalTo("conflictmonitor-test-state"));
    }

    @Test
    public void testStreamThreadDefaultsAndTopologyOverride() {
        var alignment = properties.createStreamProperties("mapSpatAlignment");
        var validation = properties.createStreamProperties("mapValidation");
        var invalidOverride = properties.createStreamProperties("spatValidation");

        assertThat(alignment.get(StreamsConfig.NUM_STREAM_THREADS_CONFIG), equalTo(4));
        assertThat(validation.get(StreamsConfig.NUM_STREAM_THREADS_CONFIG), equalTo(1));
        assertThat(invalidOverride.get(StreamsConfig.NUM_STREAM_THREADS_CONFIG), equalTo(4));
    }

    @Test
    public void testTopologyPassesKafkaSettingsWithoutCleanupOption() {
        var topology = new NotificationTopology();
        var config = properties.createStreamProperties("notification");
        topology.setParameters(properties.getNotificationAlgorithmParameters());
        topology.setStreamsProperties(config);

        try (var construction = mockConstruction(KafkaStreams.class, (streams, context) -> {
            var kafkaConfig = (Properties) context.arguments().get(1);
            assertThat(kafkaConfig.get(StreamsConfig.NUM_STREAM_THREADS_CONFIG), equalTo(4));
            assertThat(kafkaConfig, not(hasKey(BaseStreamsTopology.CLEANUP_ON_STOP_CONFIG)));
        })) {
            topology.start();

            assertThat(construction.constructed(), hasSize(1));
            verify(construction.constructed().getFirst()).start();
            assertThat(config.get(BaseStreamsTopology.CLEANUP_ON_STOP_CONFIG), equalTo(true));
        }
    }

    @Test
    public void testConfiguredCleanupRunsAfterClose() {
        var topology = new NotificationTopology();
        var streams = mock(KafkaStreams.class);
        topology.setStreamsProperties(properties.createStreamProperties("notification"));
        topology.setStreams(streams);

        topology.stop();

        var order = inOrder(streams);
        order.verify(streams).close();
        order.verify(streams).cleanUp();
    }

    @Test
    public void testShutdownPreservesStateWithoutCleanupSetting() {
        var topology = new NotificationTopology();
        var streams = mock(KafkaStreams.class);
        topology.setStreamsProperties(new Properties());
        topology.setStreams(streams);

        topology.stop();

        verify(streams).close();
        verify(streams, never()).cleanUp();
    }

    @Test
    public void testGetProperties() {
        assertThat(properties.getMapValidationAlgorithmFactory(), notNullValue());
        assertThat(properties.getSpatValidationAlgorithmFactory(), notNullValue());
        assertThat(properties.getLaneDirectionOfTravelAlgorithmFactory(), notNullValue());
        assertThat(properties.getLaneDirectionOfTravelParameters(), notNullValue());
        assertThat(properties.getLaneDirectionOfTravelAlgorithm(), notNullValue());
        assertThat(properties.getConnectionOfTravelAlgorithmFactory(), notNullValue());
        assertThat(properties.getConnectionOfTravelAlgorithm(), notNullValue());
        assertThat(properties.getConnectionOfTravelParameters(), notNullValue());
        assertThat(properties.getSignalStateVehicleCrossesAlgorithmFactory(), notNullValue());
        assertThat(properties.getSignalStateVehicleCrossesAlgorithm(), notNullValue());
        assertThat(properties.getSignalStateVehicleCrossesParameters(), notNullValue());
        assertThat(properties.getSignalStateVehicleStopsAlgorithmFactory(), notNullValue());
        assertThat(properties.getSignalStateVehicleStopsAlgorithm(), notNullValue());
        assertThat(properties.getSignalStateVehicleStopsParameters(), notNullValue());
        assertThat(properties.getMapSpatMessageAssessmentAlgorithmFactory(), notNullValue());
        assertThat(properties.getMapSpatMessageAssessmentParameters(), notNullValue());
        assertThat(properties.getMapSpatMessageAssessmentAlgorithm(), notNullValue());
        assertThat(properties.getSpatTimeChangeDetailsAlgorithmFactory(), notNullValue());
        assertThat(properties.getSpatTimeChangeDetailsAlgorithm(), notNullValue());
        assertThat(properties.getSpatTimeChangeDetailsNotificationAlgorithm(), notNullValue());
        assertThat(properties.getSpatTimeChangeDetailsParameters(), notNullValue());
        // assertThat(properties.getMapTimeChangeDetailsAlgorithmFactory(), notNullValue());
        // assertThat(properties.getMapTimeChangeDetailsAlgorithm(), notNullValue());
        // assertThat(properties.getMapTimeChangeDetailsParameters(), notNullValue());
        assertThat(properties.getStopLinePassageAssessmentAlgorithmFactory(), notNullValue());
        assertThat(properties.getStopLinePassageAssessmentAlgorithm(), notNullValue());
        assertThat(properties.getStopLinePassageAssessmentAlgorithmParameters(), notNullValue());
        assertThat(properties.getLaneDirectionOfTravelAssessmentAlgorithmFactory(), notNullValue());
        assertThat(properties.getLaneDirectionOfTravelAssessmentAlgorithm(), notNullValue());
        assertThat(properties.getLaneDirectionOfTravelAssessmentAlgorithmParameters(), notNullValue());
        assertThat(properties.getConnectionOfTravelAssessmentAlgorithmFactory(), notNullValue());
        assertThat(properties.getConnectionOfTravelAssessmentAlgorithm(), notNullValue());
        assertThat(properties.getConnectionOfTravelAssessmentAlgorithmParameters(), notNullValue());
        assertThat(properties.getIntersectionEventAlgorithmFactory(), notNullValue());
        assertThat(properties.getIntersectionEventAlgorithm(), notNullValue());
        assertThat(properties.getKafkaStateChangeEventTopic(), notNullValue());
        assertThat(properties.getAppHealthNotificationTopic(), notNullValue());
        assertThat(properties.getVersion(), notNullValue());
        assertThat(properties.getKafkaBrokers(), notNullValue());
        assertThat(properties.getHostId(), notNullValue());
        // assertThat(properties.getDbHostIP(), notNullValue());
        // assertThat(properties.getKafkaBrokerIP(), notNullValue());
        assertThat(properties.getKafkaTopicOdeBsmJson(), notNullValue());
        assertThat(properties.getKafkaTopicOdeMapJson(), notNullValue());
        assertThat(properties.getKafkaTopicCmBsmEvent(), notNullValue());
        assertThat(properties.getKafkaTopicCmConnectionOfTravelEvent(), notNullValue());
        assertThat(properties.getKafkaTopicCmLaneDirectionOfTravelEvent(), notNullValue());
        assertThat(properties.getKafkaTopicCmStopLinePassageEvent(), notNullValue());
        assertThat(properties.getKafkaTopicMapGeoJson(), notNullValue());
        assertThat(properties.getKafkaTopicProcessedMap(), notNullValue());
        assertThat(properties.getKafkaTopicProcessedSpat(), notNullValue());
        assertThat(properties.getKafakTopicCmVehicleStopEvent(), notNullValue());
        assertThat(properties.getKafkaTopicBsmRepartition(), notNullValue());
        assertThat(properties.getKafkaTopicSpatGeoJson(), notNullValue());
        assertThat(properties.getBuildProperties(), notNullValue());
        assertThat(properties.getEnv(), notNullValue());

        
    }

    @Test
    public void testGetProperty() {
        assertThat(properties.getProperty("version"), notNullValue());   
    }

    @Test
    public void testGetProperty_DefaultInt() {
        assertThat(properties.getProperty("server.port", 0), allOf(notNullValue(), not(equalTo(0))));
    }

    @Test
    public void testGetProperty_DefaultString() {
        assertThat(properties.getProperty("artifactId", "default"), allOf(notNullValue(), not(equalTo("default"))));
    }


    
}
