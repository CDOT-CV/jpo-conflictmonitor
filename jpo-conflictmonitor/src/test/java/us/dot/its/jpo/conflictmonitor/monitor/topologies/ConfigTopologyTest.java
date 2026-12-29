package us.dot.its.jpo.conflictmonitor.monitor.topologies;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.internals.GlobalStateStoreProvider;
import org.apache.kafka.streams.state.internals.QueryableStoreProvider;
import org.apache.kafka.streams.state.internals.WrappedStateStore;
import org.junit.jupiter.api.Test;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.startsWith;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.*;
import static us.dot.its.jpo.conflictmonitor.testutils.ConfigTestUtils.*;

import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.core.JacksonException;
import us.dot.its.jpo.conflictmonitor.monitor.algorithms.config.ConfigUpdateResult;
import us.dot.its.jpo.conflictmonitor.monitor.models.config.*;
import us.dot.its.jpo.conflictmonitor.monitor.serialization.JsonSerdes;
import us.dot.its.jpo.conflictmonitor.monitor.topologies.config.ConfigTopology;
import us.dot.its.jpo.conflictmonitor.testutils.ConfigTestUtils;

@ExtendWith(MockitoExtension.class)
public class ConfigTopologyTest {



//    final String key = "key";
//    final int defaultValue = 10;
//    final int customValue = 9;
//    final String category = "category";
//    final UnitsEnum units = UnitsEnum.SECONDS;
//    final String description = "description";
//    final String customDescription = "customDescription";
//    final String rsuId = "127.0.0.1";
//    final int intersectionId = 11111;
//    final int regionId = 1;
//    final int intersectionValue = 12;


    @Test
    public void testConfigTopology() {

        
        var configTopology = new ConfigTopology();
        var configParams = ConfigTestUtils.getParameters();
        var streamsConfig = new Properties();
        configTopology.setParameters(configParams);


        var topology = configTopology.buildTopology();

        try (TopologyTestDriver driver = new TopologyTestDriver(topology, streamsConfig)) {
            
            var defaultTopic = driver.createInputTopic(defaultTableName,
                    Serdes.String().serializer(),
                    JsonSerdes.DefaultConfig().serializer()
            );

            var customTopic = driver.createInputTopic(customTableName,
                    Serdes.String().serializer(),
                    JsonSerdes.DefaultConfig().serializer());

            var mergedTopic = driver.createOutputTopic(mergedTableName,
                    Serdes.String().deserializer(),
                    JsonSerdes.DefaultConfig().deserializer());

            var intersectionTopic = driver.createInputTopic(intersectionTableName,
                    JsonSerdes.IntersectionConfigKey().serializer(),
                    JsonSerdes.IntersectionConfig().serializer()
            );



            final var defaultConfig = getDefaultConfig();
            final var customConfig = getCustomConfig();
            final var intersectionConfig = getIntersectionConfig();

            defaultTopic.pipeInput(key, defaultConfig);
            var mergedStore = driver.getKeyValueStore(mergedStateStore);
            var defaultResult = mergedStore.get(key);
            
            assertThat("default value in merged state store", defaultResult, equalTo(defaultConfig));

            customTopic.pipeInput(key, customConfig);
            var customResult = mergedStore.get(key);
            assertThat("custom value in merged state store", customResult, equalTo(customConfig));


            intersectionTopic.pipeInput(intersectionConfig.intersectionKey(), intersectionConfig);
            var intersectionStore = driver.getKeyValueStore(intersectionStateStore);
            var intersectionResult = intersectionStore.get(new IntersectionConfigKey(regionId, intersectionId, key));
            assertThat("intersection state store", intersectionResult, equalTo(intersectionConfig));



        }

    }

    @Test
    public void testConfigTopology_InvalidPayloadsAreNotTombstones() {
        var configTopology = new ConfigTopology();
        configTopology.setParameters(ConfigTestUtils.getParameters());
        var topology = configTopology.buildTopology();
        var streamsConfig = new Properties();
        streamsConfig.put(StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
                LogAndContinueExceptionHandler.class.getName());

        try (TopologyTestDriver driver = new TopologyTestDriver(topology, streamsConfig)) {
            var defaultTopic = driver.createInputTopic(defaultTableName,
                    Serdes.String().serializer(), JsonSerdes.DefaultConfig().serializer());
            var rawDefaultTopic = driver.createInputTopic(defaultTableName,
                    Serdes.String().serializer(), Serdes.ByteArray().serializer());
            var intersectionTopic = driver.createInputTopic(intersectionTableName,
                    JsonSerdes.IntersectionConfigKey().serializer(), JsonSerdes.IntersectionConfig().serializer());
            var rawIntersectionTopic = driver.createInputTopic(intersectionTableName,
                    JsonSerdes.IntersectionConfigKey().serializer(), Serdes.ByteArray().serializer());

            final var defaultConfig = getDefaultConfig();
            final var intersectionConfig = getIntersectionConfig();
            final var intersectionKey = intersectionConfig.intersectionKey();
            defaultTopic.pipeInput(key, defaultConfig);
            intersectionTopic.pipeInput(intersectionKey, intersectionConfig);
            var mergedStore = driver.getKeyValueStore(mergedStateStore);
            var intersectionKvStore = driver.getKeyValueStore(intersectionStateStore);

            for (String payload : new String[] { "", "   ", "{}", "[]", "{\"key\":\"key\"}" }) {
                rawDefaultTopic.pipeInput(key, payload.getBytes());
                rawIntersectionTopic.pipeInput(intersectionKey, payload.getBytes());
                assertThat("default config kept after " + payload, mergedStore.get(key), equalTo(defaultConfig));
                assertThat("intersection config kept after " + payload, intersectionKvStore.get(intersectionKey),
                        equalTo(intersectionConfig));
            }

            // A real tombstone still deletes
            rawDefaultTopic.pipeInput(key, (byte[]) null);
            rawIntersectionTopic.pipeInput(intersectionKey, (byte[]) null);
            assertThat("default config deleted", mergedStore.get(key), nullValue());
            assertThat("intersection config deleted", intersectionKvStore.get(intersectionKey), nullValue());
        }
    }

    @Test
    public void testListIntersectionConfigs_SkipsUnreadableEntries() {
        var configTopology = new ConfigTopology();
        configTopology.setParameters(ConfigTestUtils.getParameters());
        var streams = mock(KafkaStreams.class);
        configTopology.setStreams(streams);
        when(streams.store(any())).thenReturn(intersectionStore);
        final IntersectionConfig<Integer> intersectionConfig = ConfigTestUtils.getIntersectionConfig();
        when(intersectionStore.all()).thenReturn(intersectionIterator);
        when(intersectionIterator.hasNext()).thenReturn(true, true, true, false);
        when(intersectionIterator.next())
                .thenThrow(new RuntimeException("Exception deserializing for topic test: Missing type"))
                .thenReturn(new KeyValue<>(intersectionConfig.intersectionKey(), null))
                .thenReturn(new KeyValue<>(intersectionConfig.intersectionKey(), intersectionConfig));

        Collection<IntersectionConfig<?>> configList = configTopology.listIntersectionConfigs(intersectionConfig.getKey());

        assertThat(configList, contains(intersectionConfig));
        verify(intersectionIterator).close();
    }

    @Test
    public void testGetIntersectionConfig_SkipsUnreadableEntries() {
        var configTopology = new ConfigTopology();
        configTopology.setParameters(ConfigTestUtils.getParameters());
        var streams = mock(KafkaStreams.class);
        configTopology.setStreams(streams);
        when(streams.store(any())).thenReturn(intersectionStore);
        final IntersectionConfig<Integer> intersectionConfig = ConfigTestUtils.getIntersectionConfig();
        when(intersectionStore.all()).thenReturn(intersectionIterator);
        when(intersectionIterator.hasNext()).thenReturn(true, true, false);
        when(intersectionIterator.next())
                .thenThrow(new RuntimeException("Exception deserializing for topic test: Missing type"))
                .thenReturn(new KeyValue<>(intersectionConfig.intersectionKey(), intersectionConfig));

        var result = configTopology.getIntersectionConfig(intersectionConfig.intersectionKey());

        assertThat(result.isPresent(), is(true));
        assertThat(result.get(), equalTo(intersectionConfig));
    }

    /**
     * Reads through the same query wrapper that {@link KafkaStreams#store} returns, instead of a mock iterator.
     * That wrapper's iterator reads ahead, so it deserializes the next record in hasNext(), not in next().
     */
    @Test
    public void testListIntersectionConfigs_SkipsMalformedRestoredRecord() {
        var configTopology = new ConfigTopology();
        configTopology.setParameters(ConfigTestUtils.getParameters());

        try (TopologyTestDriver driver = new TopologyTestDriver(configTopology.buildTopology(), new Properties())) {
            var intersectionTopic = driver.createInputTopic(intersectionTableName,
                    JsonSerdes.IntersectionConfigKey().serializer(), JsonSerdes.IntersectionConfig().serializer());

            // Valid configs that sort before and after the malformed one in the store
            final var configBefore = ConfigTestUtils.getIntersectionConfig();
            configBefore.setIntersectionID(intersectionId - 1);
            final var configAfter = ConfigTestUtils.getIntersectionConfig();
            configAfter.setIntersectionID(intersectionId + 1);
            intersectionTopic.pipeInput(configBefore.intersectionKey(), configBefore);
            intersectionTopic.pipeInput(configAfter.intersectionKey(), configAfter);

            var store = driver.getTimestampedKeyValueStore(intersectionStateStore);
            putRestoredRecord(store, new IntersectionConfigKey(regionId, intersectionId, key), "not json");

            var streams = mock(KafkaStreams.class);
            var storeProvider = new QueryableStoreProvider(
                    new GlobalStateStoreProvider(Map.of(intersectionStateStore, store)));
            when(streams.store(any())).thenAnswer(invocation ->
                    storeProvider.getStore(invocation.<StoreQueryParameters<?>>getArgument(0)));
            configTopology.setStreams(streams);

            Collection<IntersectionConfig<?>> configList = configTopology.listIntersectionConfigs(key);

            assertThat(configList, containsInAnyOrder(configBefore, configAfter));
        }
    }

    /**
     * Put raw bytes in the innermost store, bypassing the serdes and cache, like a global store restore does.
     */
    @SuppressWarnings("unchecked")
    private static void putRestoredRecord(StateStore store, IntersectionConfigKey configKey, String value) {
        byte[] keyBytes = JsonSerdes.IntersectionConfigKey().serializer().serialize(intersectionTableName, configKey);
        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        // Timestamped stores prefix the value with an 8-byte timestamp
        byte[] timestampedValue = ByteBuffer.allocate(Long.BYTES + valueBytes.length)
                .putLong(0L).put(valueBytes).array();
        StateStore rawStore = store;
        while (rawStore instanceof WrappedStateStore<?, ?, ?> wrapper) {
            rawStore = wrapper.wrapped();
        }
        ((KeyValueStore<Bytes, byte[]>) rawStore).put(Bytes.wrap(keyBytes), timestampedValue);
    }

    @Test
    public void testInitializeProperties() {
        var configTopology = new ConfigTopology();
        var streams = mock(KafkaStreams.class);
        when(streams.state()).thenReturn(KafkaStreams.State.ERROR, KafkaStreams.State.CREATED, KafkaStreams.State.RUNNING);
        configTopology.setStreams(streams);
        configTopology.initializeProperties();

    }

    @Test
    public void testInitializeProperties_MalformedDefaultConfigDoesNotBlockOthers() {
        var configTopology = new ConfigTopology();
        configTopology.setParameters(ConfigTestUtils.getParameters());
        var streams = mock(KafkaStreams.class);
        when(streams.state()).thenReturn(KafkaStreams.State.RUNNING);
        when(streams.store(any())).thenReturn(defaultStore);
        final String malformedKey = "malformed";
        when(defaultStore.get(anyString())).thenAnswer(invocation -> {
            if (malformedKey.equals(invocation.getArgument(0))) {
                throw new RuntimeException("Exception deserializing for topic test: Missing type");
            }
            return ConfigTestUtils.getDefaultConfig();
        });
        configTopology.setStreams(streams);

        // Listeners aren't called in a defined order, so use several keys to have some after the malformed one
        final List<String> restoredKeys = new ArrayList<>();
        for (String configKey : List.of("a", "b", malformedKey, "y", "z")) {
            configTopology.registerDefaultListener(configKey, config -> restoredKeys.add(configKey));
        }

        configTopology.initializeProperties();

        assertThat(restoredKeys, containsInAnyOrder("a", "b", "y", "z"));
    }

    @Test
    public void testInitializeProperties_FailedIntersectionListenerDoesNotBlockOthers() {
        var configTopology = new ConfigTopology();
        configTopology.setParameters(ConfigTestUtils.getParameters());
        var streams = mock(KafkaStreams.class);
        when(streams.state()).thenReturn(KafkaStreams.State.RUNNING);
        when(streams.store(any())).thenReturn(intersectionStore);
        final var failingConfig = ConfigTestUtils.getIntersectionConfig();
        final var nextConfig = ConfigTestUtils.getIntersectionConfig();
        nextConfig.setIntersectionID(intersectionId + 1);
        when(intersectionStore.all()).thenReturn(intersectionIterator);
        when(intersectionIterator.hasNext()).thenReturn(true, true, false);
        when(intersectionIterator.next())
                .thenReturn(new KeyValue<>(failingConfig.intersectionKey(), failingConfig))
                .thenReturn(new KeyValue<>(nextConfig.intersectionKey(), nextConfig));
        configTopology.setStreams(streams);

        final List<Integer> restoredIds = new ArrayList<>();
        configTopology.registerIntersectionListener(key, config -> {
            if (config.getIntersectionID() == intersectionId) {
                throw new IllegalStateException("Listener failed");
            }
            restoredIds.add(config.getIntersectionID());
        });

        configTopology.initializeProperties();

        assertThat(restoredIds, contains(intersectionId + 1));
    }

    @Test
    public void testListIntersectionConfigs_UnavailableStoreThrows() {
        var configTopology = new ConfigTopology();
        configTopology.setParameters(ConfigTestUtils.getParameters());
        var streams = mock(KafkaStreams.class);
        when(streams.store(any())).thenReturn(intersectionStore);
        when(intersectionStore.all()).thenReturn(intersectionIterator);
        when(intersectionIterator.hasNext()).thenThrow(new InvalidStateStoreException("Store is closed"));
        configTopology.setStreams(streams);

        // Must fail, not retry the closed iterator forever
        assertTimeoutPreemptively(Duration.ofSeconds(10), () ->
                assertThrows(InvalidStateStoreException.class, () -> configTopology.listIntersectionConfigs(key)));
        verify(intersectionIterator).close();
    }

    @Mock
    ReadOnlyKeyValueStore<String, DefaultConfig<Integer>> defaultStore;



    @Mock
    KafkaTemplate<String, String> mockKafkaTemplate;

    @Mock
    ReadOnlyKeyValueStore<IntersectionConfigKey, IntersectionConfig<Integer>> intersectionStore;



    @Mock
    KeyValueIterator<IntersectionConfigKey, IntersectionConfig<Integer>> intersectionIterator;

    @Mock
    KeyValueIterator<String, DefaultConfig<Integer>> defaultIterator;



    @Test
    public void testGetDefaultConfig() {
        var configTopology = new ConfigTopology();
        var parameters = ConfigTestUtils.getParameters();
        configTopology.setParameters(parameters);
        var streams = mock(KafkaStreams.class);
        when(streams.store(any())).thenReturn(defaultStore);
        final DefaultConfig<Integer> defaultConfig = new DefaultConfig<>();
        when(defaultStore.get(anyString())).thenReturn(defaultConfig);
        configTopology.setStreams(streams);
        var result = configTopology.getDefaultConfig(key);
        assertThat(result, equalTo(defaultConfig));
    }




    @Test
    public void testUpdateDefaultConfig() throws Exception {
        var configTopology = new ConfigTopology();
        var parameters = ConfigTestUtils.getParameters();
        configTopology.setParameters(parameters);
        var streams = mock(KafkaStreams.class);
        final DefaultConfig defaultConfig = ConfigTestUtils.getDefaultConfig();
        configTopology.setStreams(streams);
        configTopology.setKafkaTemplate(mockKafkaTemplate);
        configTopology.updateDefaultConfig(defaultConfig);
        verify(mockKafkaTemplate).send(anyString(), anyString(), anyString());
    }

    @Test
    public void testUpdateCustomConfig() throws Exception {
        var configTopology = new ConfigTopology();
        var parameters = ConfigTestUtils.getParameters();
        configTopology.setParameters(parameters);
        var streams = mock(KafkaStreams.class);
        when(streams.store(any())).thenReturn(defaultStore);
        final DefaultConfig defaultConfig = ConfigTestUtils.getDefaultConfig();
        when(defaultStore.get(anyString())).thenReturn(defaultConfig);
        configTopology.setStreams(streams);
        configTopology.setKafkaTemplate(mockKafkaTemplate);
        final DefaultConfig customConfig = ConfigTestUtils.getCustomConfig();
        var result = configTopology.updateCustomConfig(customConfig);
        assertThat(result.getResult(), equalTo(ConfigUpdateResult.Result.UPDATED));
    }

    @Test
    public void testGetIntersectionConfig() throws Exception {
        var configTopology = new ConfigTopology();
        var parameters = ConfigTestUtils.getParameters();
        configTopology.setParameters(parameters);
        var streams = mock(KafkaStreams.class);
        configTopology.setStreams(streams);
        when(streams.store(any())).thenReturn(intersectionStore);
        final IntersectionConfig<Integer> intersectionConfig = ConfigTestUtils.getIntersectionConfig();
        when(intersectionStore.all()).thenReturn(intersectionIterator);
        when(intersectionIterator.hasNext()).thenReturn(true, false);
        when(intersectionIterator.next()).thenReturn(new KeyValue<>(intersectionConfig.intersectionKey(), intersectionConfig));
        var result = configTopology.getIntersectionConfig(intersectionConfig.intersectionKey());
        assertTrue(result.isPresent());
        assertThat(result.get(), equalTo(intersectionConfig));
    }

    @Test
    public void testUpdateIntersectionConfig() throws Exception {
        var configTopology = new ConfigTopology();
        var parameters = ConfigTestUtils.getParameters();
        configTopology.setParameters(parameters);
        var streams = mock(KafkaStreams.class);
        configTopology.setStreams(streams);
        configTopology.setKafkaTemplate(mockKafkaTemplate);

        when(streams.store(any())).thenReturn(defaultStore, intersectionStore);
        final DefaultConfig defaultConfig = ConfigTestUtils.getDefaultConfig();
        when(defaultStore.get(anyString())).thenReturn(defaultConfig);

        final IntersectionConfig<Integer> intersectionConfig = ConfigTestUtils.getIntersectionConfig();
        when(intersectionStore.all()).thenReturn(intersectionIterator);
        when(intersectionIterator.hasNext()).thenReturn(true, false);
        when(intersectionIterator.next()).thenReturn(new KeyValue<>(intersectionConfig.intersectionKey(), intersectionConfig));

        var result = configTopology.updateIntersectionConfig(intersectionConfig);
        assertThat(result.getResult(), equalTo(ConfigUpdateResult.Result.UPDATED));
        verify(mockKafkaTemplate).send(anyString(), anyString(), anyString());
    }

    @Test
    public void testUpdateIntersectionConfig_NoRegion() throws Exception {
        var configTopology = new ConfigTopology();
        var parameters = ConfigTestUtils.getParameters();
        configTopology.setParameters(parameters);
        var streams = mock(KafkaStreams.class);
        configTopology.setStreams(streams);
        configTopology.setKafkaTemplate(mockKafkaTemplate);

        when(streams.store(any())).thenReturn(defaultStore, intersectionStore);
        final DefaultConfig defaultConfig = ConfigTestUtils.getDefaultConfig();
        when(defaultStore.get(anyString())).thenReturn(defaultConfig);

        final IntersectionConfig<Integer> intersectionConfig = ConfigTestUtils.getIntersectionConfig_NoRegion();
        when(intersectionStore.all()).thenReturn(intersectionIterator);
        when(intersectionIterator.hasNext()).thenReturn(true, false);
        when(intersectionIterator.next()).thenReturn(new KeyValue<>(intersectionConfig.intersectionKey(), intersectionConfig));

        var result = configTopology.updateIntersectionConfig(intersectionConfig);
        assertThat(result.getResult(), equalTo(ConfigUpdateResult.Result.UPDATED));
        verify(mockKafkaTemplate).send(anyString(), anyString(), anyString());
    }

    @Test
    public void testListIntersectionConfigs() throws Exception {
        var configTopology = new ConfigTopology();
        var parameters = ConfigTestUtils.getParameters();
        configTopology.setParameters(parameters);
        var streams = mock(KafkaStreams.class);
        configTopology.setStreams(streams);
        configTopology.setKafkaTemplate(mockKafkaTemplate);

        when(streams.store(any())).thenReturn(intersectionStore);
        final IntersectionConfig<Integer> intersectionConfig = ConfigTestUtils.getIntersectionConfig();
        when(intersectionStore.all()).thenReturn(intersectionIterator);
        when(intersectionIterator.hasNext()).thenReturn(true, false);
        when(intersectionIterator.next()).thenReturn(new KeyValue<>(intersectionConfig.intersectionKey(), intersectionConfig));
        Collection<IntersectionConfig<?>> configList = configTopology.listIntersectionConfigs(intersectionConfig.getKey());

        assertThat(configList, hasSize(1));
    }

    @Test
    public void testMapIntersectionConfigs() throws Exception {
        var configTopology = new ConfigTopology();
        var parameters = ConfigTestUtils.getParameters();
        configTopology.setParameters(parameters);
        var streams = mock(KafkaStreams.class);
        configTopology.setStreams(streams);
        configTopology.setKafkaTemplate(mockKafkaTemplate);

        when(streams.store(any())).thenReturn(intersectionStore);
        final IntersectionConfig<Integer> intersectionConfig = ConfigTestUtils.getIntersectionConfig();
        when(intersectionStore.all()).thenReturn(intersectionIterator);
        when(intersectionIterator.hasNext()).thenReturn(true, false);
        when(intersectionIterator.next()).thenReturn(new KeyValue<>(intersectionConfig.intersectionKey(), intersectionConfig));
        var configMap = configTopology.mapIntersectionConfigs();

        assertThat(configMap.listConfigs(), hasSize(1));
    }

    @Test
    public void testMapDefaultConfigs() {
        var configTopology = new ConfigTopology();
        var parameters = ConfigTestUtils.getParameters();
        configTopology.setParameters(parameters);
        var streams = mock(KafkaStreams.class);
        when(streams.store(any())).thenReturn(defaultStore);
        final DefaultConfig<Integer> defaultConfig = new DefaultConfig<>();
        when(defaultStore.all()).thenReturn(defaultIterator);
        when(defaultIterator.hasNext()).thenReturn(true, false);
        when(defaultIterator.next()).thenReturn(new KeyValue<>(key, defaultConfig));
        configTopology.setStreams(streams);
        var result = configTopology.mapDefaultConfigs();
        assertThat(result.keySet(), hasSize(1));
    }

    @Test
    public void testUpdateDefaultConfig_SerializationError() {
        var configTopology = new ConfigTopology();
        configTopology.setParameters(ConfigTestUtils.getParameters());
        configTopology.setStreams(mock(KafkaStreams.class));
        configTopology.setKafkaTemplate(mockKafkaTemplate);
        var defaultConfig = ConfigTestUtils.getDefaultConfig(new UnserializableValue(), UnserializableValue.class.getName());

        var ex = assertThrows(RuntimeException.class, () -> configTopology.updateDefaultConfig(defaultConfig));
        assertThat("cause", ex.getCause(), instanceOf(JacksonException.class));
        verify(mockKafkaTemplate, never()).send(anyString(), anyString(), anyString());
    }

    @Test
    public void testUpdateCustomConfig_SerializationError() {
        var configTopology = new ConfigTopology();
        configTopology.setParameters(ConfigTestUtils.getParameters());
        var streams = mock(KafkaStreams.class);
        when(streams.store(any())).thenReturn(defaultStore);
        final DefaultConfig defaultConfig = ConfigTestUtils.getDefaultConfig(
                defaultValue, UnserializableValue.class.getName());
        when(defaultStore.get(anyString())).thenReturn(defaultConfig);
        configTopology.setStreams(streams);
        configTopology.setKafkaTemplate(mockKafkaTemplate);
        var customConfig = ConfigTestUtils.getDefaultConfig(new UnserializableValue(), UnserializableValue.class.getName());

        var ex = assertThrows(ConfigException.class, () -> configTopology.updateCustomConfig(customConfig));
        assertSerializationError(ex);
        verify(mockKafkaTemplate, never()).send(anyString(), anyString(), anyString());
    }

    @Test
    public void testUpdateIntersectionConfig_SerializationError() {
        var configTopology = new ConfigTopology();
        configTopology.setParameters(ConfigTestUtils.getParameters());
        var streams = mock(KafkaStreams.class);
        configTopology.setStreams(streams);
        configTopology.setKafkaTemplate(mockKafkaTemplate);

        when(streams.store(any())).thenReturn(defaultStore, intersectionStore);
        final DefaultConfig defaultConfig = ConfigTestUtils.getDefaultConfig(
                defaultValue, UnserializableValue.class.getName());
        when(defaultStore.get(anyString())).thenReturn(defaultConfig);
        when(intersectionStore.all()).thenReturn(intersectionIterator);
        when(intersectionIterator.hasNext()).thenReturn(false);
        var intersectionConfig = ConfigTestUtils.getIntersectionConfig(new UnserializableValue(), UnserializableValue.class.getName());

        var ex = assertThrows(ConfigException.class, () -> configTopology.updateIntersectionConfig(intersectionConfig));
        assertSerializationError(ex);
        verify(mockKafkaTemplate, never()).send(anyString(), anyString(), anyString());
    }

    @Test
    public void testDeleteIntersectionConfig() throws Exception {
        var configTopology = new ConfigTopology();
        configTopology.setParameters(ConfigTestUtils.getParameters());
        configTopology.setStreams(mock(KafkaStreams.class));
        configTopology.setKafkaTemplate(mockKafkaTemplate);
        var configKey = new IntersectionConfigKey(regionId, intersectionId, key);

        var result = configTopology.deleteIntersectionConfig(configKey);
        assertThat(result.getResult(), equalTo(ConfigUpdateResult.Result.REMOVED));
        // A null value deletes the key from the intersection config table
        verify(mockKafkaTemplate).send(eq(intersectionTableName), anyString(), isNull());
    }

    @Test
    public void testDeleteIntersectionConfig_SerializationError() {
        var configTopology = new ConfigTopology();
        configTopology.setParameters(ConfigTestUtils.getParameters());
        configTopology.setStreams(mock(KafkaStreams.class));
        configTopology.setKafkaTemplate(mockKafkaTemplate);
        var configKey = new UnserializableIntersectionConfigKey();

        var ex = assertThrows(ConfigException.class, () -> configTopology.deleteIntersectionConfig(configKey));
        assertSerializationError(ex);
        verify(mockKafkaTemplate, never()).send(anyString(), anyString(), any());
    }

    private void assertSerializationError(ConfigException ex) {
        assertThat("cause", ex.getCause(), instanceOf(JacksonException.class));
        assertThat("result", ex.getResult().getResult(), equalTo(ConfigUpdateResult.Result.ERROR));
        assertThat("message", ex.getResult().getMessage(), startsWith("JacksonException:"));
    }

    /**
     * A config value that can't be serialized to JSON.
     */
    public static class UnserializableValue {
        public String getValue() {
            throw new IllegalStateException("Can't serialize UnserializableValue");
        }
    }

    /**
     * An intersection config key that can't be serialized to JSON.
     */
    public static class UnserializableIntersectionConfigKey extends IntersectionConfigKey {
        @Override
        public String getKey() {
            throw new IllegalStateException("Can't serialize UnserializableIntersectionConfigKey");
        }
    }
}
