package us.dot.its.jpo.conflictmonitor.monitor.models.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import us.dot.its.jpo.conflictmonitor.monitor.algorithms.aggregation.EventAlgorithmMap;
import us.dot.its.jpo.conflictmonitor.monitor.algorithms.aggregation.EventTopicMap;
import us.dot.its.jpo.conflictmonitor.monitor.models.concurrent_permissive.ConnectedLanesPairList;
import us.dot.its.jpo.conflictmonitor.monitor.models.event_state_progression.PhaseStateTransitionList;

import java.time.temporal.ChronoUnit;
import java.util.List;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class ConfigValueTypesTest {

    final List<Class<?>> allowedTypes = List.of(
            Integer.class, String.class, Boolean.class, Double.class, Long.class,
            ConnectedLanesPairList.class, PhaseStateTransitionList.class,
            EventTopicMap.class, EventAlgorithmMap.class, ChronoUnit.class);

    @Test
    public void testResolveAllowedTypes() {
        for (Class<?> type : allowedTypes) {
            assertThat(type.getName(), ConfigValueTypes.resolve(type.getName()), equalTo(type));
            assertThat(type.getName(), ConfigValueTypes.isAllowed(type), is(true));
        }
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"java.lang.Runtime", "does.not.Exist", "int", "java.lang.Object"})
    public void testResolveRejectsOtherTypes(String typeName) {
        assertThrows(IllegalArgumentException.class, () -> ConfigValueTypes.resolve(typeName));
    }

    @Test
    public void testIsAllowedRejectsOtherTypes() {
        assertThat(ConfigValueTypes.isAllowed(null), is(false));
        assertThat(ConfigValueTypes.isAllowed(Object.class), is(false));
        assertThat(ConfigValueTypes.isAllowed(Runtime.class), is(false));
    }
}
