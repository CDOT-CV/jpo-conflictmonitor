package us.dot.its.jpo.conflictmonitor.monitor.models.config;

import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import us.dot.its.jpo.conflictmonitor.monitor.algorithms.aggregation.EventAlgorithmMap;
import us.dot.its.jpo.conflictmonitor.monitor.algorithms.aggregation.EventTopicMap;
import us.dot.its.jpo.conflictmonitor.monitor.models.concurrent_permissive.ConnectedLanesPairList;
import us.dot.its.jpo.conflictmonitor.monitor.models.event_state_progression.PhaseStateTransitionList;

/**
 * Allow-list of the value types a {@link Config} may declare in its {@code type} field.
 * <p>
 * The {@code type} string arrives in untrusted REST and Kafka input.  Resolving it with
 * {@code Class.forName} would let a sender load, initialize, and populate any class on the
 * classpath (a deserialization gadget), so only these known config value types are accepted.
 * Keep this list in sync with {@code ConfigInitializer.createConfig}.
 */
public final class ConfigValueTypes {

    private static final Map<String, Class<?>> ALLOWED = Stream.of(
            Integer.class,
            String.class,
            Boolean.class,
            Double.class,
            Long.class,
            ConnectedLanesPairList.class,
            PhaseStateTransitionList.class,
            EventTopicMap.class,
            EventAlgorithmMap.class,
            ChronoUnit.class
        ).collect(Collectors.toUnmodifiableMap(Class::getName, type -> type));

    private ConfigValueTypes() {}

    /**
     * Resolves an allow-listed config value type by its fully qualified class name.
     *
     * @param typeName the fully qualified class name from the config's {@code type} field
     * @return the corresponding class
     * @throws IllegalArgumentException if the type is not allow-listed
     */
    public static Class<?> resolve(String typeName) {
        Class<?> type = typeName != null ? ALLOWED.get(typeName) : null;
        if (type == null) {
            throw new IllegalArgumentException("Config value type is not allowed: " + typeName);
        }
        return type;
    }

    /**
     * @param type a config value type
     * @return whether the type is allow-listed
     */
    public static boolean isAllowed(Class<?> type) {
        return type != null && ALLOWED.get(type.getName()) == type;
    }
}
