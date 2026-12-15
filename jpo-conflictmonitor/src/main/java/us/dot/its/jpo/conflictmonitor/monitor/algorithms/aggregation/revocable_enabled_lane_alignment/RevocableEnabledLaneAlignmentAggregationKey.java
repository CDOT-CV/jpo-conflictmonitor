package us.dot.its.jpo.conflictmonitor.monitor.algorithms.aggregation.revocable_enabled_lane_alignment;

import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;
import us.dot.its.jpo.asn.j2735.r2024.SPAT.MovementPhaseState;
import us.dot.its.jpo.conflictmonitor.monitor.models.events.revocable_enabled_lane_alignment.RevocableEnabledLaneAlignmentEvent;
import us.dot.its.jpo.geojsonconverter.partitioner.RsuIntersectionKey;


import java.util.Set;

/**
 * Key to aggregate/deduplicate unique values for
 * {@link RevocableEnabledLaneAlignmentEvent}s
 */
@Getter
@Setter
@EqualsAndHashCode(callSuper = true)
@ToString(callSuper = true)
public class RevocableEnabledLaneAlignmentAggregationKey
    extends RsuIntersectionKey {

    MovementPhaseState eventState;
    Set<Integer> revocableLaneList;
    Set<Integer> enabledLaneList;

}
