package us.dot.its.jpo.conflictmonitor.monitor.models;

import java.math.BigDecimal;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.locationtech.jts.geom.Coordinate;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;


import us.dot.its.jpo.asn.j2735.r2024.Common.NodeOffsetPointXY;
import us.dot.its.jpo.ode.plugin.j2735.OdePosition3D;

import static us.dot.its.jpo.conflictmonitor.testutils.LaneTestUtil.*;

/**
 * Unit tests for {@link LaneConnection}
 */
public class LaneConnectionTest {
    
    @Test
    public void testDetectConflict_Parallel() {
        var connection = connection();
        var parallelConnection = parallelConnection();
        boolean result = connection.detectConflict(parallelConnection);
        assertThat("parallel connection", result, equalTo(false));
    }

    @Test
    public void testDetectConflict_Crossing() {
        var connection = connection();
        var crossingConnection = crossingConnection();
        boolean result = connection.detectConflict(crossingConnection);
        assertThat("crossing connection", result, equalTo(true));
    }

    // Offsets at the limits of each node-XY choice's range
    public static Stream<Arguments> getNodeXYParams() {
        return Stream.of(
                Arguments.of(1, 511, -512),
                Arguments.of(2, 1023, -1024),
                Arguments.of(3, 2047, -2048),
                Arguments.of(4, 4095, -4096),
                Arguments.of(5, 8191, -8192),
                Arguments.of(6, 32767, -32768)
        );
    }

    @ParameterizedTest
    @MethodSource("getNodeXYParams")
    public void testGetNodeXY(int xyChoice, long x, long y) {
        var connection = new LaneConnection();
        Coordinate offset = connection.getNodeXY(getNodeOffset(xyChoice, x, y));
        assertThat(String.format("node-XY%d offset", xyChoice), offset, notNullValue());
        assertThat(String.format("node-XY%d x", xyChoice), offset.getX(), equalTo((double) x));
        assertThat(String.format("node-XY%d y", xyChoice), offset.getY(), equalTo((double) y));
    }

    @Test
    public void testGetNodeXY_NoXYChoice() {
        var connection = new LaneConnection();
        Coordinate offset = connection.getNodeXY(new NodeOffsetPointXY());
        assertThat("no node-XY choice", offset, nullValue());
    }

    @Test
    public void testLaneToLineString_MixedNodeWidths() {
        // Each node offset is relative to the previous node, regardless of the node-XY choice used.
        var lane = getGenericLane(1,
                new double[][] { { 100, -200 }, { 1500, 300 }, { -20000, 15000 } },
                new int[] { 1, 3, 6 });
        var connection = new LaneConnection();
        Coordinate[] coords = connection.laneToLineString(lane).getCoordinates();
        assertThat(coords.length, equalTo(3));
        assertThat("first node", coords[0], equalTo(new Coordinate(100, -200)));
        assertThat("second node", coords[1], equalTo(new Coordinate(1600, 100)));
        assertThat("third node", coords[2], equalTo(new Coordinate(-18400, 15100)));
    }



    public static final int SIGNAL_GROUP = 10;
    public static final OdePosition3D REFERENCE_POINT 
            = new OdePosition3D(BigDecimal.valueOf(39.7), BigDecimal.valueOf(-104.9), BigDecimal.valueOf(1609.0));
        

    public static LaneConnection connection() {
        var ingress = getGenericLane(1, new double[][] { { 2, 0 }, { 0, 1 } });
        var egress = getGenericLane(2, new double[][] { { 2, 3 }, { 0, 1 } });
        return new LaneConnection(REFERENCE_POINT, ingress, egress, SIGNAL_GROUP);

    }

    public static LaneConnection parallelConnection() {
        var ingress = getGenericLane(3, new double[][] { { 1, 0 }, { 0, 1 } });
        var egress = getGenericLane(4, new double[][] { { 1, 3 }, { 0, 1 } });
        return new LaneConnection(REFERENCE_POINT, ingress, egress, SIGNAL_GROUP);
    }

    public static LaneConnection crossingConnection() {
        var ingress = getGenericLane(5, new double[][] { { 0, 2 }, { 1, 0 } });
        var egress = getGenericLane(6, new double[][] { { 3, 2 }, { 1, 0 } });
        return new LaneConnection(REFERENCE_POINT, ingress, egress, SIGNAL_GROUP);
    }

   

    
}
