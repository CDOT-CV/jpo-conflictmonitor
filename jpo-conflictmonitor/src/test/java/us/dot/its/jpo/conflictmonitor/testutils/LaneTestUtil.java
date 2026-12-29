package us.dot.its.jpo.conflictmonitor.testutils;

import java.util.Arrays;

import us.dot.its.jpo.asn.j2735.r2024.Common.Elevation;
import us.dot.its.jpo.asn.j2735.r2024.Common.LaneID;
import us.dot.its.jpo.asn.j2735.r2024.Common.Latitude;
import us.dot.its.jpo.asn.j2735.r2024.Common.Longitude;
import us.dot.its.jpo.asn.j2735.r2024.Common.NodeListXY;
import us.dot.its.jpo.asn.j2735.r2024.Common.NodeOffsetPointXY;
import us.dot.its.jpo.asn.j2735.r2024.Common.NodeSetXY;
import us.dot.its.jpo.asn.j2735.r2024.Common.NodeXY;
import us.dot.its.jpo.asn.j2735.r2024.Common.Node_XY_20b;
import us.dot.its.jpo.asn.j2735.r2024.Common.Node_XY_22b;
import us.dot.its.jpo.asn.j2735.r2024.Common.Node_XY_24b;
import us.dot.its.jpo.asn.j2735.r2024.Common.Node_XY_26b;
import us.dot.its.jpo.asn.j2735.r2024.Common.Node_XY_28b;
import us.dot.its.jpo.asn.j2735.r2024.Common.Node_XY_32b;
import us.dot.its.jpo.asn.j2735.r2024.Common.Offset_B10;
import us.dot.its.jpo.asn.j2735.r2024.Common.Offset_B11;
import us.dot.its.jpo.asn.j2735.r2024.Common.Offset_B12;
import us.dot.its.jpo.asn.j2735.r2024.Common.Offset_B13;
import us.dot.its.jpo.asn.j2735.r2024.Common.Offset_B14;
import us.dot.its.jpo.asn.j2735.r2024.Common.Offset_B16;
import us.dot.its.jpo.asn.j2735.r2024.Common.Position3D;
import us.dot.its.jpo.asn.j2735.r2024.Common.SignalGroupID;
import us.dot.its.jpo.asn.j2735.r2024.MapData.ConnectingLane;
import us.dot.its.jpo.asn.j2735.r2024.MapData.Connection;
import us.dot.its.jpo.asn.j2735.r2024.MapData.ConnectsToList;
import us.dot.its.jpo.asn.j2735.r2024.MapData.GenericLane;
import us.dot.its.jpo.asn.j2735.r2024.MapData.IntersectionGeometry;
import us.dot.its.jpo.asn.j2735.r2024.MapData.LaneList;

/**
 * Helper methods to generate lane test data.
 */
public class LaneTestUtil {

    public static GenericLane getGenericLane(Integer laneId, double[][] offsets) {
        var lane = new GenericLane();
        if (laneId != null) {
            lane.setLaneID(new LaneID(laneId));
        }
        var nodeList = new NodeListXY();
        lane.setNodeList(nodeList);

        var nodes = new NodeSetXY();
        for (double[] point : offsets) {
            var node = new NodeXY();
            var delta = new NodeOffsetPointXY();
            var nodeXY = new Node_XY_20b();
            nodeXY.setX(new Offset_B10((long) point[0]));
            nodeXY.setY(new Offset_B10((long) point[1]));
            delta.setNode_XY1(nodeXY);
            node.setDelta(delta);
            nodes.add(node);
        }

        nodeList.setNodes(nodes);

        return lane;
    }

    /**
     * Creates a lane whose nodes use the given node-XY choices (1 = node-XY1 (20b) through
     * 6 = node-XY6 (32b)) for each offset.
     */
    public static GenericLane getGenericLane(Integer laneId, double[][] offsets, int[] xyChoices) {
        var lane = new GenericLane();
        if (laneId != null) {
            lane.setLaneID(new LaneID(laneId));
        }
        var nodeList = new NodeListXY();
        lane.setNodeList(nodeList);
        var nodes = new NodeSetXY();
        for (int i = 0; i < offsets.length; i++) {
            var node = new NodeXY();
            node.setDelta(getNodeOffset(xyChoices[i], (long) offsets[i][0], (long) offsets[i][1]));
            nodes.add(node);
        }
        nodeList.setNodes(nodes);
        return lane;
    }

    /**
     * Creates a node offset with the given node-XY choice populated.
     *
     * @param xyChoice 1 = node-XY1 (20b), 2 = node-XY2 (22b), 3 = node-XY3 (24b),
     *                 4 = node-XY4 (26b), 5 = node-XY5 (28b), 6 = node-XY6 (32b)
     * @param x X offset in cm
     * @param y Y offset in cm
     */
    public static NodeOffsetPointXY getNodeOffset(int xyChoice, long x, long y) {
        var delta = new NodeOffsetPointXY();
        switch (xyChoice) {
            case 1 -> {
                var nodeXY = new Node_XY_20b();
                nodeXY.setX(new Offset_B10(x));
                nodeXY.setY(new Offset_B10(y));
                delta.setNode_XY1(nodeXY);
            }
            case 2 -> {
                var nodeXY = new Node_XY_22b();
                nodeXY.setX(new Offset_B11(x));
                nodeXY.setY(new Offset_B11(y));
                delta.setNode_XY2(nodeXY);
            }
            case 3 -> {
                var nodeXY = new Node_XY_24b();
                nodeXY.setX(new Offset_B12(x));
                nodeXY.setY(new Offset_B12(y));
                delta.setNode_XY3(nodeXY);
            }
            case 4 -> {
                var nodeXY = new Node_XY_26b();
                nodeXY.setX(new Offset_B13(x));
                nodeXY.setY(new Offset_B13(y));
                delta.setNode_XY4(nodeXY);
            }
            case 5 -> {
                var nodeXY = new Node_XY_28b();
                nodeXY.setX(new Offset_B14(x));
                nodeXY.setY(new Offset_B14(y));
                delta.setNode_XY5(nodeXY);
            }
            case 6 -> {
                var nodeXY = new Node_XY_32b();
                nodeXY.setX(new Offset_B16(x));
                nodeXY.setY(new Offset_B16(y));
                delta.setNode_XY6(nodeXY);
            }
            default -> throw new IllegalArgumentException("Invalid node-XY choice: " + xyChoice);
        }
        return delta;
    }

    public static GenericLane getGenericLane(Integer laneId, double[][] offsets,
            Integer signalGroup, Integer[] connectsTo) {

        var lane = getGenericLane(laneId, offsets);
        if (connectsTo != null) {
            var connectsToList = new ConnectsToList();
            for (Integer connectToLaneId : connectsTo) {
                if (connectToLaneId == null) {
                    continue;
                }
                var connection = new Connection();
                if (signalGroup != null) {
                    connection.setSignalGroup(new SignalGroupID(signalGroup));
                }
                var connectingLane = new ConnectingLane();
                connectingLane.setLane(new LaneID(connectToLaneId));
                connection.setConnectingLane(connectingLane);
                connectsToList.add(connection);
            }
            lane.setConnectsTo(connectsToList);
        }
        return lane;
    }

    public static IntersectionGeometry intersectionGeometry(
            Position3D refPoint, GenericLane... lanes) {
        var intersectionGeometry = new IntersectionGeometry();
        intersectionGeometry.setRefPoint(refPoint);
        var laneList = new LaneList();
        intersectionGeometry.setLaneSet(laneList);
        laneList.addAll(Arrays.asList(lanes));
        return intersectionGeometry;
    }

    public static Position3D getRefPoint(double lon, double lat, double alt) {
        var refPoint = new Position3D();
        refPoint.setLat(new Latitude(Math.round(lat * 1e7)));
        refPoint.setLong_(new Longitude(Math.round(lon * 1e7)));
        refPoint.setElevation(new Elevation(Math.round(alt * 10)));
        return refPoint;
    }

}
