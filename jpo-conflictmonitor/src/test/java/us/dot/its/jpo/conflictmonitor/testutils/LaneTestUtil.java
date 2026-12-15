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
import us.dot.its.jpo.asn.j2735.r2024.Common.Offset_B10;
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
