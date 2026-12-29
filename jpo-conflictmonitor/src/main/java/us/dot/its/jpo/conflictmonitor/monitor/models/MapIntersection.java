package us.dot.its.jpo.conflictmonitor.monitor.models;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.locationtech.jts.io.WKTWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import lombok.Getter;

import us.dot.its.jpo.asn.j2735.r2024.Common.Position3D;
import us.dot.its.jpo.asn.j2735.r2024.MapData.Connection;
import us.dot.its.jpo.asn.j2735.r2024.MapData.ConnectsToList;
import us.dot.its.jpo.asn.j2735.r2024.MapData.GenericLane;
import us.dot.its.jpo.asn.j2735.r2024.MapData.IntersectionGeometry;
import us.dot.its.jpo.ode.plugin.j2735.OdePosition3D;


/**
 * Represents an intersection as defined in a MAP message, including its lanes and lane connections.
 * Provides methods to extract lane connections and output connection paths in WKT format.
 */
public class MapIntersection {

    /** Logger for MapIntersection operations. */
    private static final Logger logger = LoggerFactory.getLogger(MapIntersection.class);

    /** The intersection geometry as defined in the MAP message. */
    private final IntersectionGeometry intersectionGeometry;

    /** List of lane connections within the intersection. */
    @Getter private ArrayList<LaneConnection> laneConnections = new ArrayList<>();

    /**
     * Constructs a MapIntersection from the provided intersection geometry.
     *
     * @param intersectionGeometry the intersection geometry from the MAP message
     */
    public MapIntersection(IntersectionGeometry intersectionGeometry) {
        this.intersectionGeometry = intersectionGeometry;
        this.laneConnections = new ArrayList<>();

        extractConnections();
        getPathAsLatLong();
    }

    /**
     * Extracts lane connections from the intersection geometry and populates the laneConnections list.
     * Each connection links an ingress lane to a connecting lane, with associated signal group.
     */
    public void extractConnections() {
        List<GenericLane> lanes = this.intersectionGeometry.getLaneSet();
        OdePosition3D reference = toOdePosition3D(this.intersectionGeometry.getRefPoint());

        Map<Integer, GenericLane> laneLookup = new HashMap<>();
        for (GenericLane lane : lanes) {
            if (lane.getLaneID() == null) {
                logger.error("Lane ID is missing");
                continue;
            }
            laneLookup.put((int) lane.getLaneID().getValue(), lane);
        }

        for (GenericLane lane : lanes) {
            ConnectsToList connectsTo = lane.getConnectsTo();
            if (connectsTo != null) {
                for (Connection connection : connectsTo) {

                    int connectingLaneID = (int) connection.getConnectingLane().getLane().getValue();
                    int signalGroup = 0;
                    if (connection.getSignalGroup() != null) {
                        signalGroup = (int) connection.getSignalGroup().getValue();
                    }
                    if (!laneLookup.containsKey(connectingLaneID)) {
                        logger.error("Could not find connecting lane with ID: {}", connectingLaneID);
                        continue;
                    }
                    this.laneConnections.add(
                            new LaneConnection(reference, lane, laneLookup.get(connectingLaneID), signalGroup, 25));
                }
            }

        }
    }

    /** J2735 "unavailable" sentinel values for Position3D components. */
    private static final long LATITUDE_UNAVAILABLE = 900000001L;
    private static final long LONGITUDE_UNAVAILABLE = 1800000001L;
    private static final long ELEVATION_UNAVAILABLE = -4096L;

    /**
     * Converts a J2735 Position3D (lat/lon in 1/10 microdegrees, elevation in decimeters)
     * to an OdePosition3D (degrees and meters).  Unavailable or missing components become null.
     * Package-private for unit testing.
     *
     * @param pos the J2735 reference point
     * @return the equivalent OdePosition3D, or null if pos is null
     */
    static OdePosition3D toOdePosition3D(Position3D pos) {
        if (pos == null) {
            return null;
        }
        BigDecimal latitude = null;
        if (pos.getLat() != null && pos.getLat().getValue() != LATITUDE_UNAVAILABLE) {
            latitude = BigDecimal.valueOf(pos.getLat().getValue(), 7);
        }
        BigDecimal longitude = null;
        if (pos.getLong_() != null && pos.getLong_().getValue() != LONGITUDE_UNAVAILABLE) {
            longitude = BigDecimal.valueOf(pos.getLong_().getValue(), 7);
        }
        BigDecimal elevation = null;
        if (pos.getElevation() != null && pos.getElevation().getValue() != ELEVATION_UNAVAILABLE) {
            elevation = BigDecimal.valueOf(pos.getElevation().getValue(), 1);
        }
        return new OdePosition3D(latitude, longitude, elevation);
    }

    /**
     * Returns the lane connections as a Well-Known Text (WKT) string.
     * Each connection's ingress, connecting, and egress paths are included.
     *
     * @return WKT representation of all lane connections
     */
    public String getConnectionsAsWKT() {
        WKTWriter writer = new WKTWriter(2);
        String wtkOut = "wtk\n";
        writer.setFormatted(true);
        for (LaneConnection connection: this.laneConnections) {
            wtkOut += "\"" + writer.writeFormatted(connection.getIngressPath()) + "\"\n";
            wtkOut += "\"" + writer.writeFormatted(connection.getConnectingPath()) + "\"\n";
            wtkOut += "\"" + writer.writeFormatted(connection.getEgressPath()) + "\"\n";
        }
        return wtkOut;
    }

    /**
     * Prints the latitude/longitude CSV of the first connection's ingress path.
     * This is primarily for debugging or demonstration purposes.
     */
    public void getPathAsLatLong(){
        for(LaneConnection connection: this.laneConnections){
            connection.printLineStringLatLongAsCSV(connection.getIngressPath());
            break;
        }
    }

}
