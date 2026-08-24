package io.rinfra.registry.sdk;

import java.util.List;
import java.util.Map;

public record NodeInfo(
        String id,
        List<Endpoint> endpoints,
        Map<String, String> metadata,
        String status
) {
    /** The only node status considered healthy for discovery. */
    public static final String STATUS_ONLINE = "Online";

    /**
     * Backward-compatible constructor for callers written before the status
     * component existed. The node is assumed to be Online.
     */
    public NodeInfo(String id, List<Endpoint> endpoints, Map<String, String> metadata) {
        this(id, endpoints, metadata, STATUS_ONLINE);
    }

    /**
     * Reports whether this node is eligible for discovery. Only Online is
     * healthy. Comparison is case-insensitive, and a null or blank status is
     * treated as Online for compatibility with main nodes that do not report
     * the field yet.
     */
    public boolean isHealthy() {
        if (status == null || status.isBlank()) {
            return true;
        }
        return status.trim().equalsIgnoreCase(STATUS_ONLINE);
    }
}