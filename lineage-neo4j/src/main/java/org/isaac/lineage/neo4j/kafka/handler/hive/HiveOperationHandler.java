package org.isaac.lineage.neo4j.kafka.handler.hive;

import java.util.Map;

import org.isaac.lineage.neo4j.domain.LineageMapping;
import org.isaac.lineage.neo4j.kafka.handler.hive.event.HiveHookMessage;

/**
 * <p>
 * Abstraction for handling a hive lineage event.
 * </p>
 *
 * @author isaac
 * @since 1.0.0
 */
public interface HiveOperationHandler {

    /**
     * @return supported operation type
     */
    HiveOperationEnum getOperation();

    /**
     * Handle hive hook message attributes and populate lineage mapping.
     *
     * @param lineageMapping  lineage mapping container
     * @param hiveHookMessage hive hook message
     * @param attributes      hook attributes
     */
    void handle(LineageMapping lineageMapping, HiveHookMessage hiveHookMessage, Map<String, Object> attributes);
}
