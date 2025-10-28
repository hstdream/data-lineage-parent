package org.isaac.lineage.neo4j.kafka.handler.hive;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import lombok.extern.slf4j.Slf4j;
import org.isaac.lineage.neo4j.annotation.SourceType;
import org.isaac.lineage.neo4j.domain.LineageMapping;
import org.isaac.lineage.neo4j.kafka.handler.BaseKafkaHandler;
import org.isaac.lineage.neo4j.kafka.handler.hive.event.HiveHookMessage;
import org.isaac.lineage.neo4j.utils.JsonUtil;
import org.springframework.stereotype.Component;
import org.springframework.util.CollectionUtils;


/**
 * <p>
 * 处理hive hook产生的血缘信息
 * </p>
 *
 * @author isaac 2020/9/15 15:03
 * @since 1.0.0
 */
@SourceType("HIVE-HOOK")
@Slf4j
@Component
public class HiveKafkaHandler implements BaseKafkaHandler {

    private final Map<HiveOperationEnum, HiveOperationHandler> handlerMapping;

    public HiveKafkaHandler(List<HiveOperationHandler> hiveOperationHandlers) {
        this.handlerMapping = hiveOperationHandlers.stream()
                .collect(Collectors.toMap(HiveOperationHandler::getOperation,
                        Function.identity(),
                        (existing, replacement) -> replacement,
                        () -> new EnumMap<>(HiveOperationEnum.class)));
    }

    @Override
    public LineageMapping handle(String record) {
        log.debug("handle HIVE-HOOK message......");
        HiveHookMessage hiveHookMessage = JsonUtil.toObj(record, HiveHookMessage.class);
        // 解析为 platform cluster schema table field process节点
        LineageMapping lineageMapping = new LineageMapping();
        handleNode(lineageMapping, hiveHookMessage);
        return lineageMapping;
    }

    /**
     * 将kafka消息解析为neo4j node
     *
     * @param lineageMapping  LineageMapping
     * @param hiveHookMessage HiveHookMessage
     */
    private void handleNode(LineageMapping lineageMapping, HiveHookMessage hiveHookMessage) {
        generateLineageNode(lineageMapping, hiveHookMessage);
    }

    private void generateLineageNode(LineageMapping lineageMapping, HiveHookMessage hiveHookMessage) {
        Map<String, Object> attributes = hiveHookMessage.getAttributes();
        // attributes为空，我们不需要记录血缘
        if (CollectionUtils.isEmpty(attributes)) {
            return;
        }
        HiveOperationEnum operationEnum;
        try {
            operationEnum = HiveOperationEnum.valueOf(hiveHookMessage.getOperationName().toUpperCase());
        } catch (IllegalArgumentException ex) {
            log.warn("Unsupported hive operation: {}", hiveHookMessage.getOperationName(), ex);
            return;
        }
        HiveOperationHandler operationHandler = handlerMapping.get(operationEnum);
        if (operationHandler == null) {
            log.warn("No handler registered for hive operation: {}", operationEnum);
            return;
        }
        operationHandler.handle(lineageMapping, hiveHookMessage, attributes);
    }

}
