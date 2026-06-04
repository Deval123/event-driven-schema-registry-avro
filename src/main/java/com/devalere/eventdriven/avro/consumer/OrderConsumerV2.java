package com.devalere.eventdriven.avro.consumer;

import com.devalere.eventdriven.avro.config.KafkaConfig;
import com.devalere.eventdriven.avro.schema.OrderCreated;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Consumer V2 : lit TOUS les champs, y compris discountAmount et loyaltyPoints.
 * <p>
 * Quand il reçoit un event V1 (sans discountAmount ni loyaltyPoints),
 * Avro utilise les default values du schema V2 :
 * - discountAmount = 0.0
 * - loyaltyPoints = 0
 * <p>
 * C'est la compatibilité BACKWARD en action.
 */
@Component
@Slf4j
public class OrderConsumerV2 {

    private final List<Map<String, Object>> processedEvents = new ArrayList<>();

    @KafkaListener(
            topics = KafkaConfig.ORDER_TOPIC,
            groupId = "order-consumer-v2-group"
    )
    public void onEvent(OrderCreated event) {
        // V2 lit tous les champs
        String orderId = event.getOrderId();
        String customerId = event.getCustomerId();
        double totalAmount = event.getTotalAmount();
        double discountAmount = event.getDiscountAmount();
        int loyaltyPoints = event.getLoyaltyPoints();

        log.info("[CONSUMER-V2] Event recu : orderId={}, customerId={}, totalAmount={}, discount={}, loyalty={}",
                orderId, customerId, totalAmount, discountAmount, loyaltyPoints);

        if (discountAmount == 0.0 && loyaltyPoints == 0) {
            log.info("[CONSUMER-V2] Champs V2 a leur default -> c'est un ancien event V1 (BACKWARD compatible)");
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("consumer", "V2");
        result.put("orderId", orderId);
        result.put("customerId", customerId);
        result.put("totalAmount", totalAmount);
        result.put("discountAmount", discountAmount);
        result.put("loyaltyPoints", loyaltyPoints);
        processedEvents.add(result);
    }

    public List<Map<String, Object>> getProcessedEvents() {
        return processedEvents;
    }
}
