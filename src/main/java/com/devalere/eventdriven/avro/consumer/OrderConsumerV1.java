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
 * Consumer V1 : ne lit que orderId, customerId, totalAmount.
 * <p>
 * Quand il reçoit un event V2 (avec discountAmount et loyaltyPoints),
 * Avro gère la deserialisation grace à la compatibilite forward :
 * les champs inconnus sont simplement ignoré.
 * <p>
 * C'est la MAGIE d'Avro + Schema Registry.
 */
@Component
@Slf4j
public class OrderConsumerV1 {

    private final List<Map<String, Object>> processedEvents = new ArrayList<>();

    @KafkaListener(
            topics = KafkaConfig.ORDER_TOPIC,
            groupId = "order-consumer-v1-group"
    )
    public void onEvent(OrderCreated event) {
        // V1 ne lit que les 3 champs de base
        String orderId = event.getOrderId();
        String customerId = event.getCustomerId();
        double totalAmount = event.getTotalAmount();

        log.info("[CONSUMER-V1] Event recu : orderId={}, customerId={}, totalAmount={}",
                orderId, customerId, totalAmount);
        log.info("[CONSUMER-V1] Je ne connais PAS discountAmount ni loyaltyPoints (FORWARD compatible)");

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("consumer", "V1");
        result.put("orderId", orderId);
        result.put("customerId", customerId);
        result.put("totalAmount", totalAmount);
        result.put("note", "Champs V2 ignores (forward compatible)");
        processedEvents.add(result);
    }

    public List<Map<String, Object>> getProcessedEvents() {
        return processedEvents;
    }
}
