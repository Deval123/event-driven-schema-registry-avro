package com.devalere.eventdriven.avro.producer;

import com.devalere.eventdriven.avro.config.KafkaConfig;
import com.devalere.eventdriven.avro.schema.OrderCreated;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * Producer Avro.
 * <p>
 * Publie des OrderCreated (génère depuis le .avsc).
 * Le KafkaAvroSerializer :
 * 1. Enregistre le schema au Registry (auto-register)
 * 2. Serialise en binaire compact (pas JSON !)
 * 3. Ajoute le schema ID dans les 5 premiers bytes du message
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class OrderEventProducer {

    private final KafkaTemplate<String, SpecificRecord> kafkaTemplate;

    /**
     * Publie un event V1 : orderId, customerId, totalAmount.
     * Les champs optionnels V2 (discountAmount, loyaltyPoints) prennent leur default.
     */
    public void publishV1(String orderId, String customerId, double totalAmount) {
        OrderCreated event = OrderCreated.newBuilder()
                .setOrderId(orderId)
                .setCustomerId(customerId)
                .setTotalAmount(totalAmount)
                // discountAmount = 0.0 (default)
                // loyaltyPoints = 0 (default)
                .build();

        kafkaTemplate.send(KafkaConfig.ORDER_TOPIC, orderId, event);
        log.info("[PRODUCER-V1] Event publie : orderId={}, customer={}, amount={}",
                orderId, customerId, totalAmount);
    }

    /**
     * Publie un event V2 : tous les champs, y compris discountAmount et loyaltyPoints.
     */
    public void publishV2(String orderId, String customerId, double totalAmount,
                          double discountAmount, int loyaltyPoints) {
        OrderCreated event = OrderCreated.newBuilder()
                .setOrderId(orderId)
                .setCustomerId(customerId)
                .setTotalAmount(totalAmount)
                .setDiscountAmount(discountAmount)
                .setLoyaltyPoints(loyaltyPoints)
                .build();

        kafkaTemplate.send(KafkaConfig.ORDER_TOPIC, orderId, event);
        log.info("[PRODUCER-V2] Event publie : orderId={}, customer={}, amount={}, discount={}, loyalty={}",
                orderId, customerId, totalAmount, discountAmount, loyaltyPoints);
    }
}
