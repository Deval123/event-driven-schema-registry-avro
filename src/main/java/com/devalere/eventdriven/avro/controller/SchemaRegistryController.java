package com.devalere.eventdriven.avro.controller;

import com.devalere.eventdriven.avro.consumer.OrderConsumerV1;
import com.devalere.eventdriven.avro.consumer.OrderConsumerV2;
import com.devalere.eventdriven.avro.producer.OrderEventProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
@Slf4j
public class SchemaRegistryController {

    private final OrderEventProducer producer;
    private final OrderConsumerV1 consumerV1;
    private final OrderConsumerV2 consumerV2;

    // =============================================
    //  PUBLIER DES EVENTS
    // =============================================

    /**
     * Publie un event V1 (3 champs de base).
     */
    @PostMapping("/publish/v1")
    public ResponseEntity<Map<String, String>> publishV1(
            @RequestParam(defaultValue = "ORD-001") String orderId,
            @RequestParam(defaultValue = "CUST-Devalere") String customerId,
            @RequestParam(defaultValue = "99.99") double totalAmount) {

        producer.publishV1(orderId, customerId, totalAmount);

        Map<String, String> result = new LinkedHashMap<>();
        result.put("schema", "V1 (Avro)");
        result.put("fields", "orderId, customerId, totalAmount");
        result.put("serialization", "Avro binaire via KafkaAvroSerializer");
        result.put("registry", "Schema enregistre automatiquement");
        result.put("status", "Publie sur Kafka");
        return ResponseEntity.ok(result);
    }

    /**
     * Publie un event V2 (5 champs, avec discountAmount et loyaltyPoints).
     */
    @PostMapping("/publish/v2")
    public ResponseEntity<Map<String, String>> publishV2(
            @RequestParam(defaultValue = "ORD-002") String orderId,
            @RequestParam(defaultValue = "CUST-Alice") String customerId,
            @RequestParam(defaultValue = "149.99") double totalAmount,
            @RequestParam(defaultValue = "15.00") double discountAmount,
            @RequestParam(defaultValue = "150") int loyaltyPoints) {

        producer.publishV2(orderId, customerId, totalAmount, discountAmount, loyaltyPoints);

        Map<String, String> result = new LinkedHashMap<>();
        result.put("schema", "V2 (Avro)");
        result.put("fields", "orderId, customerId, totalAmount, discountAmount, loyaltyPoints");
        result.put("compatibility", "Backward compatible (champs optionnels + default)");
        result.put("status", "Publie sur Kafka");
        return ResponseEntity.ok(result);
    }

    // =============================================
    //  DEMO COMPLETE
    // =============================================

    /**
     * Demo : publie 1 event V1 + 1 event V2.
     * Les deux consumers (V1 et V2) recoivent les deux events.
     */
    @PostMapping("/demo")
    public ResponseEntity<Map<String, String>> demo() {
        log.info("=== DEMO SCHEMA REGISTRY + AVRO ===");

        producer.publishV1("ORD-100", "CUST-Devalere", 99.99);
        producer.publishV2("ORD-200", "CUST-Alice", 149.99, 15.00, 150);

        Map<String, String> result = new LinkedHashMap<>();
        result.put("event_1", "V1 : orderId=ORD-100, customer=Devalere, amount=99.99");
        result.put("event_2", "V2 : orderId=ORD-200, customer=Alice, amount=149.99, discount=15.00, loyalty=150");
        result.put("consumer_v1", "Lit les 2 events, ignore discountAmount et loyaltyPoints (FORWARD)");
        result.put("consumer_v2", "Lit les 2 events, utilise default=0 pour le V1 (BACKWARD)");
        result.put("avro", "Serialisation binaire compacte, schema valide par Registry");
        result.put("message", "GET /api/results apres 2-3 secondes");
        return ResponseEntity.ok(result);
    }

    // =============================================
    //  RESULTATS
    // =============================================

    @GetMapping("/results")
    public ResponseEntity<Map<String, Object>> results() {
        Map<String, Object> results = new LinkedHashMap<>();
        results.put("consumer_v1_events", consumerV1.getProcessedEvents());
        results.put("consumer_v2_events", consumerV2.getProcessedEvents());
        results.put("explication", "V1 ignore les champs V2 (forward). V2 utilise defaults pour les events V1 (backward).");
        return ResponseEntity.ok(results);
    }

    @GetMapping("/results/v1")
    public ResponseEntity<?> resultsV1() {
        return ResponseEntity.ok(consumerV1.getProcessedEvents());
    }

    @GetMapping("/results/v2")
    public ResponseEntity<?> resultsV2() {
        return ResponseEntity.ok(consumerV2.getProcessedEvents());
    }

    // =============================================
    //  INFO SCHEMA REGISTRY
    // =============================================

    /**
     * Info sur le Schema Registry (pour la demo en video).
     */
    @GetMapping("/schema-info")
    public ResponseEntity<Map<String, String>> schemaInfo() {
        Map<String, String> info = new LinkedHashMap<>();
        info.put("registry_url", "http://localhost:8081");
        info.put("subject", "order-created-avro-value");
        info.put("list_subjects", "curl http://localhost:8081/subjects");
        info.put("list_versions", "curl http://localhost:8081/subjects/order-created-avro-value/versions");
        info.put("get_schema_v1", "curl http://localhost:8081/subjects/order-created-avro-value/versions/1");
        info.put("get_latest", "curl http://localhost:8081/subjects/order-created-avro-value/versions/latest");
        info.put("compatibility", "curl http://localhost:8081/config/order-created-avro-value");
        return ResponseEntity.ok(info);
    }
}
