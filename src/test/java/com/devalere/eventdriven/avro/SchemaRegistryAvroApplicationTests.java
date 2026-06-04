package com.devalere.eventdriven.avro;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

/**
 * Test de base : vérifie que le contexte Spring Boot démarre.
 * <p>
 * Note : les tests d'intégration complets nécessitent un Schema Registry
 * embarque (Testcontainers recommande) ou un mock.
 * Pour la demo video, on teste via les endpoints REST + docker-compose.
 */
@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=localhost:19092",
        "spring.kafka.properties.schema.registry.url=mock://test-registry",
        "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration"
})
class SchemaRegistryAvroApplicationTests {

    @Test
    void contextLoads() {
        // Vérifie que l'application démarre sans erreurs
    }
}
