# Event-Driven Schema Registry + Avro avec Spring Kafka

> **Video 18** de la serie "Event-Driven en 5 min"
> Integration Confluent Schema Registry + Apache Avro pour valider et versionner les schemas d'events.

---

## Architecture

```
                        +-------------------+
                        |    REST API        |
                        |  /api/publish/v1   |
                        |  /api/publish/v2   |
                        |  /api/demo         |
                        +--------+----------+
                                 |
                        +--------v----------+
                        | OrderEventProducer |
                        | KafkaAvroSerializer|
                        +--------+----------+
                                 |
                    1. Enregistre le schema
                    2. Valide la compatibilite
                                 |
                        +--------v----------+
                        | Schema Registry    |
                        | http://localhost:   |
                        | 8081               |
                        +--------+----------+
                                 |
                    3. Serialise en Avro binaire
                    4. Ajoute schema ID (5 bytes)
                                 |
                        +--------v----------+
                        | order-created-avro |
                        | (Kafka Topic)      |
                        +-----+-------+-----+
                              |       |
                  +-----------+       +-----------+
                  v                               v
        +-------------------+           +-------------------+
        | OrderConsumerV1   |           | OrderConsumerV2   |
        | (v1-group)        |           | (v2-group)        |
        |                   |           |                   |
        | Lit: orderId,     |           | Lit: orderId,     |
        |   customerId,     |           |   customerId,     |
        |   totalAmount     |           |   totalAmount,    |
        |                   |           |   discountAmount, |
        | IGNORE champs V2  |           |   loyaltyPoints   |
        | = FORWARD compat  |           | DEFAULT pour V1   |
        +-------------------+           | = BACKWARD compat |
                                        +-------------------+
```

## Schemas Avro

### V1 : `OrderCreatedV1.avsc`

```json
{
  "type": "record",
  "name": "OrderCreated",
  "fields": [
    {"name": "orderId", "type": "string"},
    {"name": "customerId", "type": "string"},
    {"name": "totalAmount", "type": "double"}
  ]
}
```

### V2 : `OrderCreatedV2.avsc` (backward compatible)

```json
{
  "type": "record",
  "name": "OrderCreated",
  "fields": [
    {"name": "orderId", "type": "string"},
    {"name": "customerId", "type": "string"},
    {"name": "totalAmount", "type": "double"},
    {"name": "discountAmount", "type": "double", "default": 0.0},
    {"name": "loyaltyPoints", "type": "int", "default": 0}
  ]
}
```

## Lancer le projet

### 1. Demarrer Kafka + Schema Registry

```bash
docker-compose up -d
```

Verifier que le Schema Registry est up :

```bash
curl http://localhost:8081/subjects
# Reponse : []
```

### 2. Generer les classes Avro

```bash
./mvnw generate-sources
```

Les classes Java sont generees dans `target/generated-sources/avro/`.

### 3. Lancer l'application

```bash
./mvnw spring-boot:run
```

## Tester les endpoints

### Publier un event V1

```bash
curl -X POST "http://localhost:8080/api/publish/v1?orderId=ORD-001&customerId=CUST-Devalere&totalAmount=99.99"
```

### Publier un event V2

```bash
curl -X POST "http://localhost:8080/api/publish/v2?orderId=ORD-002&customerId=CUST-Alice&totalAmount=149.99&discountAmount=15.00&loyaltyPoints=150"
```

### Demo complete

```bash
curl -X POST http://localhost:8080/api/demo
```

### Resultats (apres 2-3 secondes)

```bash
curl http://localhost:8080/api/results | jq
```

### Explorer le Schema Registry

```bash
# Lister les subjects
curl http://localhost:8081/subjects

# Lister les versions du schema
curl http://localhost:8081/subjects/order-created-avro-value/versions

# Voir le schema V1
curl http://localhost:8081/subjects/order-created-avro-value/versions/1 | jq

# Voir le dernier schema
curl http://localhost:8081/subjects/order-created-avro-value/versions/latest | jq

# Verifier la compatibilite
curl http://localhost:8081/config/order-created-avro-value
```

### Tester un breaking change (sera REJETE par le Registry)

```bash
# Essayer de supprimer totalAmount : le Registry refuse
curl -X POST http://localhost:8081/compatibility/subjects/order-created-avro-value/versions/latest \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"schema": "{\"type\":\"record\",\"name\":\"OrderCreated\",\"namespace\":\"com.devalere.eventdriven.avro.schema\",\"fields\":[{\"name\":\"orderId\",\"type\":\"string\"},{\"name\":\"customerId\",\"type\":\"string\"}]}"}'
# Reponse : {"is_compatible": false}
```

## Logs attendus

### Producer V1

```
[PRODUCER-V1] Event publie : orderId=ORD-100, customer=Devalere, amount=99.99
```

### Producer V2

```
[PRODUCER-V2] Event publie : orderId=ORD-200, customer=Alice, amount=149.99, discount=15.00, loyalty=150
```

### Consumer V1 recoit un event V2 (FORWARD compatible)

```
[CONSUMER-V1] Event recu : orderId=ORD-200, customerId=CUST-Alice, totalAmount=149.99
[CONSUMER-V1] Je ne connais PAS discountAmount ni loyaltyPoints (FORWARD compatible)
```

### Consumer V2 recoit un event V1 (BACKWARD compatible)

```
[CONSUMER-V2] Event recu : orderId=ORD-100, customerId=CUST-Devalere, totalAmount=99.99, discount=0.0, loyalty=0
[CONSUMER-V2] Champs V2 a leur default -> c'est un ancien event V1 (BACKWARD compatible)
```

## Concepts demontres

1. **Avro .avsc** : schema type, compile en classes Java
2. **KafkaAvroSerializer** : serialise en binaire + enregistre au Registry
3. **KafkaAvroDeserializer** : deserialise avec `specific.avro.reader=true`
4. **Schema Registry** : valide la compatibilite automatiquement (BACKWARD par defaut)
5. **Forward compatibility** : V1 consumer ignore les champs V2
6. **Backward compatibility** : V2 consumer utilise les default values pour les events V1
7. **Breaking change bloque** : le Registry refuse les schemas incompatibles

## Avro vs JSON

| Critere | JSON | Avro |
|---------|------|------|
| Schema enforce | Non | Oui (Registry) |
| Taille message | Verbose | Compact (binaire) |
| Compatibilite | Manuelle | Automatique |
| Typage | Faible | Fort |
| Evolution | Libre (dangereuse) | Controlee |

## Stack technique

- Java 17
- Spring Boot 3.2.5
- Spring Kafka
- Apache Avro 1.11.3
- Confluent Schema Registry 7.6.0
- Kafka KRaft (sans Zookeeper)
- Docker Compose
