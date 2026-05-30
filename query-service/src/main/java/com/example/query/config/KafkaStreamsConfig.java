package com.example.query.config;

import org.springframework.context.annotation.Configuration;

/**
 * Kafka Streams configuration for the Query Service.
 *
 * Core settings are externalized to application.yml:
 *  - spring.kafka.streams.application-id: ${KAFKA_STREAMS_APP_ID}
 *  - spring.kafka.streams.properties.processing.guarantee: exactly_once_v2
 *  - spring.kafka.bootstrap-servers: ${SPRING_KAFKA_BOOTSTRAP_SERVERS}
 *
 * Topic configuration is injected via @Value in TopologyBuilder.
 * State store names are defined as constants in TopologyBuilder.
 */
@Configuration
public class KafkaStreamsConfig {
    // Configuration is driven by application.yml and environment variables.
    // No runtime beans are required here beyond what Spring Boot auto-configures.
}
