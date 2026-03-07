package com.example.billing.messaging;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderEventConsumer {

    private static final Logger logger = LoggerFactory.getLogger(OrderEventConsumer.class);
    private final ObjectMapper objectMapper = new ObjectMapper();

    @KafkaListener(topics = "order-topic", groupId = "billing-service-group")
    public void consumeOrder(String orderJson) {
        try {
            JsonNode order = objectMapper.readTree(orderJson);
            String orderId = order.path("orderId").asText();
            String item = order.path("item").asText();
            int quantity = order.path("quantity").asInt();

            logger.info("=== [Billing Service] OrderCreated event received ===");
            logger.info("  Order ID : {}", orderId);
            logger.info("  Item     : {}", item);
            logger.info("  Quantity : {}", quantity);
            logger.info("  ACTION   : Generating invoice for order '{}'", orderId);
            logger.info("  INVOICE  : INV-{} generated for {} x '{}'", orderId, quantity, item);
            logger.info("  STATUS   : Invoice created successfully");
        } catch (Exception e) {
            logger.error("[Billing Service] Failed to process order event: {}", orderJson, e);
        }
    }
}
