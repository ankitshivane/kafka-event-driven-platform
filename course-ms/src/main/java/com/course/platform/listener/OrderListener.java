package com.course.platform.listener;

import com.course.platform.model.Order;
import org.springframework.stereotype.Component;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderListener {

    /**
     * listens to orders topic and throws a RuntimeException when item equals "fail" to demonstrate retry and DLQ.
     * @param order
     */
    @KafkaListener(topics = "${app.topic.orders}", groupId = "order-service-group", containerFactory = "kafkaListenerContainerFactory")
    public void listen(Order order) {
        System.out.println("Received order: " + order.getOrderId() + " item:" + order.getItem());

        // Simulate error for testing: if item equals "fail" then throw exception
        if ("fail".equalsIgnoreCase(order.getItem())) {
            System.out.println("Simulating processing failure for order " + order.getOrderId());
            throw new RuntimeException("Processing failed for order: " + order.getOrderId());
        }

        // Normal processing path:
        System.out.println("Processed order " + order.getOrderId());
    }
}
