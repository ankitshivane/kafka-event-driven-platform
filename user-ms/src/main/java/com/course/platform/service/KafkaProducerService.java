package com.course.platform.service;

import com.course.platform.model.Order;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class KafkaProducerService {
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String ordersTopic;

    public KafkaProducerService(KafkaTemplate<String, Object> kafkaTemplate,
                                @Value("${app.topic.orders}") String ordersTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.ordersTopic = ordersTopic;
    }

    /**
     * uses KafkaTemplate to publish Order objects to orders topic. Keys are orderId.
     * @param order
     */
    @Transactional
    public void sendOrder(Order order) {
        // send asynchronously
        kafkaTemplate.send(ordersTopic, order.getOrderId(), order);
    }
}
