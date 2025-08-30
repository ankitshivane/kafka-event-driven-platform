package com.course.platform.controller;

import com.course.platform.model.Order;
import com.course.platform.service.KafkaProducerService;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api")
public class ProducerController {
    private final KafkaProducerService producer;

    public ProducerController(KafkaProducerService producer) {
        this.producer = producer;
    }

    /**
     * simple REST endpoint to publish orders.
     * @param order
     * @return
     */
    @PostMapping("/publish")
    public String publish(@RequestBody Order order) {
        producer.sendOrder(order);
        return "published";
    }
}
