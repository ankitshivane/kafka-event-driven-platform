package com.course.platform.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class KafkaTopicsConfig {
    @Value("${app.topic.orders}")
    private String ordersTopic;

    @Value("${app.topic.orders-dlt}")
    private String dltTopic;

    /**
     * ensures orders and orders.DLT topics exist (requires Kafka broker accessible
     * and ACLs allowing topic creation).
     * we no need to create the topic explicitly with commands.
     * @return
     */
    @Bean
    public NewTopic ordersTopic() {
        // 1 partition for simplicity; in prod, choose partitions & replication appropriately
        return new NewTopic(ordersTopic, 1, (short)1);
        /*
        current setting for both topic
        number of partition -> 1
        replication factor -> 1
         */
    }

    @Bean
    public NewTopic ordersDltTopic() {
        return new NewTopic(dltTopic, 1, (short)1);
    }
}
