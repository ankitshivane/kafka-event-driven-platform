package com.course.platform.listener;

import com.course.platform.model.UserRegisteredEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

import java.time.Duration;

@Service
public class NotificationService {
    int count=5;
    @KafkaListener(
            topics = "${app.topic.user-registered}",
            groupId = "notification-service-group1",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleUserRegistered(UserRegisteredEvent event,
                                     ConsumerRecord<String, UserRegisteredEvent> record,
                                     Acknowledgment ack,
                                     @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                                     @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                                     @Header(KafkaHeaders.OFFSET) long offset,
                                     @Header(name = "eventId", required = false) String eventIdHeader) {
        System.out.println("[Notification Service] Sending welcome email to: " + event.getEmail()+", name:"+event.getName()
        +", offset:"+offset+", partition:"+partition);
        // notification logic (email/sms/etc.)
        try {
            System.out.println("Consumed: " + event);

            // Business logic
            if(event.getName().equalsIgnoreCase("vector") && count<=5) {
                System.out.println("******************* error occurred *********************");
                count++;
                throw new RuntimeException("Simulated failure");
            }

            // Commit only after success
             ack.acknowledge();
        } catch (Exception e) {
            System.out.println("Processing failed: " + e.getMessage()+", count="+count);
            // Do not ack here → message will be reprocessed
            // You can also use nack (Spring Kafka 2.3+)
             ack.nack(Duration.ofSeconds(3));
        }
    }
}
