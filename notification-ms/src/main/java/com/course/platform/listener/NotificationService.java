package com.course.platform.listener;

import com.course.platform.model.UserRegisteredEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class NotificationService {
    @KafkaListener(
            topics = "${app.topic.user-registered}",
            groupId = "notification-service-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleUserRegistered(UserRegisteredEvent event) {
        System.out.println("[Notification Service] Sending welcome email to: " + event.getEmail());
        // notification logic (email/sms/etc.)
    }
}
