package com.course.platform;

import com.course.platform.model.UserRegisteredEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@Slf4j
public class EnrollmentService {


    @KafkaListener(topics = "${app.topic.user-registered}", groupId = "course-service-group",
            containerFactory = "kafkaListenerContainerFactory")
    @Transactional
    public void handleUserRegistered(UserRegisteredEvent event) {
        System.out.println("Enrolled user: " + event.getUserId() + " Name: " + event.getName());

    }
    }
