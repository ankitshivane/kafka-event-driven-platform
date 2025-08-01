package com.course.platform.service;

import com.course.platform.entity.User;
import com.course.platform.model.UserRegisteredEvent;
import com.course.platform.model.UserRequestDTO;
import com.course.platform.model.UserResponseDTO;
import com.course.platform.utils.UserMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
public class UserServiceImpl implements UserService{
    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.topic.user-registered}")
    String topic;

    @Transactional("kafkaTransactionManager")
    public UserResponseDTO registerUser(UserRequestDTO dto) {
        User saved = UserMapper.toEntity(dto);
//        User saved = userRepository.save(user);

        // build event
        UserRegisteredEvent event = new UserRegisteredEvent();
        event.setUserId(saved.getId());
        event.setName(saved.getName());
        event.setEmail(saved.getEmail());
        event.setCreatedAt(saved.getCreatedAt());

        kafkaTemplate.send(topic, saved.getId(), event);

        return UserMapper.toDTO(saved);
    }
}
