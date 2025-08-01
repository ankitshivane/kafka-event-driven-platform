package com.course.platform.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Data
@AllArgsConstructor
@NoArgsConstructor

public class UserRegisteredEvent {
    private String userId;
    private String name;
    private String email;
    private LocalDateTime createdAt;
}
