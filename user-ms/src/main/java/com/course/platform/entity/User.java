package com.course.platform.entity;

import lombok.Data;

import java.time.LocalDateTime;
import java.util.UUID;

@Data
public class User {

    private String id;

    private String name;
    private String email;
    private LocalDateTime createdAt;

    public User() {
        this.id = UUID.randomUUID().toString();
        this.createdAt = LocalDateTime.now();
    }

}
