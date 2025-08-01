package com.course.platform.service;

import com.course.platform.model.UserRequestDTO;
import com.course.platform.model.UserResponseDTO;

import java.util.List;

public interface UserService {
    UserResponseDTO registerUser(UserRequestDTO dto);
}
