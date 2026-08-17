package com.rikkei.hr.record;

import java.util.List;

/**
 * Java Record đóng vai trò là DTO trung gian thu nhận dữ liệu trích xuất từ LLM via BeanOutputConverter.
 */
public record CandidateExtraction(
    String fullName,
    String phone,
    String email,
    List<String> skills,
    Integer yearsExperience
) {}
