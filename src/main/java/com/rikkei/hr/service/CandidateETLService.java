package com.rikkei.hr.service;

import com.rikkei.hr.entity.Candidate;
import com.rikkei.hr.record.CandidateExtraction;
import com.rikkei.hr.repository.CandidateRepository;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.PromptTemplate;
import org.springframework.ai.converter.BeanOutputConverter;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;
import java.util.regex.Pattern;

@Service
public class CandidateETLService {

    private static final Pattern EMAIL_REGEX = Pattern.compile("^[A-Za-z0-9+_.-]+@(.+)$");

    private final ChatModel chatModel;
    private final CandidateRepository candidateRepository;

    public CandidateETLService(ChatModel chatModel, CandidateRepository candidateRepository) {
        this.chatModel = chatModel;
        this.candidateRepository = candidateRepository;
    }

    /**
     * Phương thức Orchestrator điều phối luồng ETL.
     * CHÚ Ý KIẾN TRÚC: Phương thức này KHÔNG đánh dấu @Transactional để tránh giữ DB Connection
     * trong suốt thời gian chờ LLM API phản hồi (có thể kéo dài 5 - 15 giây).
     *
     * @param rawResumeText Văn bản thô của CV ứng viên.
     * @return Candidate Thực thể Candidate đã lưu thành công vào CSDL.
     */
    public Candidate processResume(String rawResumeText) {
        // BƯỚC 1 (Extract & Transform): Gọi LLM trích xuất dữ liệu thô sang Java Record (NON-TRANSACTIONAL)
        CandidateExtraction extraction = extractAndTransform(rawResumeText);

        // BƯỚC 2 (Validation): Kiểm tra hợp lệ dữ liệu nghiệp vụ
        validateCandidateData(extraction);

        // BƯỚC 3 (Load): Lưu vào CSDL trong phạm vi Transaction ngắn gọn
        return saveCandidateToDatabase(extraction);
    }

    /**
     * Bước Transform: Gọi LLM qua ChatModel và BeanOutputConverter (Không mở Transaction DB).
     */
    public CandidateExtraction extractAndTransform(String rawResumeText) {
        BeanOutputConverter<CandidateExtraction> converter = new BeanOutputConverter<>(CandidateExtraction.class);

        String templateString = """
            [ROLE]
            You are a professional HR Resume Parser for Rikkei Academy. 
            Your job is to extract candidate details from raw unstructured CV text and return pure JSON.

            [INPUT DATA]
            CV Text:
            ---
            {resumeText}
            ---

            [STRICT CONSTRAINTS]
            1. Extract fullName, phone, email, skills (List of strings), and yearsExperience (Integer).
            2. If yearsExperience is not explicitly stated, estimate based on work history or set to 0.
            3. Return ONLY a single raw JSON object matching the format instructions.
            4. DO NOT wrap output in markdown code blocks (NO ```json or ```).
            5. DO NOT include any introductory or concluding text.

            [FORMAT INSTRUCTIONS]
            {formatInstructions}
            """;

        PromptTemplate promptTemplate = new PromptTemplate(templateString);
        var prompt = promptTemplate.create(Map.of(
            "resumeText", rawResumeText,
            "formatInstructions", converter.getFormatInstructions()
        ));

        String rawResponse = chatModel.call(prompt).getResult().getOutput().getContent();
        return converter.convert(rawResponse);
    }

    /**
     * Bước Validation: Kiểm tra 03 quy tắc nghiệp vụ dữ liệu.
     */
    public void validateCandidateData(CandidateExtraction extraction) {
        if (extraction == null) {
            throw new IllegalArgumentException("Dữ liệu trích xuất từ CV bị null.");
        }

        // 1. Kiểm tra Họ và tên không được để trống
        if (extraction.fullName() == null || extraction.fullName().isBlank()) {
            throw new IllegalArgumentException("Validation Failed: Họ và tên ứng viên không được để trống.");
        }

        // 2. Kiểm tra Email đúng định dạng Regex
        if (extraction.email() == null || !EMAIL_REGEX.matcher(extraction.email()).matches()) {
            throw new IllegalArgumentException("Validation Failed: Email ứng viên không hợp lệ (" + extraction.email() + ").");
        }

        // 3. Kiểm tra Số năm kinh nghiệm phải >= 0
        if (extraction.yearsExperience() == null || extraction.yearsExperience() < 0) {
            throw new IllegalArgumentException("Validation Failed: Số năm kinh nghiệm phải lớn hơn hoặc bằng 0.");
        }
    }

    /**
     * Bước Load: Lưu vào CSDL SQL qua Spring Data JPA (TRANSACTIONAL).
     * Chỉ chiếm giữ DB Connection trong vài millisecond khi thực thi SQL INSERT.
     */
    @Transactional
    public Candidate saveCandidateToDatabase(CandidateExtraction extraction) {
        // Kiểm tra xem candidate đã tồn tại theo email chưa
        Candidate candidate = candidateRepository.findByEmail(extraction.email())
                .orElseGet(Candidate::new);

        candidate.setFullName(extraction.fullName());
        candidate.setPhone(extraction.phone());
        candidate.setEmail(extraction.email());
        candidate.setSkills(extraction.skills());
        candidate.setYearsExperience(extraction.yearsExperience());

        return candidateRepository.save(candidate);
    }
}
