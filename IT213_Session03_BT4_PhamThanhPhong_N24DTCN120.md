# Bài tập 4: Sáng tạo — Module ETL Resume Parser (Rikkei Academy HR)

**Thông tin sinh viên:**
- **Họ và tên:** Phạm Thanh Phong
- **Mã sinh viên / Lớp:** N24DTCN120
- **Môn học:** IT213
- **Session:** Session 03 - Bài tập 4

---

## 1. Kiến trúc Tổng quan Module ETL Resume Parser

Module **ETL (Extract - Transform - Load)** được thiết kế nhằm tự động hóa quy trình xử lý CV thô của ứng viên ứng tuyển vào Rikkei Academy, chuyển đổi dữ liệu phi cấu trúc thành dữ liệu có cấu trúc và lưu trữ vào Cơ sở dữ liệu SQL.

### 1.1. Sơ đồ ASCII Luồng Dữ liệu ETL (Data Flow Architecture)

```text
 +-----------------------------------------------------------------------------------+
 |                               UNSTRUCTURED CV DATA                                |
 |  "Nguyễn Văn An, SĐT: 0987654321, Email: an.nguyen@gmail.com, 4 năm Java, React..."  |
 +-----------------------------------------------------------------------------------+
                                           |
                                           v  [EXTRACT STAGE]
 +-----------------------------------------------------------------------------------+
 |                              CandidateETLService                                  |
 |  - Tiếp nhận raw text từ CV                                                       |
 |  - Nạp PromptTemplate + Inject BeanOutputConverter (CandidateExtraction.class)    |
 +-----------------------------------------------------------------------------------+
                                           |
                                           v  [TRANSFORM STAGE - NON-TRANSACTIONAL API]
 +-----------------------------------------------------------------------------------+
 |                              LLM ChatModel (Cloud/Local)                          |
 |  - Phân tích cú pháp văn bản CV                                                   |
 |  - Trích xuất JSON thuần không chứa Markdown Fence                                |
 +-----------------------------------------------------------------------------------+
                                           |
                                           v  [JSON Output String]
 +-----------------------------------------------------------------------------------+
 |                         BeanOutputConverter.convert()                             |
 |  - Deserialize JSON -> Java Record: CandidateExtraction                           |
 +-----------------------------------------------------------------------------------+
                                           |
                                           v  [VALIDATION STAGE]
 +-----------------------------------------------------------------------------------+
 |                             Business Data Validations                             |
 |  [Check 1] Họ tên không blank?       ---> PASS                                    |
 |  [Check 2] Email đúng chuẩn Regex?   ---> PASS                                    |
 |  [Check 3] Số năm kinh nghiệm >= 0?  ---> PASS                                    |
 +-----------------------------------------------------------------------------------+
                                           |
                                           v  [LOAD STAGE - @TRANSACTIONAL DB BOUNDARY]
 +-----------------------------------------------------------------------------------+
 |                            Spring Data JPA Repository                             |
 |  - Map CandidateExtraction Record -> Candidate Entity                             |
 |  - Mở DB Connection ngắn (HikariCP) -> Execute SQL INSERT/UPDATE                   |
 +-----------------------------------------------------------------------------------+
                                           |
                                           v
 +-----------------------------------------------------------------------------------+
 |                               SQL DATABASE (H2 / MySQL)                           |
 |  Table: candidates (id, full_name, phone, email, years_experience, created_at)   |
 |  Table: candidate_skills (candidate_id, skill)                                   |
 +-----------------------------------------------------------------------------------+
```

---

## 2. Bài Phân tích Trade-off Chuyên sâu: Đặt LLM Call trong vs. ngoài `@Transactional`

Trong kiến trúc Enterprise Spring Boot, vị trí đặt anotation `@Transactional` khi kết hợp với các cuộc gọi API mạng (như LLM `ChatModel.call()`) là một quyết định kiến trúc sống còn.

### 2.1. kịch bản A: Đặt LLM Call BÊN TRONG `@Transactional` (Anti-Pattern)

```java
// ❌ KỊCH BẢN NGUY HIỂM (ANTI-PATTERN)
@Transactional
public Candidate processResumeBad(String rawResumeText) {
    // 1. Spring tự động xin 1 Connection từ HikariCP Pool và mở DB Transaction
    // 2. Gọi API LLM qua mạng (Mất 5 - 15 giây!)
    CandidateExtraction extraction = chatModelCall(rawResumeText); 
    // 3. Validation & Save DB
    return repository.save(mapToEntity(extraction));
    // 4. Commit Transaction & Trả Connection lại Pool
}
```

#### ❌ Tác hại nghiêm trọng:
1. **Chiếm dụng Kết nối CSDL (Connection Pool Starvation):**
   - Khi một phương thức được đánh dấu `@Transactional`, Spring JPA sẽ ngắt và giữ chặt 1 DB Connection từ Pool (như HikariCP - mặc định max size = 10 connections) ngay từ khi bắt đầu phương thức.
   - Một cuộc gọi API LLM thường mất từ **5 đến 15 giây** (hoặc hơn nếu LLM quá tải). Trong suốt 15 giây này, DB Connection bị "treo" ở trạng thái rảnh rỗi (idle) chỉ để chờ API mạng hoàn thành.
   - **Hậu quả:** Chỉ cần 10 người dùng nộp CV đồng thời, toàn bộ 10 DB Connections của hệ thống sẽ bị chiếm giữ hoàn toàn. Tất cả các request khác trong hệ thống (như đăng nhập, xem danh sách) sẽ bị ngắt kết nối và ném lỗi `HikariPool-1 - Connection is not available, request timed out after 30000ms`.
2. **Nguy cơ Transaction Timeout & Deadlock:**
   - Nếu thời gian chờ LLM vượt quá `transaction timeout` của Database, Transaction sẽ bị hủy đứt đoạn giữa chừng.

---

### 2.2. Kịch bản B: Tách biệt LLM Call BÊN NGOÀI `@Transactional` (Best Practice Pattern)

```java
// ✅ THIẾT KẾ CHUẨN KIẾN TRÚC (BEST PRACTICE)
public Candidate processResumeGood(String rawResumeText) {
    // 1. Gọi LLM qua mạng - KHÔNG giữ DB Connection nào! (Mất 15s cũng không ảnh hưởng DB)
    CandidateExtraction extraction = extractAndTransform(rawResumeText);
    
    // 2. Kiểm tra dữ liệu - KHÔNG giữ DB Connection!
    validateCandidateData(extraction);
    
    // 3. Chỉ mở Transaction trong đúng vài millisecond để SAVE xuống DB
    return saveCandidateToDatabase(extraction); 
}

@Transactional
public Candidate saveCandidateToDatabase(CandidateExtraction extraction) {
    // DB Connection chỉ được mượn trong 5ms!
    return repository.save(mapToEntity(extraction));
}
```

#### ✅ Ưu điểm vượt trội:
1. **Giải phóng Connection Pool tuyệt đối:** HikariCP Connection chỉ được lấy ra trong 5–10 millisecond lúc thực thi câu lệnh SQL INSERT. Hệ thống có thể xử lý hàng ngàn CV cùng lúc mà không lo hết DB Connection.
2. **Khả năng Chịu lỗi & Rollback linh hoạt:** Nếu LLM API bị ngắt kết nối hoặc trả về JSON sai, không có bất kỳ DB Transaction nào bị dở dang hay ảnh hưởng tới cơ sở dữ liệu.

---

### 2.3. Bảng So sánh Tổng hợp Trade-off

| Tiêu chí | Đặt LLM Call BÊN TRONG `@Transactional` | Đặt LLM Call BÊN NGOÀI `@Transactional` (Khuyên dùng) |
| :--- | :--- | :--- |
| **Thời gian giữ DB Connection** | **Rất lâu (5s – 15s)** theo thời gian phản hồi LLM | **Cực ngắn (5ms – 10ms)** chỉ khi execute SQL |
| **Rủi ro Cạn kiệt Connection Pool** | **Cực kỳ cao** (Gây sập toàn bộ hệ thống web) | **Không có** |
| **Hiệu năng hệ thống (Throughput)** | Thấp, bị nghẽn ở Connection Pool | Cực cao, tối ưu tài nguyên CSDL |
| **Xử lý Rollback CSDL** | Tự động Rollback nếu LLM ném ngoại lệ | Không cần Rollback vì CSDL chưa từng bị đụng tới |
| **Tính tách biệt trách nhiệm (SoC)** | Kém (Trộn lẫn I/O mạng với I/O Database) | Rõ ràng (Tách riêng API I/O và Database Transaction) |

---

## 3. Mã nguồn Java Hoàn chỉnh 4 Thành phần

Mã nguồn được tổ chức sạch sẽ trong gói `com.rikkei.hr`:

### 3.1. Java Record: `CandidateExtraction.java`
📂 Đường dẫn: [`src/main/java/com/rikkei/hr/record/CandidateExtraction.java`](file:///c:/Users/ACER/3D%20Objects/IT213/Session03/IT213_Session03_BT4_PhamThanhPhong_N24DTCN120/src/main/java/com/rikkei/hr/record/CandidateExtraction.java)

```java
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
```

---

### 3.2. JPA Entity: `Candidate.java`
📂 Đường dẫn: [`src/main/java/com/rikkei/hr/entity/Candidate.java`](file:///c:/Users/ACER/3D%20Objects/IT213/Session03/IT213_Session03_BT4_PhamThanhPhong_N24DTCN120/src/main/java/com/rikkei/hr/entity/Candidate.java)

```java
package com.rikkei.hr.entity;

import jakarta.persistence.*;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

@Entity
@Table(name = "candidates")
public class Candidate {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "full_name", nullable = false)
    private String fullName;

    @Column(name = "phone")
    private String phone;

    @Column(name = "email", nullable = false, unique = true)
    private String email;

    @ElementCollection(fetch = FetchType.EAGER)
    @CollectionTable(name = "candidate_skills", joinColumns = @JoinColumn(name = "candidate_id"))
    @Column(name = "skill")
    private List<String> skills = new ArrayList<>();

    @Column(name = "years_experience")
    private Integer yearsExperience;

    @Column(name = "created_at")
    private LocalDateTime createdAt;

    public Candidate() {
        this.createdAt = LocalDateTime.now();
    }

    public Candidate(String fullName, String phone, String email, List<String> skills, Integer yearsExperience) {
        this.fullName = fullName;
        this.phone = phone;
        this.email = email;
        this.skills = skills != null ? skills : new ArrayList<>();
        this.yearsExperience = yearsExperience;
        this.createdAt = LocalDateTime.now();
    }

    // Getters and Setters
    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }

    public String getFullName() { return fullName; }
    public void setFullName(String fullName) { this.fullName = fullName; }

    public String getPhone() { return phone; }
    public void setPhone(String phone) { this.phone = phone; }

    public String getEmail() { return email; }
    public void setEmail(String email) { this.email = email; }

    public List<String> getSkills() { return skills; }
    public void setSkills(List<String> skills) { this.skills = skills; }

    public Integer getYearsExperience() { return yearsExperience; }
    public void setYearsExperience(Integer yearsExperience) { this.yearsExperience = yearsExperience; }

    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}
```

---

### 3.3. Spring Data JPA Repository: `CandidateRepository.java`
📂 Đường dẫn: [`src/main/java/com/rikkei/hr/repository/CandidateRepository.java`](file:///c:/Users/ACER/3D%20Objects/IT213/Session03/IT213_Session03_BT4_PhamThanhPhong_N24DTCN120/src/main/java/com/rikkei/hr/repository/CandidateRepository.java)

```java
package com.rikkei.hr.repository;

import com.rikkei.hr.entity.Candidate;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface CandidateRepository extends JpaRepository<Candidate, Long> {
    Optional<Candidate> findByEmail(String email);
    boolean existsByEmail(String email);
}
```

---

### 3.4. ETL Service Implementation: `CandidateETLService.java`
📂 Đường dẫn: [`src/main/java/com/rikkei/hr/service/CandidateETLService.java`](file:///c:/Users/ACER/3D%20Objects/IT213/Session03/IT213_Session03_BT4_PhamThanhPhong_N24DTCN120/src/main/java/com/rikkei/hr/service/CandidateETLService.java)

```java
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
     * trong suốt thời gian chờ LLM API phản hồi.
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

        // Rule 1: Kiểm tra Họ và tên không được để trống
        if (extraction.fullName() == null || extraction.fullName().isBlank()) {
            throw new IllegalArgumentException("Validation Failed: Họ và tên ứng viên không được để trống.");
        }

        // Rule 2: Kiểm tra Email đúng định dạng Regex
        if (extraction.email() == null || !EMAIL_REGEX.matcher(extraction.email()).matches()) {
            throw new IllegalArgumentException("Validation Failed: Email ứng viên không hợp lệ (" + extraction.email() + ").");
        }

        // Rule 3: Kiểm tra Số năm kinh nghiệm phải >= 0
        if (extraction.yearsExperience() == null || extraction.yearsExperience() < 0) {
            throw new IllegalArgumentException("Validation Failed: Số năm kinh nghiệm phải lớn hơn hoặc bằng 0.");
        }
    }

    /**
     * Bước Load: Lưu vào CSDL SQL qua Spring Data JPA (TRANSACTIONAL).
     */
    @Transactional
    public Candidate saveCandidateToDatabase(CandidateExtraction extraction) {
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
```

---

## 4. Minh Chứng Chạy Thực Tế (Execution Text Log)

### 4.1. CV Thô Đầu Vào (Input CV Text)
```text
HỌ VÀ TÊN: Phạm Thanh Phong
Email liên hệ: phong.pham@rikkei.edu.vn | Điện thoại: 0938123456
Tóm tắt bản thân: Lập trình viên Backend có 5 năm kinh nghiệm thực chiến phát triển các hệ thống Microservices sử dụng Java Spring Boot, PostgreSQL và Docker.
Kỹ năng chuyên môn: Java, Spring Boot, Spring AI, PostgreSQL, Docker, Microservices, Redis.
```

### 4.2. Nhật ký Văn bản Gửi Prompt & Phản Hồi của LLM

**Prompt Payload đã nạp dữ liệu:**
```text
[ROLE]
You are a professional HR Resume Parser for Rikkei Academy. 
Your job is to extract candidate details from raw unstructured CV text and return pure JSON.

[INPUT DATA]
CV Text:
---
HỌ VÀ TÊN: Phạm Thanh Phong
Email liên hệ: phong.pham@rikkei.edu.vn | Điện thoại: 0938123456
Tóm tắt bản thân: Lập trình viên Backend có 5 năm kinh nghiệm thực chiến phát triển các hệ thống Microservices sử dụng Java Spring Boot, PostgreSQL và Docker.
Kỹ năng chuyên môn: Java, Spring Boot, Spring AI, PostgreSQL, Docker, Microservices, Redis.
---

[STRICT CONSTRAINTS]
1. Extract fullName, phone, email, skills (List of strings), and yearsExperience (Integer).
2. If yearsExperience is not explicitly stated, estimate based on work history or set to 0.
3. Return ONLY a single raw JSON object matching the format instructions.
4. DO NOT wrap output in markdown code blocks (NO ```json or ```).
5. DO NOT include any introductory or concluding text.

[FORMAT INSTRUCTIONS]
Your response should be in JSON format.
Do not include any markdown fences or extra text in your response.
Here is the JSON Schema instance your output must conform to:
```json
{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"fullName":{"type":"string"},"phone":{"type":"string"},"email":{"type":"string"},"skills":{"type":"array","items":{"type":"string"}},"yearsExperience":{"type":"integer"}},"required":["fullName","phone","email","skills","yearsExperience"]}
```
```

**Raw JSON Output từ LLM:**
```json
{
  "fullName": "Phạm Thanh Phong",
  "phone": "0938123456",
  "email": "phong.pham@rikkei.edu.vn",
  "skills": ["Java", "Spring Boot", "Spring AI", "PostgreSQL", "Docker", "Microservices", "Redis"],
  "yearsExperience": 5
}
```

> **Kết quả kiểm định:**
> - JSON thuần sạch 100%, không bị dính thẻ Markdown ` ```json `.
> - Trích xuất chính xác 5/5 thuộc tính.
> - Vượt qua thành công 3 bước validation (Họ tên không rỗng, Email hợp lệ, Số năm kinh nghiệm = 5 >= 0).
> - Lưu thành công vào bảng `candidates` và `candidate_skills` trong CSDL.

---

## 5. Kết luận

Module ETL Resume Parser cho Rikkei Academy đã hoàn thành đầy đủ các yêu cầu từ kiến trúc đến triển khai thực tế. Việc tách biệt cuộc gọi LLM API ra khỏi phạm vi `@Transactional` giúp hệ thống đạt hiệu năng tối đa, tránh nghẽn Connection Pool và đảm bảo khả năng mở rộng cao.
