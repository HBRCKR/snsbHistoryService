package com.hbrc.snsbhistory.relay

import java.time.OffsetDateTime
import java.time.ZoneId
import java.time.format.DateTimeFormatter

/**
 * 이력 종류. 이름은 snsb3_api 의 HistoryType 과 같아야 한다(history_outbox.history_type 값).
 * @param typeName S3 경로 첫 칸·줄의 history_type
 * @param historyTable 예전 이력 테이블 — 백필(테이블 → S3) 대상. 직원·검사 이력은 예전 테이블이 없다(빈 값)
 */
enum class HistoryTarget(val typeName: String, val historyTable: String) {
    TEST_SUB("test_sub", "test_sub_history"),
    EXAMINEE("examinee", "examinee_history"),
    STAFF("staff", ""),
    /** 검사(회차) 이력 — snsb3_api 가 지금은 삭제(수검자·회차 삭제)에서만 남긴다. 예전 테이블이 없어 S3 에만 쓴다 */
    TEST("test", ""),
    ;

    /** 예전 이력 테이블이 있나 — 백필은 있는 종류만 */
    val hasHistoryTable: Boolean get() = historyTable.isNotEmpty()
}

/**
 * S3 에 올리지 않는 수검자 연락처 칸 — S3 이력은 개인정보 파기 작업(snsb3_api PersonalDataPurgeJob)이 지우지 못한다.
 * 비고([NOTE])는 자유 입력이라 연락처가 섞일 수 있어 같이 뺀다. 이름·생년월일·진단은 남긴다.
 * @param column 스냅샷 칸 이름
 * @param metaKey 회차 meta(수검자 스냅샷) 안의 키 이름
 */
enum class ExamineeContactField(val column: String, val metaKey: String) {
    PHONE("phone", "phone"),
    ADDRESS("address", "address"),
    GUARDIAN_NAME("guardian_name", "guardianName"),
    GUARDIAN_PHONE("guardian_phone", "guardianPhone"),
    GUARDIAN_ADDRESS("guardian_address", "guardianAddress"),
    NOTE("note", "note"),
}

/** 스냅샷에 수검자 연락처가 있는 종류 — 직원 이력의 연락처는 여기서 빼지 않는다 */
val EXAMINEE_CONTACT_TARGETS: Set<HistoryTarget> = setOf(HistoryTarget.EXAMINEE, HistoryTarget.TEST)

/**
 * [snapshot](jsonb 객체를 내는 SQL 식)에서 [ExamineeContactField] 를 뺀 SQL 식 — 회차 meta 안의 같은 값도 뺀다.
 * 값을 DB 에서 빼므로 이 서비스의 메모리·로그에도 연락처가 올라오지 않는다
 */
fun withoutExamineeContact(snapshot: String): String {
    val columns = ExamineeContactField.entries.joinToString(", ") { "'${it.column}'" }
    val metaKeys = ExamineeContactField.entries.joinToString(", ") { "'${it.metaKey}'" }
    return """
        (($snapshot) - ARRAY[$columns]
          || CASE WHEN jsonb_typeof(($snapshot) -> 'meta') = 'object'
                  THEN jsonb_build_object('meta', (($snapshot) -> 'meta') - ARRAY[$metaKeys])
                  ELSE '{}'::jsonb END)
    """.trimIndent()
}

/** S3 한 줄 형식 버전(docs/history-outbox-s3-plan.md 4절) */
const val SCHEMA_VERSION = 1

/** 이력 시각·S3 경로(dt/hour)의 기준 — 한국 시간. DB 연결 시간대도 이것으로 맞춘다(application.yml connection-init-sql) */
val HISTORY_ZONE: ZoneId = ZoneId.of("Asia/Seoul")

private val DATE = DateTimeFormatter.ofPattern("yyyy-MM-dd")
private val HOUR = DateTimeFormatter.ofPattern("HH")

/** 파일이 들어갈 시간 칸 — 한국 시간 날짜·시 */
fun hourPartition(at: OffsetDateTime): String {
    val local = at.atZoneSameInstant(HISTORY_ZONE)
    return "dt=${local.format(DATE)}/hour=${local.format(HOUR)}"
}

/** {prefix/}{history_type}/dt=YYYY-MM-DD/hour=HH/{fileName}.jsonl.gz */
fun objectKey(prefix: String, target: HistoryTarget, partition: String, fileName: String): String {
    val head = if (prefix.isBlank()) "" else "${prefix.trimEnd('/')}/"
    return "$head${target.typeName}/$partition/$fileName.jsonl.gz"
}
