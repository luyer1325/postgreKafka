package com.user.postgre.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.user.postgre.dto.AWSDataDto;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.integration.annotation.ServiceActivator;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.apache.commons.codec.digest.DigestUtils;
import org.springframework.util.StopWatch;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaConsumer {
    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final Cache<String, Boolean> dedupeCache;

    private int count = 0;
    private long startTime = 0;
    private long totalStartTime = 0;

    // 멀티스레드 환경이므로 안전한 리스트 사용
    private final List<AWSDataDto> buffer = Collections.synchronizedList(new ArrayList<>());
    private final int BATCH_SIZE = 500000;

    // MQTT Config에서 설정한 채널을 통해 들어오는 메시지 처리
    @ServiceActivator(inputChannel = "mqttInputChannel")
    public void handleMessage(Message<String> message) {
//        System.out.println(message.getPayload());
        if (count == 0) startTime = System.currentTimeMillis();

        count++;

//        if (count % 5000 == 0) {
//            long duration = System.currentTimeMillis() - startTime;
//            System.out.println("5000건 처리 소요시간: " + duration + "ms");
//            // 여기서 600ms 이하로 나오면 합격입니다!
//        }

        String payload = message.getPayload();

        // 1. 메시지 내용 기반으로 중복 키 생성 (MD5)
        String dedupeKey = DigestUtils.md5Hex(payload);

        // 2. 중복 체크
//        if (dedupeCache.getIfPresent(dedupeKey) != null) {
//            log.info("중복 데이터 감지, 폐기: {}", dedupeKey);
//            return;
//        }

        // 3. 중복 아니면 캐시에 넣고 Kafka로 전송
        dedupeCache.put(dedupeKey, true);

//        javaKafkaClickService.processRawData(payload);

        try {
            String[] lines = payload.split("\n");
            for(String line : lines) {
                String trimmedLine = line.trim();
                if(trimmedLine.isEmpty()) continue;
                // 1. '#'으로 문자열 분리
                String[] parts = trimmedLine.split("#");
                // 1. JSON 문자열 -> DTO 변환 (파이썬에서 보낸 camelCase와 매핑됨)
//            AWSDataDto data = objectMapper.readValue(payload, AWSDataDto.class);
                // 데이터 파싱
//                String[] parts = payload.split("#");

                // 데이터가 정상적으로 18개 이상 분리되었는지 확인
                if (parts.length < 18) {
                    log.warn("⚠️ 데이터 형식이 올바르지 않습니다 (필드 부족): {}", payload);
                    return;
                }

                // DTO에 수동으로 값 매핑
                AWSDataDto data = new AWSDataDto();
                data.setStnId(Integer.parseInt(parts[0].trim()));
                data.setTm(parts[1].trim()); // "202603271400" 등의 문자열
                data.setLat(Float.parseFloat(parts[2].trim()));
                data.setLon(Float.parseFloat(parts[3].trim()));
                data.setHt(Float.parseFloat(parts[4].trim()));
                data.setWd(Float.parseFloat(parts[5].trim()));
                data.setWs(Float.parseFloat(parts[6].trim()));
                data.setTa(Float.parseFloat(parts[7].trim()));
                data.setHm(Float.parseFloat(parts[8].trim()));
                data.setPa(Float.parseFloat(parts[9].trim()));
                data.setPs(Float.parseFloat(parts[10].trim()));
                data.setRnYn(Float.parseFloat(parts[11].trim()));
                data.setRn1hr(Float.parseFloat(parts[12].trim()));
                data.setRnDay(Float.parseFloat(parts[13].trim()));
                data.setRn15m(Float.parseFloat(parts[14].trim()));
                data.setRn60m(Float.parseFloat(parts[15].trim()));
                data.setWdIns(Float.parseFloat(parts[16].trim()));
                data.setWsIns(Float.parseFloat(parts[17].trim()));

                // 버퍼에 담기
                buffer.add(data);

                // 2. 버퍼 체크 (임계치 도달 시 DB 저장)
                // synchronized 블록으로 여러 스레드가 동시에 flush하는 것 방지
                if (buffer.size() >= BATCH_SIZE) {
                    synchronized (buffer) {
                        if (buffer.size() >= BATCH_SIZE) {
                            flushToPostgres();
                        }
                    }
                }
            }
        } catch (Exception e) {
            log.error("❌ MQTT 데이터 처리 중 에러: {}", e.getMessage());
        }
    }

    @Transactional
    public void flushToPostgres() {
        if (buffer.isEmpty()) return;

        String sql = "INSERT INTO AWS_DATA (STN_ID,TM,LAT,LON,HT,WD,WS,TA,HM,PA,PS,RN_YN,RN_1HR,RN_DAY,RN_15M,RN_60M,WD_INS,WS_INS,JAVA_SEND_TIME) " +
                "VALUES (?, ?::timestamp, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

        // 현재 시점의 버퍼 복사본 생성 (성능 및 동기화 목적)
        List<AWSDataDto> copyList;
        synchronized (buffer) {
            copyList = new ArrayList<>(buffer);
            buffer.clear();
        }

        StopWatch stopWatch = new StopWatch();
        stopWatch.start();

        try {
            jdbcTemplate.batchUpdate(sql, new BatchPreparedStatementSetter() {
                @Override
                public void setValues(PreparedStatement ps, int i) throws SQLException {
                    AWSDataDto data = copyList.get(i);
                    ps.setInt(1, data.getStnId());
                    String rawTm = data.getTm().trim();
                    if (rawTm.length() >= 12) {
                        String formattedTm = rawTm.substring(0, 4) + "-" +      // 2026
                                rawTm.substring(4, 6) + "-" +      // 03
                                rawTm.substring(6, 8) + " " +      // 25
                                rawTm.substring(8, 10) + ":" +     // 00
                                rawTm.substring(10, 12);   // 00:00
                        data.setTm(formattedTm);
                    } else {
                        data.setTm(rawTm); // 혹시 길이가 안 맞으면 원본을 넣어 에러 로그를 유도
                    }
                    ps.setString(2, data.getTm());
                    ps.setFloat(3, data.getLat());
                    ps.setFloat(4, data.getLon());
                    ps.setFloat(5, data.getHt());
                    ps.setFloat(6, data.getWd());
                    ps.setFloat(7, data.getWs());
                    ps.setFloat(8, data.getTa());
                    ps.setFloat(9, data.getHm());
                    ps.setFloat(10, data.getPa());
                    ps.setFloat(11, data.getPs());
                    ps.setFloat(12, data.getRnYn());
                    ps.setFloat(13, data.getRn1hr());
                    ps.setFloat(14, data.getRnDay());
                    ps.setFloat(15, data.getRn15m());
                    ps.setFloat(16, data.getRn60m());
                    ps.setFloat(17, data.getWdIns());
                    ps.setFloat(18, data.getWsIns());
                    long javaSendTime = System.currentTimeMillis();
                    ps.setLong(19,javaSendTime);
                }

                @Override
                public int getBatchSize() {
                    return copyList.size();
                }
            });

            stopWatch.stop();
            long totalDurationMs = System.currentTimeMillis() - startTime;
            double totalDurationSec = totalDurationMs / 1000.0;
            log.info("✅ PostgreSQL 배치 삽입 완료: {} 건 (소요시간: {}초)", copyList.size(), stopWatch.getTotalTimeSeconds());
            log.info("⏱️ 총 소요 시간: {} 초 ({} ms)", totalDurationSec, totalDurationMs);
        } catch (Exception e) {
            log.error("❌ DB 저장 실패: {}", e.getMessage());
        }
    }
}
