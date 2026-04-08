package com.user.postgre.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

import java.time.LocalDateTime;

@Data
public class AWSDataDto {
//    @JsonProperty("STN_ID")
    private int stnId; //AWS_ID
//    @JsonProperty("TM")
//    @JsonFormat(shape = JsonFormat.Shape.STRING, pattern ="yyyyMMddHHmm") // JSON을 받을 때 자동으로 변환
    private String tm; //관측시간 (년월일시분)

//    @JsonProperty("LAT")
    private Float lat; //위도 (deg)

//    @JsonProperty("LON")
    private Float lon; //경도 (deg)

//    @JsonProperty("HT")
    private Float ht; //고도 (m)

//    @JsonProperty("WD")
    private Float wd; // 1분 평균 풍향 (0.1 deg)

//    @JsonProperty("WS")
    private Float ws; // 1분 평균 풍속 (0.1 m/s)

//    @JsonProperty("TA")
    private Float ta; // 1분 평균 기온 (0.1 C)

//    @JsonProperty("HM")
    private Float hm; // 1분 평균 습도 (0.1 %)

//    @JsonProperty("PA")
    private Float pa; // 1분 평균 현재기압 (0.1 hPa)

//    @JsonProperty("PS")
    private Float ps; // 1분 평균 해면기압 (0.1 hPa)

//    @JsonProperty("RN_YN")
    private Float rnYn; // 강수 강지 (0: 무강수)

//    @JsonProperty("RN_1HR")
    private Float rn1hr; // 시간 누적 강수량 (0.1 mm)

//    @JsonProperty("RN_DAY")
    private Float rnDay;  // 일 누적 강수량 (0.1 mm)

//    @JsonProperty("RN_15M")
    private Float rn15m; // 15분 누적 강수량 (0.1 mm)

//    @JsonProperty("RN_60M")
    private Float rn60m; // 60분 누적 강수량 (0.1 mm)

//    @JsonProperty("WD_INS")
    private Float wdIns; // 일 순간최대 풍향 (0.1 deg)

//    @JsonProperty("WS_INS")
    private Float wsIns; // 일 순간최대 풍속 (0.1 m/s)
}
