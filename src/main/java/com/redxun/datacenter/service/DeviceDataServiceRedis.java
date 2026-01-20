package com.redxun.datacenter.service;


import com.redxun.datacenter.entity.DeviceContent;
import com.redxun.datacenter.entity.DeviceMessage;
import com.redxun.datacenter.util.CommonUtil;
import com.redxun.datacenter.util.ConvertUtil;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.context.config.annotation.RefreshScope;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import org.springframework.stereotype.Service;
import org.springframework.util.CollectionUtils;

import java.util.HashMap;
import java.util.List;
import java.util.Map;


@Service
@Slf4j
@RefreshScope
public class DeviceDataServiceRedis {

    @Value("${data.projectId}")
    private String projectId;

    @Value("${iot.ttlSeconds:15000}")
    private long ttlSeconds;

    @Autowired
    private RedisTemplate<String, String> redisTemplate;


    /**
     * 仅用于 Redis：保存设备最新点位数据
     * 不涉及 InfluxDB，所有异常吞掉，不影响主流程
     */
    public void saveLatestDeviceDataToRedis(List<DeviceMessage> list) {
        if (CollectionUtils.isEmpty(list)) {
            return;
        }

        Map<String, Map<String, String>> redisLatestMap = new HashMap<>(1024);

        for (DeviceMessage data : list) {

            if (data == null) {
                continue;
            }
            String mqttClientId = data.getMqtt_client_id();
            List<DeviceContent> contentList = data.getContent();
            if (contentList == null || contentList.isEmpty()) {
                continue;
            }

            String[] mqttSplit = mqttClientId.split("-");
            if (mqttSplit.length <= 3) {
                continue;
            }

            String gcId = mqttSplit[2];
            if (!projectId.contains(gcId)) {
                continue;
            }

            for (DeviceContent content : contentList) {
                try {
                    String meter = content.getMeter();
                    if (CommonUtil.containsChinese(meter)) {
                        continue;
                    }

                    String paramName = content.getParamName();
                    if (CommonUtil.containsChinese(paramName)) {
                        continue;
                    }

                    String value = content.getValue();
                    if (!CommonUtil.checkIsFloat(value) || value.length() > 40) {
                        continue;
                    }

                    String deviceId = "Pj" + gcId + ":" + meter;
                    String redisValue = value + "|" + content.getTime();

                    redisLatestMap
                            .computeIfAbsent(deviceId, k -> new HashMap<>(8))
                            .put(paramName, redisValue);
                } catch (Exception e) {
                    log.warn("Redis-组装最新态数据异常，已忽略", e);
                }
            }
        }

        if (!redisLatestMap.isEmpty()) {
            try {
                batchSaveLatestToRedis(redisLatestMap);
            } catch (Exception e) {
                log.error("Redis-最新态批量写入异常，已忽略", e);
            }
        }
    }

    /**
     * Redis 最新态批量写入（Hash + Pipeline）
     */
    private void batchSaveLatestToRedis(Map<String, Map<String, String>> devicePointData) {


        try {
            redisTemplate.executePipelined((RedisCallback<Object>) connection -> {
                StringRedisSerializer serializer =
                        (StringRedisSerializer) redisTemplate.getStringSerializer();

                devicePointData.forEach((deviceId, pointMap) -> {
                    if (pointMap == null || pointMap.isEmpty()) {
                        return;
                    }
                    try {
                        String redisKey = "iot:dev:latest:" + deviceId;
                        byte[] keyBytes = serializer.serialize(redisKey);

                        pointMap.forEach((pointCode, valueWithTs) -> {
                            try {
                                connection.hSet(
                                        keyBytes,
                                        serializer.serialize(pointCode),
                                        serializer.serialize(valueWithTs)
                                );
                            } catch (Exception e) {
                                log.warn("Redis-写入点位失败 deviceId={}, pointCode={}",
                                        deviceId, pointCode, e);
                            }
                        });

                        try {
                            connection.expire(keyBytes, ttlSeconds);
                        } catch (Exception e) {
                            log.warn("Redis-设置TTL失败 deviceId={}", deviceId, e);
                        }
                    } catch (Exception e) {
                        log.warn("Redis-写入设备失败 deviceId={}", deviceId, e);
                    }
                });
                return null;
            });
        } catch (Exception e) {
            log.error("Redis-批量写入最新态异常，已忽略", e);
        }
    }
}
