package com.redxun.datacenter.service;


import com.redxun.datacenter.entity.DeviceContent;
import com.redxun.datacenter.entity.DeviceMessage;
import com.redxun.datacenter.util.CommonUtil;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.context.config.annotation.RefreshScope;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import org.springframework.stereotype.Service;
import org.springframework.util.CollectionUtils;
import org.springframework.util.StringUtils;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * iot数据写入Redis
 */
@Service
@Slf4j
@RefreshScope
public class DeviceDataServiceRedis {

    @Value("${data.projectId}")
    private String projectId;

    @Value("${iot.expirationTime}")
    private Long expirationTime;

    @Autowired
    private RedisTemplate<String, String> redisTemplate;


    /**
     * 保存设备最新点位数据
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
                    String redisValue = content.getTime() + "|" + value;
                    redisLatestMap.computeIfAbsent(deviceId, k -> new HashMap<>(8))
                            .put(paramName, redisValue);
                } catch (Exception e) {
                    log.warn("redis-组装数据异常", e);
                }
            }
        }
        if (!redisLatestMap.isEmpty()) {
            try {
                batchSaveLatestToRedis(redisLatestMap);
            } catch (Exception e) {
                log.error("redis-批量数据写入异常", e);
            }
        }
    }

    /**
     * redis批量写入
     */
    private void batchSaveLatestToRedis(Map<String, Map<String, String>> devicePointData) {
        redisTemplate.executePipelined((RedisCallback<Object>) connection -> {
            StringRedisSerializer serializer = (StringRedisSerializer) redisTemplate.getStringSerializer();

            devicePointData.forEach((deviceId, pointMap) -> {
                if (pointMap == null || pointMap.isEmpty()) {
                    return;
                }
                try {
                    String redisKey = "jd:iot:" + deviceId;
                    byte[] keyBytes = serializer.serialize(redisKey);

                    //写入iot数据
                    pointMap.forEach((pointCode, valueWithTs) -> {
                        if (StringUtils.isEmpty(pointCode)) {
                            return;
                        }
                        if (keyBytes != null) {
                            connection.hSet(
                                    keyBytes,
                                    Objects.requireNonNull(serializer.serialize(pointCode)),
                                    Objects.requireNonNull(serializer.serialize(valueWithTs))
                            );
                        }
                    });
                    //写入过期时间
                    if (keyBytes != null) {
                        connection.expire(keyBytes, expirationTime * 60 * 1000);
                    }
                } catch (Exception e) {
                    log.error("redis-写入设备失败 deviceId={}", deviceId, e);
                }
            });
            return null;
        });
    }
}
