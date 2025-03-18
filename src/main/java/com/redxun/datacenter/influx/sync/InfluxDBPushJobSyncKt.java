package com.redxun.datacenter.influx.sync;

import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.parser.Feature;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.redxun.core.feign.ConfigFeignClient;
import com.redxun.core.kafka.KafkaXinkeCloudProducer;
import com.redxun.core.kafka.KafkaXinkeProducer;
import com.redxun.datacenter.dto.ObjectInfoDTO;
import com.redxun.datacenter.entity.BigDataDevice;
import com.redxun.datacenter.influx.config.Constant;
import com.redxun.datacenter.influx.entity.InfluxDBQueryParam;
import com.redxun.datacenter.influx.service.InfluxDBService;
import com.redxun.datacenter.service.DevicePointRelationService;
import com.xxl.job.core.handler.IJobHandler;
import com.xxl.job.core.handler.annotation.XxlJob;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.context.config.annotation.RefreshScope;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;


/**
 * @Description influxDB数据推送定时任务  5分钟1次  除冷源设备外的暖通空调设备
 * @Author abao
 * @Date 2024/11/05
 */
@Slf4j
@Component
@RefreshScope
public class InfluxDBPushJobSyncKt extends IJobHandler {

    @Autowired
    private KafkaXinkeProducer kafkaXinkeProducer;

    @Autowired
    private KafkaXinkeCloudProducer kafkaXinkeCloudProducer;

    @Autowired
    private DevicePointRelationService devicePointRelationService;

    @Autowired
    private ConfigFeignClient configFeignClient;

    @Autowired
    private ThreadPoolExecutor dmpThreadPoolExecutor;

    @Autowired
    private ThreadPoolExecutor pushDmpThreadPoolExecutor;

    @Autowired
    private InfluxDBService influxDBService;

    @Autowired
    private InfluxDBPushService influxDBPushService;

    @Value("${data.projectId}")
    private String projectIds;

    @Value("${spring.kafka.xinke.producer.topics}")
    private String topics;

    @Value("${spring.kafka.xinke.cloud.producer.topics}")
    private String cloudTopics;

    @Autowired
    RedisTemplate<String, String> redisTemplateString;


    @XxlJob("influxDBSyncKt")
    @Override
    public void execute() {
        log.warn("influxDB-定时任务执行：暖通空调数据推送DMP");
        syncKt();
    }


    /***
     * @description 给水、排水、DDC、环境品质、空调末端
     */
    public void syncKt() {
        long startTime = System.currentTimeMillis();
        // 查询是否打印日志
        boolean isPrint = false;
        try {
            String value = redisTemplateString.opsForValue().get("pushDmpData-Kt");
            if (StringUtils.isNotBlank(value)) {
                isPrint = "true".equals(value);
            }
        } catch (Exception e) {
            log.error("查询日志打印状态失败", e);
        }
        boolean finalIsPrint = isPrint;
        Map<String, String> deviceTypeCodeMap = devicePointRelationService.deviceTypeCodeMap();
        //获取项目id
        Map<String, String> projectMap = configFeignClient.getProjectRelationMap();
        projectMap.forEach((projectId, wdProjectid) -> dmpThreadPoolExecutor.execute(() -> {
            long l = System.currentTimeMillis();
            if (!projectIds.contains(projectId)) {
                return;
            }
            log.warn("------------------广场:{},开始Kt数据上传--------------------", projectId);
            try {
                List<ObjectInfoDTO> deviceListJs = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "WSDW");
                List<ObjectInfoDTO> deviceListPs = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "WSST");
                List<ObjectInfoDTO> deviceListDdc = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "WEBA");
                List<ObjectInfoDTO> deviceListHjpz = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "WEIE");
                List<ObjectInfoDTO> deviceListKtmd = influxDBPushService.queryEquipByClassCode(Constant.GROUP_CODE, projectId, "HVAC");
                deviceListJs.addAll(deviceListPs);
                deviceListJs.addAll(deviceListDdc);
                deviceListJs.addAll(deviceListHjpz);
                deviceListJs.addAll(deviceListKtmd);
                if (finalIsPrint) {
                    log.warn("广场:{},获取Kt设备数据:{}", projectId, JSONObject.toJSONString(deviceListJs.stream().map(ObjectInfoDTO::getId).collect(Collectors.toList())));
                } else {
                    log.warn("广场:{},获取Kt设备数据:{}", projectId, deviceListJs.size());
                }

                List<String> notDataList = new CopyOnWriteArrayList<>();
                List<String> notClassCodeList = new CopyOnWriteArrayList<>();
                AtomicInteger count = new AtomicInteger();
                AtomicInteger notCount = new AtomicInteger();

                List<CompletableFuture<Void>> futures = deviceListJs.stream()
                        .map(infoDTO -> CompletableFuture.runAsync(() -> {
                            // 推送数据的逻辑
                            BigDataDevice bigDataDevice = influxDBPushService.perfectBaseData(infoDTO, projectId, wdProjectid, deviceTypeCodeMap, null);
                            if (bigDataDevice == null) {
                                notClassCodeList.add(infoDTO.getClassCode() + "-" + infoDTO.getId());
                                notCount.getAndIncrement();
                                return;
                            }
                            //查询influxDB数据
                            InfluxDBQueryParam param = new InfluxDBQueryParam();
                            param.setProjectId(projectId);
                            param.setObjectId(infoDTO.getId());
                            List<Map<String, String>> influxData = influxDBService.queryPushDmpData(param);

                            if (influxData != null && influxData.size() > 0) {
                                JSONObject jsonData = influxDBPushService.getDmpData(projectId, infoDTO, null, influxData.get(0));
                                if (jsonData != null && jsonData.size() > 0) {
                                    bigDataDevice.setData(jsonData);
                                    String json;
                                    try {
                                        json = new ObjectMapper().writeValueAsString(bigDataDevice);
                                    } catch (JsonProcessingException e) {
                                        throw new RuntimeException(e);
                                    }
                                    JSONObject jsonObject = JSONObject.parseObject(json, Feature.OrderedField);
                                    kafkaXinkeProducer.send(topics, jsonObject);
                                    kafkaXinkeCloudProducer.send(cloudTopics, jsonObject);
                                    if (finalIsPrint) {
                                        log.warn("推送DMP syncKt数据:{}", jsonObject);
                                    }
                                    count.getAndIncrement();
                                }
                            } else {
                                notDataList.add(infoDTO.getId());
                            }
                        }, pushDmpThreadPoolExecutor))
                        .collect(Collectors.toList());

                // 异步等待所有任务完成，并记录最终耗时
                CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                        .whenComplete((result, throwable) -> {
                            long finishTime = System.currentTimeMillis();
                            double durationSeconds = (finishTime - l) / 1000.0;
                            log.warn("广场:{},influxDB数据为空-Kt对象:{}", projectId, notDataList);
                            log.warn("广场:{},设备类型不存在-Kt对象:{}", projectId, notClassCodeList);
                            log.warn("+++++++++++++++++++广场:{},Kt数据上传耗时:{}秒,查询到对象总数:{},设备类型不匹配的对象总数:{},缺少数据总数:{},推送DMP总数:{}+++++++++++++++++++", projectId, durationSeconds, deviceListJs.size(), notCount, notDataList.size(), count);
                        })
                        .join();

              /*  CompletableFuture.allOf(deviceListJs.stream()
                        .map(infoDTO -> CompletableFuture.runAsync(() -> {
                            // 推送数据的逻辑
                            BigDataDevice bigDataDevice = influxDBPushService.perfectBaseData(infoDTO, projectId, wdProjectid, deviceTypeCodeMap, null);
                            if (bigDataDevice == null) {
                                notClassCodeList.add(infoDTO.getClassCode() + "-" + infoDTO.getId());
                                notCount.getAndIncrement();
                                return;
                            }
                            //查询influxDB数据
                            InfluxDBQueryParam param = new InfluxDBQueryParam();
                            param.setProjectId(projectId);
                            param.setObjectId(infoDTO.getId());
                            List<Map<String, String>> influxData = influxDBService.queryPushDmpData(param);

                            if (influxData != null && influxData.size() > 0) {
                                JSONObject jsonData = influxDBPushService.getDmpData(projectId, infoDTO, null, influxData.get(0));
                                if (jsonData != null && jsonData.size() > 0) {
                                    bigDataDevice.setData(jsonData);
                                    String json;
                                    try {
                                        json = new ObjectMapper().writeValueAsString(bigDataDevice);
                                    } catch (JsonProcessingException e) {
                                        throw new RuntimeException(e);
                                    }
                                    JSONObject jsonObject = JSONObject.parseObject(json, Feature.OrderedField);
                                    kafkaXinkeProducer.send(topics, jsonObject);
                                    kafkaXinkeCloudProducer.send(cloudTopics, jsonObject);
                                    if (finalIsPrint) {
                                        log.warn("推送DMP syncKt数据:{}", jsonObject);
                                    }
                                    count.getAndIncrement();
                                }
                            } else {
                                notDataList.add(infoDTO.getId());
                            }
                        }, pushDmpThreadPoolExecutor)).toArray(CompletableFuture[]::new)).join();

                log.warn("广场:{},influxDB数据为空-Kt对象:{},", projectId, notDataList);
                log.warn("广场:{},设备类型不存在-Kt对象:{},", projectId, notClassCodeList);
                log.warn("+++++++++++++++++++广场:{},Kt数据上传耗时:{}秒,查询到对象总数:{},设备类型不匹配的对象总数:{},缺少数据总数:{},推送DMP总数:{}+++++++++++++++++++", projectId, (System.currentTimeMillis() - l) / 1000.0, deviceListJs.size(), notCount, notDataList.size(), count);*/
            } catch (Exception e) {
                log.error("广场:{},Kt数据上传异常", projectId, e);
            }
        }));
        long endTime = System.currentTimeMillis();
        log.warn("=========所有Kt数据上传耗时:{}秒", (endTime - startTime) / 1000.0);
    }
}
