package com.redxun.datacenter.influx.sync;

import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.parser.Feature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.redxun.core.feign.ConfigFeignClient;
import com.redxun.core.kafka.KafkaXinkeCloudProducer;
import com.redxun.core.kafka.KafkaXinkeProducer;
import com.redxun.datacenter.dto.ObjectInfoDTO;
import com.redxun.datacenter.entity.BigDataDevice;
import com.redxun.datacenter.influx.config.Constant;
import com.redxun.datacenter.influx.entity.InfluxDBQueryParam;
import com.redxun.datacenter.influx.service.InfluxDBService;
import com.xxl.job.core.handler.IJobHandler;
import com.xxl.job.core.handler.annotation.XxlJob;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.context.config.annotation.RefreshScope;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.stream.Collectors;


/**
 * @Description influxDB数据推送定时任务 5分钟1次 系统
 * @Author abao
 * @Date 2024/11/05
 */
@Slf4j
@Component
@RefreshScope
public class InfluxDBPushJobSyncXt extends IJobHandler {

    @Autowired
    private KafkaXinkeProducer kafkaXinkeProducer;

    @Autowired
    private KafkaXinkeCloudProducer kafkaXinkeCloudProducer;


    @Autowired
    private ConfigFeignClient configFeignClient;

    @Autowired
    private ThreadPoolExecutor dmpThreadPoolExecutor;

    @Autowired
    private InfluxDBService influxDBService;

    @Autowired
    private InfluxDBPushService influxDBPushService;

    @Value("${spring.kafka.xinke.producer.topics}")
    private String topics;

    @Value("${spring.kafka.xinke.cloud.producer.topics}")
    private String cloudTopics;

    @Autowired
    RedisTemplate<String, String> redisTemplateString;

    @Value("${data.projectId}")
    private String projectIds;

    @XxlJob("influxDBSyncXt")
    @Override
    public void execute() throws Exception {
        log.warn("influxDB-定时任务执行：系统数据推送DMP");
        syncXt();
    }

    /***
     * 慧云公共照明系统（HYPL）
     * 慧云夜景照明系统（HYNL）
     * 慧云暖通空调系统（HYHVAC）
     * 慧云给排水系统（HYWSD）
     * 慧云电梯运行系统（HYELEV）
     * 慧云视频监控系统（HYVS）
     * 慧云停车管理系统（HYGM）
     * 慧云防盗报警系统（HYSA）
     * 慧云门禁管理系统（HYAC）
     * 慧云变配电监测系统（HYETD）
     * 慧云客流统计系统（HYPFS）
     * 慧云能源管理系统（HYEM）
     * @description 系统及设备
     * @throws Exception
     */
    public void syncXt() {
        long globalStartTime = System.currentTimeMillis();
        Map<String, String> projectMap = configFeignClient.getProjectRelationMap();
        // 收集所有广场任务的 CompletableFuture
        List<CompletableFuture<Void>> allProjectFutures = new ArrayList<>();
        projectMap.forEach((projectId, wdProjectid) -> {
            if (!projectIds.contains(projectId)) {
                return;
            }
            try {
                // 将每个广场任务包装为 CompletableFuture
                CompletableFuture<Void> future = CompletableFuture.runAsync(() -> {
                    long startTime = System.currentTimeMillis();
                    log.warn("------------------广场:{},开始Xt数据上传--------------------", projectId);
                    //给水系统
                    sendXt(projectId, wdProjectid, "WSDW", "慧云给排水系统", "HYWSD");
                    //客流
                    sendXt(projectId, wdProjectid, "WEPM", "慧云客流统计系统", "HYPFS");
                    //公共照明
                    sendXt(projectId, wdProjectid, "SELT", "慧云公共照明系统", "HYPL");
                    //夜景照明
                    sendXt(projectId, wdProjectid, "SEYJ", "慧云夜景照明系统", "HYNL");
                    //暖通空调
                    sendXt(projectId, wdProjectid, "HVAC", "慧云暖通空调系统", "HYHVAC");
                    //电梯
                    sendXt(projectId, wdProjectid, "SEEL", "慧云电HVAC梯运行系统", "HYELEV");
                    //视频监控
                    sendXt(projectId, wdProjectid, "SPVS", "慧云视频监控系统", "HYVS");
                    //停车
                    sendXt(projectId, wdProjectid, "WEGM", "慧云停车管理系统", "HYGM");
                    //防盗报警
                    sendXt(projectId, wdProjectid, "SPIA", "慧云防盗报警系统", "HYSA");
                    //门禁
                    sendXt(projectId, wdProjectid, "SPEG", "慧云门禁管理系统", "HYAC");
                    //变配电
                    sendXt(projectId, wdProjectid, "SETD", "慧云变配电监测系统", "HYETD");
                    //能源
                    sendXt(projectId, wdProjectid, "WEEM", "慧云能源管理系统", "HYEM");
                    log.warn("+++++++++++++++++++广场:{},Xt数据上传耗时:{}秒+++++++++++++++++++", projectId, (System.currentTimeMillis() - startTime) / 1000.0);
                }, dmpThreadPoolExecutor);
                allProjectFutures.add(future);
            } catch (Exception e) {
                log.error("广场:{},Xt数据上传异常", projectId, e);
            }
        });
        // 等待所有广场任务完成，并记录总耗时
        CompletableFuture.allOf(allProjectFutures.toArray(new CompletableFuture[0]))
                .whenComplete((result, throwable) -> {
                    double totalDuration = (System.currentTimeMillis() - globalStartTime) / 1000.0;
                    log.warn("=========所有Xt数据上传耗时:{}秒", totalDuration);
                });
    }


    /**
     * @param projectId
     * @param deviceCode deviceCode
     * @param msg
     * @param deviceType 信科子系统编码
     */
    public void sendXt(String projectId, String wdProjectId, String deviceCode, String msg, String deviceType) {
        // 查询是否打印日志
        boolean isPrint = false;
        try {
            String value = redisTemplateString.opsForValue().get("pushDmpData-Ly");
            if (StringUtils.isNotBlank(value)) {
                isPrint = "true".equals(value);
            }
        } catch (Exception e) {
            log.error("查询日志打印状态失败", e);
        }
        boolean finalIsPrint = isPrint;
        try {
            List<ObjectInfoDTO> objectInfoDTOList = influxDBPushService.querySubSystemList(Constant.GROUP_CODE, projectId, deviceCode);
            if (finalIsPrint) {
                log.warn("广场:{},获取Xt设备数据:{}", projectId, JSONObject.toJSONString(objectInfoDTOList.stream().map(ObjectInfoDTO::getId).collect(Collectors.toList())));
            } else {
                log.warn("广场:{},获取Xt设备数据:{}", projectId, objectInfoDTOList.size());
            }

            for (ObjectInfoDTO infoDTO : objectInfoDTOList) {
                BigDataDevice bigDataDevice = influxDBPushService.perfectBaseData(infoDTO, projectId, wdProjectId, null, deviceType);
                if (bigDataDevice == null) {
                    return;
                }

                //查询influxDB数据
                InfluxDBQueryParam param = new InfluxDBQueryParam();
                param.setProjectId(projectId);
                param.setObjectId(infoDTO.getId());
                List<Map<String, String>> influxData = influxDBService.queryPushDmpData(param);

                if (influxData != null && influxData.size() > 0) {
                    JSONObject jsonData = influxDBPushService.getDmpData(projectId, infoDTO, deviceCode, influxData.get(0));
                    if (jsonData != null && jsonData.size() > 0) {
                        bigDataDevice.setData(jsonData);
                        String json = new ObjectMapper().writeValueAsString(bigDataDevice);
                        JSONObject jsonObject = JSONObject.parseObject(json, Feature.OrderedField);
                        kafkaXinkeProducer.send(topics, jsonObject);
                        kafkaXinkeCloudProducer.send(cloudTopics, jsonObject);
                        if (finalIsPrint) {
                            log.warn("推送DMP XT{}数据: {}", msg, JSONObject.parseObject(json, Feature.OrderedField));
                        }
                    }
                } else {
                    log.warn("广场:{},influxDB数据为空-Xt设备:{}", projectId, infoDTO.getId());
                }
            }
        } catch (Exception e) {
            log.error("广场:{},Xt数据上传异常", projectId, e);
        }
    }

}
