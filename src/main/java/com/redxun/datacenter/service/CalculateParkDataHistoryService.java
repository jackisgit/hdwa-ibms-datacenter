package com.redxun.datacenter.service;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.redxun.core.entity.DmpInParam;
import com.redxun.core.feign.DatacenterFeignClient;
import com.redxun.core.feign.DmpFeignClient;
import com.redxun.datacenter.entity.ParkTimeConfig;
import com.redxun.datacenter.influx.entity.InfluxDBQueryParam;
import com.redxun.datacenter.influx.service.InfluxDBService;
import com.redxun.datacenter.influx.service.InfluxDBTemplate;
import com.xxl.job.core.context.XxlJobHelper;
import com.xxl.job.core.handler.IJobHandler;
import com.xxl.job.core.handler.annotation.XxlJob;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.context.config.annotation.RefreshScope;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * 计算停车时长数据-功能上线前的数据
 *
 * @author abao
 * @since 2025/10/15
 */
@Slf4j
@Component
@RefreshScope
public class CalculateParkDataHistoryService extends IJobHandler {

    @Autowired
    private InfluxDBService influxDBService;

    @Autowired
    private InfluxDBTemplate influxDBTemplate;

    @Autowired
    private DatacenterFeignClient datacenterFeignClient;

    @Resource
    private DmpFeignClient dmpFeignClient;


    @Autowired
    private ThreadPoolExecutor timeThreadPoolExecutor;

    @Autowired
    private ThreadPoolExecutor queryDataThreadPoolExecutor;

    @Value("${data.projectId}")
    private String projectIds;


    @XxlJob("calculateParkDataHistory")
    @Override
    public void execute() {
        log.warn("定时任务执行：计算停车数据-历史");

        String jobParam = XxlJobHelper.getJobParam();
        if (!StringUtils.isEmpty(jobParam)) {
            //指定计算广场和时间
            JSONObject jsonObject = JSON.parseObject(jobParam);
            String projectIdsInPut = jsonObject.getString("projectIdsInPut");
            String startTimeInPut = jsonObject.getString("startTimeInPut");
            String endTimeInPut = jsonObject.getString("endTimeInPut");

            if (StringUtils.isEmpty(projectIdsInPut)) {
                projectIdsInPut = projectIds;
            }

            if (StringUtils.isNotBlank(startTimeInPut)) {
                LocalDate startDate = LocalDate.parse(startTimeInPut);
                LocalDate endDate = LocalDate.parse(endTimeInPut);
                for (LocalDate date = startDate; !date.isAfter(endDate); date = date.plusDays(1)) {
                    log.warn("=====开始计算日期：" + date);
                    //计算当天
                    calculateParkData(projectIdsInPut, date);
                    //计算跨天数据
                    calculateParkDataStrideDay(projectIdsInPut, date.plusDays(1));
                }
            } else {
                // 计算昨天的数据
                calculateParkData(projectIdsInPut, LocalDate.now().minusDays(1));
                //计算昨天跨到今天的数据
                calculateParkDataStrideDay(projectIdsInPut, LocalDate.now());
            }
        }
    }


    public void calculateParkData(String projectIdsInPut, LocalDate localDate) {
        log.warn("**********开始计算停车数据");
        long time = System.currentTimeMillis();
        String[] projectArray = projectIdsInPut.split("#");

        List<ParkTimeConfig> parkTimeConfigList = JSONArray.parseArray(
                JSON.toJSONString(datacenterFeignClient.queryParkTimeConfigList().getData()), ParkTimeConfig.class);
        if (parkTimeConfigList == null || parkTimeConfigList.isEmpty()) {
            log.warn("未查询到时段配置信息");
            return;
        }

        LocalDateTime localTime = localDate.atStartOfDay();
        long timestamp = localTime.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();

        List<CompletableFuture<Void>> timeFutureList = new ArrayList<>();

        for (String projectId : projectArray) {
            log.warn("========广场:{},计算停车数据开始========", projectId);

            // 查询停车设备列表
            JSONArray queryParkEquipList = queryParkEquipList(projectId);

            // 遍历时段
            for (ParkTimeConfig parkTimeConfig : parkTimeConfigList) {

                CompletableFuture<Void> projectFuture = CompletableFuture.runAsync(() -> {
                    // 开始时间
                    String startTime = localDate + " " + parkTimeConfig.getStartTime();
                    //结束时间
                    AtomicReference<String> endTime;

                    //如果有跨天的时间段就需要先计算今天的数据，而后在计算
                    if (parkTimeConfig.getStrideDayFlag() == 1) {
                        endTime = new AtomicReference<>(localDate + " 23:59");
                        log.warn("========广场:{},计算停车数据时段-跨天 {} - {} 开始========", projectId, startTime, endTime.get());
                    } else {
                        endTime = new AtomicReference<>(localDate + " " + parkTimeConfig.getEndTime());
                        log.warn("========广场:{},计算停车数据时段 {} - {} 开始========", projectId, startTime, endTime.get());
                    }

                    // 每个设备一个 Future，返回结果对象
                    List<CompletableFuture<CalculateParkService.ResultDto>> queryDataFutureList = new ArrayList<>();

                    queryParkEquipList.forEach(parkEquip -> {
                        CompletableFuture<CalculateParkService.ResultDto> queryFuture = CompletableFuture.supplyAsync(() -> {
                            LinkedHashMap<String, Object> data = (LinkedHashMap) parkEquip;
                            InfluxDBQueryParam param = new InfluxDBQueryParam();
                            param.setProjectId(projectId);
                            param.setObjectId((String) data.get("id"));
                            param.setStartTime(startTime);
                            param.setEndTime(endTime.get());

                            Map<String, String> mapData = influxDBService.queryParkTime(param);

                            CalculateParkService.ResultDto dto = new CalculateParkService.ResultDto();
                            dto.setMeasurement(projectId + "_parkTimeData");
                            dto.setTime(timestamp);
                            dto.setField("isOccupy");
                            dto.setValue(mapData.get("sum") == null ? "0" : mapData.get("sum"));

                            Map<String, String> tag = new HashMap<>();
                            tag.put("id", param.getObjectId());
                            tag.put("floorId", (String) data.get("floorId"));
                            tag.put("timeTypeId", parkTimeConfig.getId());
                            dto.setTags(tag);

                            return dto;
                        }, queryDataThreadPoolExecutor);
                        queryDataFutureList.add(queryFuture);
                    });

                    //等待当前时段所有设备查询完成，然后立即插入一次
                    try {
                        CompletableFuture.allOf(queryDataFutureList.toArray(new CompletableFuture[0])).join();

                        List<CalculateParkService.ResultDto> results = queryDataFutureList.stream()
                                .map(CompletableFuture::join)
                                .collect(Collectors.toList());

                        // 拆分结果再批量写入
                        List<String> measurements = results.stream().map(CalculateParkService.ResultDto::getMeasurement).collect(Collectors.toList());
                        List<Long> times = results.stream().map(CalculateParkService.ResultDto::getTime).collect(Collectors.toList());
                        List<String> fields = results.stream().map(CalculateParkService.ResultDto::getField).collect(Collectors.toList());
                        List<String> values = results.stream().map(CalculateParkService.ResultDto::getValue).collect(Collectors.toList());
                        List<Map<String, String>> tags = results.stream().map(CalculateParkService.ResultDto::getTags).collect(Collectors.toList());

                        influxDBTemplate.insertBatch(measurements, times, tags, fields, values);

                        if (parkTimeConfig.getStrideDayFlag() == 1) {
                            log.warn("========广场:{},计算停车数据时段-跨天 {} - {} 完成，写入 {} 条========",
                                    projectId, startTime, endTime.get(), results.size());
                        } else {
                            log.warn("========广场:{},计算停车数据时段 {} - {} 完成，写入 {} 条========",
                                    projectId, startTime, endTime.get(), results.size());
                        }

                    } catch (Exception e) {
                        log.error("广场:{},时段 {} - {} 数据写入失败", projectId, startTime, endTime.get(), e);
                    }

                }, timeThreadPoolExecutor);

                timeFutureList.add(projectFuture);
            }
        }

        // 等待所有项目所有时段任务执行完成
        CompletableFuture.allOf(timeFutureList.toArray(new CompletableFuture[0])).join();
        log.warn("**********停车数据计算完毕:{}个广场,用时{}秒", projectArray.length, (System.currentTimeMillis() - time) / 1000);
    }

    public void calculateParkDataStrideDay(String projectIdsInPut, LocalDate localDate) {
        log.warn("**********开始计算停车数据-跨天");
        long time = System.currentTimeMillis();
        String[] projectArray = projectIdsInPut.split("#");

        List<ParkTimeConfig> parkTimeConfigList = JSONArray.parseArray(
                JSON.toJSONString(datacenterFeignClient.queryParkTimeConfigList().getData()), ParkTimeConfig.class);
        if (parkTimeConfigList == null || parkTimeConfigList.isEmpty()) {
            log.warn("未查询到时段配置信息-跨天");
            return;
        }

        //插入时间为昨日的最后时间
        LocalDateTime localTime = localDate.minusDays(1).atTime(23, 59, 0);
        long timestamp = localTime.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();

        List<CompletableFuture<Void>> timeFutureList = new ArrayList<>();

        for (String projectId : projectArray) {
            log.warn("========广场:{},计算停车数据-跨天开始========", projectId);

            // 查询停车设备列表
            JSONArray queryParkEquipList = queryParkEquipList(projectId);

            // 遍历时段
            for (ParkTimeConfig parkTimeConfig : parkTimeConfigList) {
                //只计算跨天的时间段
                if (parkTimeConfig.getStrideDayFlag() != 1) {
                    continue;
                }

                CompletableFuture<Void> projectFuture = CompletableFuture.runAsync(() -> {
                    // 开始时间
                    String startTime = localDate + " 00:00";
                    //结束时间
                    String endTime = localDate + " " + parkTimeConfig.getEndTime();
                    log.warn("========广场:{},计算停车数据时段-跨天 {} - {} 开始========", projectId, startTime, endTime);

                    // 每个设备一个 Future，返回结果对象
                    List<CompletableFuture<CalculateParkStrideDayService.ResultDto>> queryDataFutureList = new ArrayList<>();

                    queryParkEquipList.forEach(parkEquip -> {
                        CompletableFuture<CalculateParkStrideDayService.ResultDto> queryFuture = CompletableFuture.supplyAsync(() -> {
                            LinkedHashMap<String, Object> data = (LinkedHashMap) parkEquip;
                            InfluxDBQueryParam param = new InfluxDBQueryParam();
                            param.setProjectId(projectId);
                            param.setObjectId((String) data.get("id"));
                            param.setStartTime(startTime);
                            param.setEndTime(endTime);

                            Map<String, String> mapData = influxDBService.queryParkTime(param);

                            CalculateParkStrideDayService.ResultDto dto = new CalculateParkStrideDayService.ResultDto();
                            dto.setMeasurement(projectId + "_parkTimeData");
                            dto.setTime(timestamp);
                            dto.setField("isOccupy");
                            dto.setValue(mapData.get("sum") == null ? "0" : mapData.get("sum"));

                            Map<String, String> tag = new HashMap<>();
                            tag.put("id", param.getObjectId());
                            tag.put("floorId", (String) data.get("floorId"));
                            tag.put("timeTypeId", parkTimeConfig.getId());
                            dto.setTags(tag);

                            return dto;
                        }, queryDataThreadPoolExecutor);
                        queryDataFutureList.add(queryFuture);
                    });

                    //等待当前时段所有设备查询完成，然后立即插入一次
                    try {
                        CompletableFuture.allOf(queryDataFutureList.toArray(new CompletableFuture[0])).join();

                        List<CalculateParkStrideDayService.ResultDto> results = queryDataFutureList.stream()
                                .map(CompletableFuture::join)
                                .collect(Collectors.toList());

                        // 拆分结果再批量写入
                        List<String> measurements = results.stream().map(CalculateParkStrideDayService.ResultDto::getMeasurement).collect(Collectors.toList());
                        List<Long> times = results.stream().map(CalculateParkStrideDayService.ResultDto::getTime).collect(Collectors.toList());
                        List<String> fields = results.stream().map(CalculateParkStrideDayService.ResultDto::getField).collect(Collectors.toList());
                        List<String> values = results.stream().map(CalculateParkStrideDayService.ResultDto::getValue).collect(Collectors.toList());
                        List<Map<String, String>> tags = results.stream().map(CalculateParkStrideDayService.ResultDto::getTags).collect(Collectors.toList());

                        influxDBTemplate.insertBatch(measurements, times, tags, fields, values);

                        log.warn("========广场:{},计算停车数据时段-跨天 {} - {} 完成，写入 {} 条========",
                                projectId, startTime, endTime, results.size());

                    } catch (Exception e) {
                        log.error("广场:{},时段 {} - {} 数据写入失败", projectId, startTime, endTime, e);
                    }

                }, timeThreadPoolExecutor);

                timeFutureList.add(projectFuture);
            }
        }

        // 等待所有项目所有时段任务执行完成
        CompletableFuture.allOf(timeFutureList.toArray(new CompletableFuture[0])).join();
        log.warn("**********停车数据计算完毕:{}个广场,用时{}秒", projectArray.length, (System.currentTimeMillis() - time) / 1000);
    }

    /**
     * 临时 DTO 类，用于承载查询结果
     */
    @Data
    static class ResultDto {
        private String measurement;
        private Long time;
        private String field;
        private String value;
        private Map<String, String> tags;
    }

    /**
     * 查询停车设备列表
     *
     * @return
     */
    private JSONArray queryParkEquipList(String projectId) {
        DmpInParam param = new DmpInParam();
        JSONObject criteria = new JSONObject();
        JSONObject jsonObject = new JSONObject();
        param.setProjectId(projectId);
        param.setCondition(criteria);

        jsonObject.put("classCode", "PKD");
        criteria.put("criteria", jsonObject);
        return dmpFeignClient.listObjectDataFeign(param).getData();
    }
}
