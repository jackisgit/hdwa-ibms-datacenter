package com.redxun.datacenter.service;


import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.redxun.core.entity.DmpInParam;
import com.redxun.core.feign.DmpFeignClient;
import com.redxun.datacenter.config.IotdbConfig;
import com.redxun.datacenter.entity.DeviceContent;
import com.redxun.datacenter.entity.DeviceMessage;
import com.redxun.datacenter.influx.service.InfluxDBTemplate;
import com.redxun.datacenter.util.CommonUtil;
import com.redxun.datacenter.util.ConvertUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.context.config.annotation.RefreshScope;
import org.springframework.stereotype.Service;
import org.springframework.util.CollectionUtils;

import javax.annotation.PostConstruct;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/***
 * @title: TimeSeriesDBService
 * @company: 惠达万安
 * @author: Liurs
 * @Date: 2022年10月13日 16:22
 **/
@Service
@Slf4j
@RefreshScope
public class DeviceDataServiceInfluxDB {
    @Autowired
    IotdbConfig iotdbConfig;

    private static Map<String, JSONObject> jsonObjectMap = new HashMap<>();

    @Value("${data.projectId}")
    private String projectId;

    @Autowired
    private DmpFeignClient dmpFeignClient;

    @Autowired
    private InfluxDBTemplate influxDBTemplate;

    /**
     * @param list
     * @Description:批量插入influxDB
     */
    public void batchSaveDeviceDataToInfluxDB(List<DeviceMessage> list) {
        double l0 = System.currentTimeMillis();

        List<String> influxMeasurements = new ArrayList<>(2000);
        List<Long> influxTimes = new ArrayList<>(2000);
        List<String> influxFields = new ArrayList<>(2000);
        List<String> influxValues = new ArrayList<>(2000);
        List<String> influxFloorMeasurements = new ArrayList<>(2000);
        List<Long> influxFloorTimes = new ArrayList<>(2000);
        List<String> influxFloorFields = new ArrayList<>(2000);
        List<String> influxFloorValues = new ArrayList<>(2000);
        List<Map<String, String>> influxFloorTags = new ArrayList<>(2000);

        for (DeviceMessage data : list) {
            if (data == null) {
                continue;
            }
            String mqttClientId = data.getMqtt_client_id();
            List<DeviceContent> contentList = data.getContent();
            if (contentList == null || contentList.size() == 0) {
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

            Map<String, String> map = new HashMap<>(1);
            for (DeviceContent content : contentList) {
                String meter = content.getMeter();
                if (CommonUtil.containsChinese(meter)) {
                    //log.warn("influxDB-IOT数据入库设备名称包含非法字符 设备名：'{}'", meter);
                    continue;
                }
                String time = content.getTime();
                String paramName = content.getParamName();
                if (CommonUtil.containsChinese(paramName)) {
                    //log.warn("influxDB-IOT数据入库参数名包含非法字符 参数名：'{}'", paramName);
                    continue;
                }
                long timeMillis = ConvertUtil.roundFive(time);
                String value = content.getValue();
                //如果值长度大于25位，不合理数据，不保存
                if (!CommonUtil.checkIsFloat(value) || value.length() > 40) {
                    //log.warn("influxDB-IOT数据入库包含非法数据 项目id:Pj{}, eqid:{},参数名:{}，值为:{}", gcId, meter, paramName, value);
                    continue;
                }
                JSONObject objJson = jsonObjectMap.get(meter);
                String floorTableName = "";
                if (objJson != null) {
                    floorTableName = getFloorObject(objJson, gcId);
                }
                if (StringUtils.isNotEmpty(value) && StringUtils.isNotEmpty(paramName)) {
                    influxTimes.add(timeMillis);
                    influxFields.add(paramName);
                    influxValues.add(value);
                    influxMeasurements.add("Pj" + gcId + "_" + meter);
                    //楼层下的设备环境品质数据
                    if (StringUtils.isNotEmpty(floorTableName)) {
                        influxFloorMeasurements.add(floorTableName);
                        influxFloorTimes.add(timeMillis);
                        influxFloorFields.add(paramName);
                        influxFloorValues.add(value);
                        map.put("equipment", meter);
                        map.put("classCode", objJson.getString("classCode"));
                        influxFloorTags.add(map);
                    }
                }
            }
        }
        log.warn("influxDB-组装处理influxDB数据量是：{}，耗时：{}", influxMeasurements.size(), (System.currentTimeMillis() - l0) / 1000.0);

        //批量插入influxdb
        if (influxMeasurements.size() > 0) {
            try {
                double l1 = System.currentTimeMillis();
                influxDBTemplate.insertBatch(influxMeasurements, influxTimes, influxFields, influxValues);
                log.warn("influxDB-批量插入influxDB成功的数据量是：{}，耗时：{}", influxMeasurements.size(), (System.currentTimeMillis() - l1) / 1000.0);
            } catch (Exception e) {
                log.error("influxDB-批量插入influxDB失败", e);
            }
        }
        //楼层下的设备环境品质数据
        if (influxFloorMeasurements.size() > 0) {
            try {
                double l1 = System.currentTimeMillis();
                influxDBTemplate.insertBatch(influxFloorMeasurements, influxFloorTimes, influxFloorTags, influxFloorFields, influxFloorValues);
                log.warn("influxDB-批量插入influxDB-floor成功的数据量是：{}，耗时：{}", influxFloorMeasurements.size(), (System.currentTimeMillis() - l1) / 1000.0);
            } catch (Exception e) {
                log.error("influxDB-批量插入influxDB-floor失败", e);
            }
        }

    }

    /**
     * 楼层下的环境品质数据表名
     *
     * @param objJson
     * @param projectId
     * @return
     */
    public String getFloorObject(JSONObject objJson, String projectId) {
        String floorTable = "";
        //环境品质需算楼层平均温度 单独处理
        if (objJson != null && objJson.size() > 0) {
            String floorId = objJson.getString("floorId");
            if (StringUtils.isNotEmpty(floorId)) {
                floorTable = "Pj" + projectId + "_" + floorId;
            }
        }
        return floorTable;
    }

    /***
     *
     * @param
     * @return
     * @Description 环境品质 楼层温度曲线
     * @throws Exception
     */
    @PostConstruct
    public void queryAllObject() {
        Map<String, JSONObject> tempJsonObjectMap = new HashMap<>(16);
        String[] split = projectId.split("#");
        for (String id : split) {
            try {
                DmpInParam param = new DmpInParam();
                JSONObject criteria = new JSONObject();
                JSONObject jsonObject = new JSONObject();
                jsonObject.put("classCode", "TPS");
                criteria.put("criteria", jsonObject);
                param.setProjectId(id);
                param.setCondition(criteria);
                JSONArray temperature = dmpFeignClient.listObjectDataFeign(param).getData();
                if (!CollectionUtils.isEmpty(temperature)) {
                    for (Object object : temperature) {
                        JSONObject ObjectInfo = (JSONObject) JSON.toJSON(object);
                        tempJsonObjectMap.put(ObjectInfo.getString("id"), ObjectInfo);
                    }
                }
                jsonObject.put("classCode", "RHS");
                criteria.put("criteria", jsonObject);
                param.setCondition(criteria);
                JSONArray humidity = dmpFeignClient.listObjectDataFeign(param).getData();
                if (!CollectionUtils.isEmpty(humidity)) {
                    for (Object object : humidity) {
                        JSONObject ObjectInfo = (JSONObject) JSON.toJSON(object);
                        tempJsonObjectMap.put(ObjectInfo.getString("id"), ObjectInfo);
                    }
                }
                jsonObject.put("classCode", "COS");
                criteria.put("criteria", jsonObject);
                param.setCondition(criteria);
                JSONArray co = dmpFeignClient.listObjectDataFeign(param).getData();
                if (!CollectionUtils.isEmpty(co)) {
                    for (Object object : co) {
                        JSONObject ObjectInfo = (JSONObject) JSON.toJSON(object);
                        tempJsonObjectMap.put(ObjectInfo.getString("id"), ObjectInfo);
                    }
                }
                jsonObject.put("classCode", "CO2S");
                criteria.put("criteria", jsonObject);
                param.setCondition(criteria);
                JSONArray co2 = dmpFeignClient.listObjectDataFeign(param).getData();
                if (!CollectionUtils.isEmpty(co2)) {
                    for (Object object : co2) {
                        JSONObject ObjectInfo = (JSONObject) JSON.toJSON(object);
                        tempJsonObjectMap.put(ObjectInfo.getString("id"), ObjectInfo);
                    }
                }
                jsonObject.put("classCode", "LXS");
                criteria.put("criteria", jsonObject);
                param.setCondition(criteria);
                JSONArray illuminance = dmpFeignClient.listObjectDataFeign(param).getData();
                if (!CollectionUtils.isEmpty(illuminance)) {
                    for (Object object : illuminance) {
                        JSONObject ObjectInfo = (JSONObject) JSON.toJSON(object);
                        tempJsonObjectMap.put(ObjectInfo.getString("id"), ObjectInfo);
                    }
                }
            } catch (Exception e) {
                log.error("加载环境品质设备出现异常", e);
            }
        }
        jsonObjectMap = tempJsonObjectMap;
    }

}
