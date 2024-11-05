package com.redxun.datacenter.service;


import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.redxun.core.entity.DmpInParam;
import com.redxun.core.entity.ProjectDeviceDto;
import com.redxun.core.entity.ProjectPointDto;
import com.redxun.core.feign.DmpFeignClient;
import com.redxun.datacenter.config.IotdbConfig;
import com.redxun.datacenter.constant.Constant;
import com.redxun.datacenter.entity.DeviceContent;
import com.redxun.datacenter.entity.DeviceMessage;
import com.redxun.datacenter.influx.service.InfluxDBTemplate;
import com.redxun.datacenter.util.CommonUtil;
import com.redxun.datacenter.util.ConvertUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.isession.pool.SessionDataSetWrapper;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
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
public class DeviceIotdbDataService {
    @Autowired
    IotdbConfig iotdbConfig;

    private Map<String, JSONObject> jsonObjectMap = new HashMap<>();

    @Value("${data.projectId}")
    private String projectId;

    @Value("${iotdb.isUse}")
    private Boolean isUseIotDB;

    @Value("${influxdb.isUse}")
    private Boolean isUseInfluxDB;

    @Autowired
    private DmpFeignClient dmpFeignClient;

    @Autowired
    private InfluxDBTemplate influxDBTemplate;

    /**
     * @param data
     * @throws Exception
     * @Description 插入iot数据库
     */
    public void saveDeviceDataToIotdb(DeviceMessage data) throws Exception {
        if (data != null) {
            String mqttClientId = data.getMqtt_client_id();
            List<DeviceContent> contentList = data.getContent();
            String[] mqttSplit = mqttClientId.split("-");
            if (mqttSplit.length > 3) {
                String gcId = mqttSplit[2];
                if (projectId.contains(gcId)) {
                    List<String> measurements = new ArrayList<>();
                    List<String> measurementsValue = new ArrayList<>();
                    if (contentList != null && contentList.size() > 0) {
                        for (DeviceContent content : contentList) {
                            String meter = content.getMeter();
                            String time = content.getTime();
                            String paramName = content.getParamName();
                            if (CommonUtil.containsChinese(paramName)) {
                                log.info("iotdb数据入库包含中文 参数名：{}", paramName);
                                continue;
                            }
                            long timeMillis = ConvertUtil.roundFive(time);
                            String value = content.getValue();
                            JSONObject objJson = jsonObjectMap.get(meter);
                            String otsTableName = "";
                            if (objJson != null) {
                                otsTableName = queryObject(objJson, gcId, meter);
                            }
                            if (StringUtils.isNotEmpty(value) && StringUtils.isNotEmpty(paramName)) {
                                measurements.add(paramName);
                                measurementsValue.add(value);
                                //根节点+存储组+广场ID+设备+功能仪表号
                                String tableName = Constant.IOTDB_ROOT + "." + Constant.IOTDB_GROUP + ".Pj" + gcId + "." + meter;
                                try {
                                    iotdbConfig.getSessionPool().insertRecord(tableName, timeMillis, measurements, measurementsValue);
                                    if (StringUtils.isNotEmpty(otsTableName)) {
                                        iotdbConfig.getSessionPool().insertRecord(otsTableName, timeMillis, measurements, measurementsValue);
                                    }
                                } catch (Exception e) {
                                    e.printStackTrace();
                                    log.info("iotdb数据入库异常：tableName:[{}], measurements:[{}], values:[{}]", tableName, measurements, measurementsValue);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /**
     * @param list
     * @Description:批量插入iotdb
     * @author cgd
     * @date 2023/5/8 8:20 AM
     */
    public void batchSaveDeviceDataToIotdb(List<DeviceMessage> list) throws Exception {
        List<String> deviceIds = new ArrayList<>(2000);
        List<Long> times = new ArrayList<>(2000);
        List<List<String>> measurementsList = new ArrayList<>(2000);
        List<List<String>> valuesList = new ArrayList<>(2000);
        List<String> otsDeviceIds = new ArrayList<>(2000);
        List<Long> otsTimes = new ArrayList<>(2000);
        List<List<String>> otsMeasurementsList = new ArrayList<>(2000);
        List<List<String>> otsValuesList = new ArrayList<>(2000);

        //influxDB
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

            List<String> measurements = new ArrayList<>();
            List<String> measurementsValue = new ArrayList<>();
            Map<String, String> map = new HashMap<>(1);

            for (DeviceContent content : contentList) {
                String meter = content.getMeter();
                if (CommonUtil.containsChinese(meter)) {
                    log.info("iotdb数据入库设备名称包含非法字符 设备名：'{}'", meter);
                    continue;
                }
                String time = content.getTime();
                String paramName = content.getParamName();
                if (CommonUtil.containsChinese(paramName)) {
                    log.info("iotdb数据入库参数名包含非法字符 参数名：'{}'", paramName);
                    continue;
                }
                long timeMillis = ConvertUtil.roundFive(time);
                String value = content.getValue();
                //如果值长度大于25位，不合理数据，不保存
                if (!CommonUtil.checkIsFloat(value) || value.length() > 40) {
                    log.info("iotdb数据入库包含非法数据 项目id:Pj{}, eqid:{},参数名:{}，值为:{}", gcId, meter, paramName, value);
                    continue;
                }
                JSONObject objJson = jsonObjectMap.get(meter);
                String otsTableName = "";
                String floorTableName = "";
                if (objJson != null) {
                    otsTableName = queryObject(objJson, gcId, meter);

                    //influxDB
                    floorTableName = getFloorObject(objJson, gcId);
                }
                if (StringUtils.isNotEmpty(value) && StringUtils.isNotEmpty(paramName)) {
                    measurements.add(paramName);
                    measurementsValue.add(value);
                    //根节点+存储组+广场ID+设备+功能仪表号
                    String tableName = Constant.IOTDB_ROOT + "." + Constant.IOTDB_GROUP + ".Pj" + gcId + "." + meter;
                    deviceIds.add(tableName);
                    times.add(timeMillis);
                    measurementsList.add(measurements);
                    valuesList.add(measurementsValue);
                    if (StringUtils.isNotEmpty(otsTableName)) {
                        otsDeviceIds.add(otsTableName);
                        otsTimes.add(timeMillis);
                        otsMeasurementsList.add(measurements);
                        otsValuesList.add(measurementsValue);
                    }

                    //influxDB
                    influxTimes.add(timeMillis);
                    influxFields.add(paramName);
                    //value转为double保留两位小数点
                    influxValues.add(value);
                    influxMeasurements.add("Pj" + gcId + "_" + meter);
                    //楼层下的设备环境品质数据
                    if (StringUtils.isNotEmpty(floorTableName)) {
                        influxFloorMeasurements.add(floorTableName);
                        influxFloorTimes.add(timeMillis);
                        influxFloorFields.add(paramName);
                        influxFloorValues.add(value);
                        map.put("equipment", meter);
                        influxFloorTags.add(map);
                    }
                }
            }
        }
        if (deviceIds.size() > 0) {
            if (isUseIotDB) {
                try {
                    iotdbConfig.getSessionPool().insertRecords(deviceIds, times, measurementsList, valuesList);
                    log.warn("批量插入iotdb成功的数据量是：{}", deviceIds.size());
                } catch (Exception e) {
                    log.error("批量插入iotdb失败：{}，插入的deviceIds:{},measurementsList:{},valuesList:{}", e.getMessage(), deviceIds, measurementsList, valuesList);
                }
            }
        }
        if (otsDeviceIds.size() > 0) {
            if (isUseIotDB) {
                try {
                    iotdbConfig.getSessionPool().insertRecords(otsDeviceIds, otsTimes, otsMeasurementsList, otsValuesList);
                    log.warn("批量插入ots-iotdb成功的数据量是：{}", otsDeviceIds.size());
                } catch (Exception e) {
                    log.error("批量插入ots-iotd失败", e);
                }
            }
        }

        //批量插入influxdb
        if (influxMeasurements.size() > 0) {
            if (isUseInfluxDB) {
                try {
                    influxDBTemplate.insertBatch(influxMeasurements, influxTimes, influxFields, influxValues, 0);
                    log.warn("批量插入influxDB成功的数据量是：{}", deviceIds.size());
                } catch (Exception e) {
                    log.error("批量插入influxDB失败", e);
                }
            }
        }
        //楼层下的设备环境品质数据
        if (influxFloorMeasurements.size() > 0) {
            if (isUseInfluxDB) {
                try {
                    influxDBTemplate.insertBatch(influxFloorMeasurements, influxFloorTimes, influxFloorTags, influxFloorFields, influxFloorValues, 2);
                    log.warn("批量插入influxDB-floor成功的数据量是：{}", deviceIds.size());
                } catch (Exception e) {
                    log.error("批量插入influxDB-floor失败", e);
                }
            }
        }


    }


    /**
     * 环境品质需算楼层平均温度 单独处理
     *
     * @param objJson
     * @param gcId
     * @param objectId
     * @return
     */
    public String queryObject(JSONObject objJson, String gcId, String objectId) {
        String otsTableName = "";
        if (objJson != null && objJson.size() > 0) {
            String classCode = objJson.getString("classCode");
            String floorId = objJson.getString("floorId");
            if (StringUtils.isNotEmpty(classCode) && StringUtils.isNotEmpty(floorId)) {
                otsTableName = Constant.IOTDB_ROOT
                        + "." + Constant.IOTDB_GROUP
                        + ".Pj" + gcId
                        + "." + classCode
                        + "." + floorId
                        + "." + objectId;
            }
        }
        return otsTableName;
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

    /**
     * @param projectDeviceDto
     * @return java.util.List<com.redxun.datacenter.dto.ProjectPointDto>
     * @Description:根据设备点位批量查询实时值
     * @author cgd
     * @date 2023/8/14 7:25 PM
     */
    public List<ProjectPointDto> findDevicePointList(ProjectDeviceDto projectDeviceDto) {
        List<String> pathList = new ArrayList<>();
        String pointPre = "root.wanda." + projectDeviceDto.getProjectId() + ".";
        for (ProjectPointDto pointDto : projectDeviceDto.getData()) {
            String path = pointPre + pointDto.getObjectId() + "." + pointDto.getInfoCode();
            pathList.add(path);
            pointDto.setPath(path);
        }
        try (SessionDataSetWrapper sessionDataSetWrapper = iotdbConfig.getSessionPool().executeLastDataQuery(pathList)) {
            SessionDataSet.DataIterator iterator = sessionDataSetWrapper.iterator();
            while (iterator.next()) {
                for (ProjectPointDto pointDto : projectDeviceDto.getData()) {
                    if (pointDto.getPath().equals(iterator.getString("Timeseries"))) {
                        pointDto.setData(Float.parseFloat(iterator.getString("Value")));
                        break;
                    }
                }
            }
        } catch (StatementExecutionException | IoTDBConnectionException e) {
            throw new RuntimeException(e);
        }
        return projectDeviceDto.getData();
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
