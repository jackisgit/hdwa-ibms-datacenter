package com.redxun.datacenter.influx.sync;

import cn.hutool.core.collection.CollectionUtil;
import cn.hutool.json.JSONUtil;
import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.parser.Feature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.redxun.core.entity.DmpInParam;
import com.redxun.core.entity.DmpResult;
import com.redxun.core.feign.ConfigFeignClient;
import com.redxun.core.feign.DmpFeignClient;
import com.redxun.datacenter.config.IotdbConfig;
import com.redxun.datacenter.config.KafkaProducer;
import com.redxun.datacenter.dto.ObjectInfoDTO;
import com.redxun.datacenter.entity.BigDataDevice;
import com.redxun.datacenter.influx.service.InfluxDBService;
import com.redxun.datacenter.service.DevicePointRelationService;
import com.redxun.datacenter.util.ConvertUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.isession.pool.SessionDataSetWrapper;
import org.apache.iotdb.session.pool.SessionPool;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.context.config.annotation.RefreshScope;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.CollectionUtils;

import javax.annotation.Resource;
import java.util.*;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.stream.Collectors;

/**
 * @Description influxDB数据推送服务
 * @Author abao
 * @Date 2024/11/05
 */
@Slf4j
@Service
@RefreshScope
public class InfluxDBPushService {

    @Autowired
    KafkaProducer kafkaProducer;

    @Autowired
    private DevicePointRelationService devicePointRelationService;

    @Autowired
    ConfigFeignClient configFeignClient;

    @Autowired
    DmpFeignClient dmpFeignClient;

    @Autowired
    RedisTemplate redisTemplate;

    @Autowired
    private IotdbConfig iotdbConfig;

    @Resource
    private ThreadPoolExecutor dmpThreadPoolExecutor;

    private final String groupCode = "WD";

    @Value("${data.projectId}")
    private String projectIds;

    @Autowired
    private InfluxDBService influxDBService;


    /***
     * @description 公共照明、夜景照明
     * @throws Exception
     */
    public void syncZm() {
        Map<String, String> deviceTypeCodeMap = devicePointRelationService.deviceTypeCodeMap();
        //获取项目id
        Map<String, String> projectMap = configFeignClient.getProjectRelationMap();
        projectMap.forEach((projectId, wdProjectid) -> {
            dmpThreadPoolExecutor.execute(() -> {
                long l = System.currentTimeMillis();
                if (!projectIds.contains(projectId)) {
                    return;
                }
                log.warn("------------------广场:{},开始Zm数据上传--------------------", projectId);
                try {
                    // 查询广场下所有设备点位数据
                    Map<String, Map<String, String>> objectDataMap = queryObjectDataMap(projectId);
//                    for (String eqid : objectDataMap.keySet()) {
//                        log.warn("广场:{},查询出ZM设备数据:{}", projectId, eqid);
//                    }
                    //获取公共照明、夜景照明下所有设备
                    List<ObjectInfoDTO> deviceListZm = this.queryEquipByClassCode(groupCode, projectId, "SELT");
                    List<ObjectInfoDTO> deviceListYjzm = this.queryEquipByClassCode(groupCode, projectId, "SEYJ");
                    deviceListZm.addAll(deviceListYjzm);
                    log.warn("广场:{},获取Zm设备数据:{}", projectId, JSONObject.toJSONString(deviceListZm.stream().map(ObjectInfoDTO::getId).collect(Collectors.toList())));

                    for (ObjectInfoDTO infoDTO : deviceListZm) {
                        BigDataDevice bigDataDevice = perfectBaseData(infoDTO, projectId, wdProjectid, deviceTypeCodeMap, null);
                        if (bigDataDevice == null) {
                            continue;
                        }
                        JSONObject jsonData = queryData(projectId, infoDTO, null, objectDataMap);
                        if (jsonData != null && jsonData.size() > 0) {
                            bigDataDevice.setData(jsonData);
                            String json = new ObjectMapper().writeValueAsString(bigDataDevice);
                            kafkaProducer.send(JSONObject.parseObject(json, Feature.OrderedField));
                            log.warn("推送DMP syncZm数据:{}", JSONObject.parseObject(json, Feature.OrderedField));
                        }
                    }
                    log.warn("+++++++++++++++++++广场:{},Zm数据上传耗时:{}秒+++++++++++++++++++", projectId, (System.currentTimeMillis() - l) / 1000.0);
                } catch (Exception e) {
                    log.error("广场:{},Zm数据上传异常", projectId, e);
                }
            });
        });
    }


    /**
     * 查询子系统下的设备
     *
     * @param groupCode
     * @param projectId
     * @param classCode
     * @return
     */
    public List<ObjectInfoDTO> querySubSystemList(String groupCode, String projectId, String classCode) {
        List<ObjectInfoDTO> result = new ArrayList<>();
        DmpInParam dmpInParam = new DmpInParam();
        dmpInParam.setGroupCode(groupCode);
        dmpInParam.setProjectId(projectId);
        JSONObject condition = new JSONObject();
        JSONObject criteria = new JSONObject();
        criteria.put("classCode", classCode);
        condition.put("criteria", criteria);
        dmpInParam.setCondition(condition);
        DmpResult<JSONArray> dmpResult = dmpFeignClient.listObjectDataFeign(dmpInParam);
        if (dmpResult != null && !CollectionUtils.isEmpty(dmpResult.getData())) {
            JSONArray objArr = dmpResult.getData();
            for (int i = 0; i < objArr.size(); i++) {
                JSONObject obj = objArr.getJSONObject(i);
                String jsonStr = JSON.toJSONString(obj);
                if (StringUtils.isNotBlank(jsonStr)) {
                    result.add(changeToObjectInfoDTO(obj));
                }
            }
        }
        return result;
    }

    /**
     * 查询设备
     *
     * @param groupCode
     * @param projectId
     * @param classCode
     * @return
     */
    public List<ObjectInfoDTO> queryEquipByClassCode(String groupCode, String projectId, String classCode) {
        List<ObjectInfoDTO> result = new ArrayList<>();
        DmpInParam dmpInParam = new DmpInParam();
        dmpInParam.setGroupCode(groupCode);
        dmpInParam.setProjectId(projectId);
        JSONObject condition = new JSONObject();
        JSONObject criteria = new JSONObject();
        criteria.put("classCode", classCode);
        condition.put("criteria", criteria);
        dmpInParam.setCondition(condition);
        DmpResult<JSONArray> dmpResult = dmpFeignClient.listObjectDataFeign(dmpInParam);
        log.warn("广场:{},classCode:{},DMP返回数据:{}", projectId, classCode, JSONObject.toJSONString(dmpResult));

        if (dmpResult != null && !CollectionUtils.isEmpty(dmpResult.getData())) {
            JSONArray objArr = dmpResult.getData();
            for (int i = 0; i < objArr.size(); i++) {
                JSONObject obj = objArr.getJSONObject(i);
                criteria = new JSONObject();
                criteria.put("所属系统-id", obj.getString("id"));
                criteria.put("objType", "equipment");
                condition.put("criteria", criteria);
                dmpInParam.setCondition(condition);
                result.addAll(changeToObjectInfoDTOList(dmpFeignClient.listObjectDataFeign(dmpInParam)));
            }
        }
        log.warn("广场:{},classCode:{},DMP返回数据1:{}", projectId, classCode, JSONObject.toJSONString(result));

        return result;
    }


    public List<ObjectInfoDTO> changeToObjectInfoDTOList(DmpResult<JSONArray> deviceList) {
        List<ObjectInfoDTO> objectInfoDTOList = new ArrayList<>();
        if (deviceList != null && deviceList.getData().size() > 0) {
            JSONArray objArr = deviceList.getData();

            for (int i = 0; i < objArr.size(); i++) {
                JSONObject obj = objArr.getJSONObject(i);
                objectInfoDTOList.add(changeToObjectInfoDTO(obj));
            }
            return objectInfoDTOList;
        }
        return objectInfoDTOList;
    }

    public ObjectInfoDTO changeToObjectInfoDTO(JSONObject obj) {
        ObjectInfoDTO dto = new ObjectInfoDTO();
        dto.setId(obj.getString("id"));
        dto.setName(obj.getString("aliasName"));
        dto.setClassCode(obj.getString("classCode"));
        dto.setLocalId(obj.getString("localId"));
        dto.setLocalName(obj.getString("localName"));
        dto.setWdHuiyunbendibianma(obj.getString("wD_huiyunbendibianma"));
        dto.setWdHuiyunbendimingcheng(obj.getString("wD_huiyunbendimingcheng"));
        return dto;
    }


    public synchronized BigDataDevice perfectBaseData(ObjectInfoDTO info, String projectId, String wdProjectId, Map<String, String> deviceTypeCodeMap, String deviceType) {
        if (StringUtils.isBlank(deviceType)) {
            //设备类型编码
            String classCode = info.getClassCode();
            // 不包含的设备类型进行过滤
            if (CollectionUtil.isNotEmpty(deviceTypeCodeMap) && StringUtils.isBlank(deviceTypeCodeMap.get(classCode))) {
                log.warn("广场:{},设备类型{}不存在,info:{}", projectId, classCode, JSONUtil.toJsonStr(info));
                return null;
            }
            deviceType = deviceTypeCodeMap.get(classCode);
        }
        String uuid = UUID.randomUUID().toString().replaceAll("-", "");
        return BigDataDevice.builder().msgID(uuid).sendTime(ConvertUtil.getNewDateTime()).buildingCode(wdProjectId).msgType("DEVRUN").version("v2.0").batchNo(getNo(projectId)).operationTime(ConvertUtil.getNewDateTime()).deviceUID(info.getId()).deviceCnName(StringUtils.isBlank(deviceType) ? info.getWdHuiyunbendimingcheng() : info.getLocalName()).deviceType(deviceType).build();
    }

    public String getNo(String projectId) {
        String redisKey = "deviceReal_uniqueNo_" + projectId;
        Long increment = redisTemplate.opsForValue().increment(redisKey);
        if (increment == null) {
            throw new RuntimeException("redis命令执行失败");
        }
        return increment.toString();
    }


    public Map<String, Map<String, String>> queryObjectDataMap(String projectId) {
        long l = System.currentTimeMillis();
        Map<String, Map<String, String>> objectDataMap = new HashMap<>(2);
        SessionPool sessionPool = iotdbConfig.getSessionPool();
        String sql = "select last* from root.wanda." + projectId + ".*";
        try (SessionDataSetWrapper sessionDataSetWrapper = sessionPool.executeQueryStatement(sql)) {
            SessionDataSet.DataIterator iterator = sessionDataSetWrapper.iterator();
            while (iterator.next()) {
                String code = iterator.getString("Timeseries");
                if (code.split("\\.").length == 5) {
                    // 设备id
                    String objectId = code.split("\\.")[3];
                    // 点位编码
                    String property = code.split("\\.")[4];
                    // 点位值
                    String value = iterator.getString("Value");
                    Map<String, String> dataMap = objectDataMap.get(objectId);
                    if (CollectionUtil.isEmpty(dataMap)) {
                        dataMap = new HashMap<>(16);
                    }
                    dataMap.put(property, value);
                    objectDataMap.put(objectId, dataMap);
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
        log.info("广场:{},设备点位数据总耗时:{}秒, 共{}条", projectId, (System.currentTimeMillis() - l) / 1000.0, objectDataMap.size());
        return objectDataMap;
    }

    public JSONObject queryData(String projectId, ObjectInfoDTO info, String deviceCode, Map<String, Map<String, String>> objectDataMap) {
        JSONObject jsonData = new JSONObject();
        try {
            if (StringUtils.isBlank(deviceCode)) {
                deviceCode = info.getClassCode();
            }
            // 查询点位编码映射
            Map<String, List<String>> pointCodeRelationMap = devicePointRelationService.queryPointCodeRelationMap(deviceCode);
            if (CollectionUtil.isEmpty(pointCodeRelationMap)) {
                return null;
            }
            Map<String, String> pointValueMap = devicePointRelationService.queryPointValueMap(deviceCode);
            // 获取设备下点位数据
            Map<String, String> dataMap = objectDataMap.get(info.getId());
            if (CollectionUtil.isNotEmpty(dataMap)) {
                for (Map.Entry<String, String> entry : dataMap.entrySet()) {
                    // 点位编码
                    String property = entry.getKey();
                    // 点位值
                    String value = entry.getValue();
                    List<String> pointCodeList = pointCodeRelationMap.get(deviceCode + "_" + property);
                    if (CollectionUtil.isNotEmpty(pointCodeList)) {
                        for (String s : pointCodeList) {
                            String pointCodeXk = s.substring(0, s.lastIndexOf("_"));
                            String requiredType = s.substring(s.lastIndexOf("_") + 1);
                            String pointValue = pointValueMap.get(pointCodeXk);
                            String dictValue = pointValue.substring(0, pointValue.indexOf("_"));
                            jsonData.put(pointCodeXk, getPointValue(property, value, dictValue, requiredType, projectId, pointCodeXk));
                        }
                    }
                }
            }

            pointValueMap.forEach((key, value) -> {
                if (jsonData.get(key) == null) {
                    // 特殊点位处理
                    if (Objects.equals(key, "SWP_LocalAutoStatus")) {
                        jsonData.put(key, "1.自动");
                    } else if (key.endsWith("IsolationSet")) {
                        jsonData.put(key, "0.正常");
                    } else if (key.endsWith("OnlineStatus")) {
                        jsonData.put(key, "1.在线");
                    } else {
                        String requiredType = value.substring(value.lastIndexOf("_") + 1);
                        if (Objects.equals(requiredType, "M")) {
                            jsonData.put(key, "NULL");
                        } else {
                            jsonData.put(key, "");
                        }
                    }
                }
            });
        } catch (Exception e) {
            e.printStackTrace();
        }
        return jsonData;
    }

    /**
     * 获取点位值
     *
     * @param property     慧云点位编码
     * @param value        慧云点位值
     * @param dictValue    字典值
     * @param requiredType 是否必传
     * @return
     */
    private String getPointValue(String property, String value, String dictValue, String requiredType, String projectId, String pointCodeXk) {
        if (StringUtils.isBlank(value)) {
            return Objects.equals(requiredType, "M") ? "NULL" : "";
        } else {
            if (StringUtils.isNotBlank(dictValue) && !"null".equalsIgnoreCase(dictValue)) {
                value = value.substring(0, value.length() - 2);
                // 特殊点位处理
                switch (property) {
                    case "seasonChangeSet":
                        return Objects.equals(value, "0") ? "3.冬季" : (Objects.equals(value, "1") ? "1.夏季" : "2.换热季");
                    case "openStatus":
                        return Objects.equals(value, "2") ? "0.关闭" : "1.开启";
                    default:
                        if (Objects.equals(projectId, "Pj4401830001") &&
                                (Objects.equals(pointCodeXk, "FAU_BAIBMSCtrlStatus")
                                        || Objects.equals(pointCodeXk, "SAF_BAIBMSCtrlStatus")
                                        || Objects.equals(pointCodeXk, "DEAF_BAIBMSCtrlStatus")
                                        || Objects.equals(pointCodeXk, "EWAC_BAIBMSCtrlStatus"))) {
                            if (Objects.equals(value, "1") || Objects.equals(value, "2")) {
                                return "0.BA控制";
                            } else if (Objects.equals(value, "3")) {
                                return "1.慧云控制";
                            }
                        } else if (Objects.equals(projectId, "Pj3505030030") && Objects.equals(pointCodeXk, "CCS_BAIBMSCtrlStatus")) {
                            if (Objects.equals(value, "1")) {
                                return "0.BA控制";
                            } else if (Objects.equals(value, "2") || Objects.equals(value, "3")) {
                                return "1.慧云控制";
                            }
                        }
                        String[] valueArr = dictValue.split(" ");
                        for (String v : valueArr) {
                            if (Objects.equals(v.substring(0, 1), value)) {
                                return v;
                            }
                        }
                }
                return "";
            }
        }
        return value;
    }


    /**
     * 拼接dmp数据
     *
     * @param projectId
     * @param info
     * @param deviceCode
     * @param dataMap
     * @return
     */
    public JSONObject getDmpData(String projectId, ObjectInfoDTO info, String deviceCode, Map<String, String> dataMap) {
        JSONObject jsonData = new JSONObject();
        try {
            if (StringUtils.isBlank(deviceCode)) {
                deviceCode = info.getClassCode();
            }
            // 查询点位编码映射
            Map<String, List<String>> pointCodeRelationMap = devicePointRelationService.queryPointCodeRelationMap(deviceCode);
            if (CollectionUtil.isEmpty(pointCodeRelationMap)) {
                return null;
            }
            Map<String, String> pointValueMap = devicePointRelationService.queryPointValueMap(deviceCode);
            // 获取设备下点位数据
            for (Map.Entry<String, String> entry : dataMap.entrySet()) {
                // 点位编码
                String property = entry.getKey().replace("last_", "");
                if ("time".equals(property)) {
                    continue;
                }
                // 点位值
                String value = entry.getValue();
                List<String> pointCodeList = pointCodeRelationMap.get(deviceCode + "_" + property);
                if (CollectionUtil.isNotEmpty(pointCodeList)) {
                    for (String s : pointCodeList) {
                        String pointCodeXk = s.substring(0, s.lastIndexOf("_"));
                        String requiredType = s.substring(s.lastIndexOf("_") + 1);
                        String pointValue = pointValueMap.get(pointCodeXk);
                        String dictValue = pointValue.substring(0, pointValue.indexOf("_"));
                        jsonData.put(pointCodeXk, getPointValue(property, value, dictValue, requiredType, projectId, pointCodeXk));
                    }
                }
            }

            pointValueMap.forEach((key, value) -> {
                if (jsonData.get(key) == null) {
                    // 特殊点位处理
                    if (Objects.equals(key, "SWP_LocalAutoStatus")) {
                        jsonData.put(key, "1.自动");
                    } else if (key.endsWith("IsolationSet")) {
                        jsonData.put(key, "0.正常");
                    } else if (key.endsWith("OnlineStatus")) {
                        jsonData.put(key, "1.在线");
                    } else {
                        String requiredType = value.substring(value.lastIndexOf("_") + 1);
                        if (Objects.equals(requiredType, "M")) {
                            jsonData.put(key, "NULL");
                        } else {
                            jsonData.put(key, "");
                        }
                    }
                }
            });
        } catch (Exception e) {
            log.error("匹配数据出现异常", e);
        }
        return jsonData;
    }

}