package com.redxun.datacenter.influx.sync;

import cn.hutool.core.collection.CollectionUtil;
import cn.hutool.json.JSONUtil;
import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.redxun.core.entity.DmpInParam;
import com.redxun.core.entity.DmpResult;
import com.redxun.core.feign.DmpFeignClient;
import com.redxun.datacenter.dto.ObjectInfoDTO;
import com.redxun.datacenter.entity.BigDataDevice;
import com.redxun.datacenter.service.DevicePointRelationService;
import com.redxun.datacenter.util.ConvertUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.CollectionUtils;

import java.util.*;

/**
 * @Description influxDB数据推送服务
 * @Author abao
 * @Date 2024/11/05
 */
@Slf4j
@Service
public class InfluxDBPushService {

    @Autowired
    private DevicePointRelationService devicePointRelationService;

    @Autowired
    private DmpFeignClient dmpFeignClient;

    @Autowired
    private RedisTemplate redisTemplate;

    @Autowired
    private RedisTemplate<String, String> redisTemplateString;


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
        // 查询是否打印日志
        boolean isPrint = false;
        try {
            String value = redisTemplateString.opsForValue().get("pushDmpData-showDMPData");
            if (StringUtils.isNotBlank(value)) {
                isPrint = "true".equals(value);
            }
        } catch (Exception e) {
            log.error("查询日志打印状态失败", e);
        }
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
        if (isPrint) {
            log.warn("广场:{},classCode:{},DMP返回-系统数据:{}", projectId, classCode, JSONObject.toJSONString(dmpResult));
        } else {
            log.warn("广场:{},classCode:{},DMP返回-系统数据:{}", projectId, classCode, dmpResult.getData().size());
        }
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
        if (isPrint) {
            log.warn("广场:{},classCode:{},DMP返回-设备数据:{}", projectId, classCode, JSONObject.toJSONString(result));
        } else {
            log.warn("广场:{},classCode:{},DMP返回-设备数据:{}", projectId, classCode, result.size());
        }
        return result;
    }


    /**
     * 将设备列表转换为对象列表
     *
     * @param deviceList
     * @return
     */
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

    /**
     * 将设备信息转换为对象
     *
     * @param obj
     * @return
     */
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


    /**
     * 完善基础数据
     *
     * @param info
     * @param projectId
     * @param wdProjectId
     * @param deviceTypeCodeMap
     * @param deviceType
     * @return
     */
    public synchronized BigDataDevice perfectBaseData(ObjectInfoDTO info, String projectId, String wdProjectId, Map<String, String> deviceTypeCodeMap, String deviceType) {
        if (StringUtils.isBlank(deviceType)) {
            //设备类型编码
            String classCode = info.getClassCode();
            // 不包含的设备类型进行过滤
            if (CollectionUtil.isNotEmpty(deviceTypeCodeMap) && StringUtils.isBlank(deviceTypeCodeMap.get(classCode))) {
                //log.warn("广场:{},设备类型{}不存在,info:{}", projectId, classCode, JSONUtil.toJsonStr(info));
                return null;
            }
            deviceType = deviceTypeCodeMap.get(classCode);
        }
        String uuid = UUID.randomUUID().toString().replaceAll("-", "");
        return BigDataDevice.builder().msgID(uuid).sendTime(ConvertUtil.getNewDateTime()).buildingCode(wdProjectId).msgType("DEVRUN").version("v2.0").batchNo(getNo(projectId)).operationTime(ConvertUtil.getNewDateTime()).deviceUID(info.getId()).deviceCnName(StringUtils.isBlank(deviceType) ? info.getWdHuiyunbendimingcheng() : info.getLocalName()).deviceType(deviceType).build();
    }

    /**
     * 生成唯一批次号
     *
     * @param projectId
     * @return
     */
    public String getNo(String projectId) {
        String redisKey = "deviceReal_uniqueNo_" + projectId;
        Long increment = redisTemplate.opsForValue().increment(redisKey);
        if (increment == null) {
            throw new RuntimeException("redis命令执行失败");
        }
        return increment.toString();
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