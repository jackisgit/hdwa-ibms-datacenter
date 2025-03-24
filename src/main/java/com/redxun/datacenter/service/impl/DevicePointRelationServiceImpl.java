package com.redxun.datacenter.service.impl;

import com.alibaba.fastjson.JSONArray;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.redxun.datacenter.entity.DevicePointContainer;
import com.redxun.datacenter.entity.DevicePointRelation;
import com.redxun.datacenter.mapper.DevicePointRelationMapper;
import com.redxun.datacenter.service.DevicePointRelationService;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.*;

@Slf4j
@Service
public class DevicePointRelationServiceImpl extends ServiceImpl<DevicePointRelationMapper, DevicePointRelation> implements DevicePointRelationService {

    @Resource
    RedisTemplate<String, String> redisTemplate;

    @Override
    public synchronized List<DevicePointRelation> selectList() {
        if (DevicePointContainer.devicePointList.size() < 1) {
            DevicePointContainer.devicePointList = baseMapper.selectList(new QueryWrapper<>());
            redisTemplate.opsForValue().set("DEVICE_POINT_RELATION", JSONArray.toJSONString(DevicePointContainer.devicePointList));
        }
        return DevicePointContainer.devicePointList;
    }

    /**
     * 重新加载缓存
     *
     * @return
     */
    public List<DevicePointRelation> loadDevicePointRelCache() {
        DevicePointContainer.devicePointList = baseMapper.selectList(new QueryWrapper<>());
        redisTemplate.opsForValue().set("DEVICE_POINT_RELATION", JSONArray.toJSONString(DevicePointContainer.devicePointList));
        return DevicePointContainer.devicePointList;
    }


    /**
     * 点位编码映射
     * key: 设备编码_点位编码(慧云)
     * value: 点位编码(信科)_是否必传
     */
    @Override
    public Map<String, List<String>> queryPointCodeRelationMap(String deviceCode) {
        Map<String, List<String>> result = new HashMap<>(16);
        if (DevicePointContainer.devicePointList.size() < 1) {
            selectList();
        }
        List<DevicePointRelation> list = DevicePointContainer.devicePointList;

        if (StringUtils.isNotBlank(deviceCode)) {
            list.removeIf(l -> !Objects.equals(l.getDeviceCodeHy(), deviceCode));
        }
        list.forEach(data -> {
            String key = data.getDeviceCodeHy() + "_" + data.getPointCodeHy();
            String value = data.getPointCodeXk() + "_" + data.getRequiredType();
            if (result.get(key) == null) {
                result.put(key, new ArrayList<String>() {{
                    add(value);
                }});
            } else {
                result.get(key).add(value);
            }
        });
        return result;
    }

    /**
     * 点位值
     * key: 点位编码(信科)
     * value: 字典值_是否必传
     */
    @Override
    public Map<String, String> queryPointValueMap(String deviceCode) {
        Map<String, String> result = new HashMap<>(16);
        if (DevicePointContainer.devicePointList.size() < 1) {
            selectList();
        }
        List<DevicePointRelation> list = DevicePointContainer.devicePointList;
        if (StringUtils.isNotBlank(deviceCode)) {
            list.removeIf(l -> !Objects.equals(l.getDeviceCodeHy(), deviceCode));
        }
        list.forEach(data -> {
            result.put(data.getPointCodeXk(), data.getDictValue() + "_" + data.getRequiredType());
        });
        return result;
    }

    /**
     * 设备类型编码
     *
     * @return
     */
    public Map<String, String> deviceTypeCodeMap() {
        Map<String, String> result = new HashMap<>(16);
        if (DevicePointContainer.devicePointList.size() < 1) {
            selectList();
        }
        DevicePointContainer.devicePointList.forEach(data -> {
            result.put(data.getDeviceCodeHy(), data.getDeviceTypeCode());
        });
        return result;
    }

/*
    public synchronized List<DevicePointRelation> getNewList() {
        List<DevicePointRelation> newList = new ArrayList<>();
        newList.addAll(DevicePointContainer.devicePointList);
        return newList;
    }*/

}