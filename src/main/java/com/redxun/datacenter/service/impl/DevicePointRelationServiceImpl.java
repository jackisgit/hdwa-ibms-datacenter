package com.redxun.datacenter.service.impl;

import com.alibaba.fastjson.JSON;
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

}