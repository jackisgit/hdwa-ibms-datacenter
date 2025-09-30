package com.redxun.datacenter.influx.service;

import com.redxun.datacenter.influx.entity.InfluxDBQueryPageParam;
import com.redxun.datacenter.influx.entity.InfluxDBQueryParam;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * @author abao
 * @since 2024/10/24
 */
@Slf4j
@Service
public class InfluxDBService {

    @Autowired
    private InfluxDBTemplate influxDBTemplate;


    /**
     * 查询最后一条数据
     *
     * @param param
     * @return
     */
    public List<Map<String, String>> queryLastData(InfluxDBQueryParam param) {
        processingParam(param);
        // 拼接sql
        StringBuffer sql = new StringBuffer();
        sql.append("select ");
        // 点位
        if (param.getPointList() != null && param.getPointList().size() > 0) {
            param.getPointList().forEach(point -> sql.append("LAST(").append(point).append(") as ").append(point).append(","));
            //去掉最后的,
            sql.deleteCharAt(sql.length() - 1);
        } else if (StringUtils.isNotBlank(param.getPoint())) {
            sql.append("LAST(").append(param.getPoint()).append(") as ").append(param.getPoint());
        } else {
            sql.append("LAST(*)");
        }
        sql.append(" from ").append(param.getProjectId()).append("_").append(param.getObjectId());

        if (StringUtils.isNotBlank(param.getStartTime())) {
            sql.append(" where time>=").append(param.getStartTime());
        }
        if (StringUtils.isNotBlank(param.getEndTime())) {
            sql.append(" and time<=").append(param.getEndTime());
        }
        return processingData(param, sql);
    }


    /**
     * 查询推送DMP数据
     * @param param
     * @return
     */
    public List<Map<String, String>> queryPushDmpData(InfluxDBQueryParam param) {
        processingParamDmp(param);
        // 拼接sql
        StringBuffer sql = new StringBuffer();
        sql.append("select ");
        // 点位
        if (param.getPointList() != null && param.getPointList().size() > 0) {
            param.getPointList().forEach(point -> sql.append("LAST(").append(point).append(") as ").append(point).append(","));
            //去掉最后的,
            sql.deleteCharAt(sql.length() - 1);
        } else if (StringUtils.isNotBlank(param.getPoint())) {
            sql.append("LAST(").append(param.getPoint()).append(") as ").append(param.getPoint());
        } else {
            sql.append("LAST(*)");
        }
        sql.append(" from ").append(param.getProjectId()).append("_").append(param.getObjectId());

        if (StringUtils.isNotBlank(param.getStartTime())) {
            sql.append(" where time>=").append(param.getStartTime());
        }
        if (StringUtils.isNotBlank(param.getEndTime())) {
            sql.append(" and time<=").append(param.getEndTime());
        }
        return processingData(sql);
    }


    /**
     * 查询数据
     *
     * @param param
     * @return
     */
    public List<Map<String, String>> queryData(InfluxDBQueryParam param) {
        processingParam(param);
        // 拼接sql
        StringBuffer sql = new StringBuffer();
        sql.append("select ");

        // 点位
        if (param.getQueryType() == 1) {
            if (param.getPointList() != null && param.getPointList().size() > 0) {
                param.getPointList().forEach(point -> sql.append("LAST(").append(point).append(") as ").append(point).append(","));
                //去掉最后的,
                sql.deleteCharAt(sql.length() - 1);
            } else if (StringUtils.isNotBlank(param.getPoint())) {
                sql.append("LAST(").append(param.getPoint()).append(") as ").append(param.getPoint());
            } else {
                sql.append("LAST(*)");
            }
        } else if (param.getQueryType() == 0) {
            if (param.getPointList() != null && param.getPointList().size() > 0) {
                param.getPointList().forEach(point -> sql.append(point).append(","));
                //去掉最后的,
                sql.deleteCharAt(sql.length() - 1);
            } else if (StringUtils.isNotBlank(param.getPoint())) {
                sql.append(param.getPoint());
            } else {
                sql.append("*");
            }
        }

        sql.append(" from ").append(param.getProjectId()).append("_").append(param.getObjectId());
        sql.append(" where time>=").append(param.getStartTime());
        sql.append(" and time<=").append(param.getEndTime());

        if (param.getQueryType() == 1) {
            sql.append(" group by time(").append(param.getAvgTimeType()).append(") ");
            if (param.getFillType() == 1) {
                sql.append(" FILL(0)");
            } else if (param.getFillType() == 2) {
                sql.append(" FILL(previous)");
            }
        }

        sql.append(" order by time ").append(param.getSortWay());
        return processingData(param, sql);
    }


    /**
     * 分页查询数据
     *
     * @param param
     * @return
     */
    public Map<String, Object> queryDataPage(InfluxDBQueryPageParam param) {
        processingParam(param);
        // 拼接sql
        StringBuffer sql = new StringBuffer();
        sql.append("select ");
        // 点位
        if (param.getQueryType() == 1) {
            if (param.getPointList() != null && param.getPointList().size() > 0) {
                param.getPointList().forEach(point -> sql.append("LAST(").append(point).append(") as ").append(point).append(","));
                //去掉最后的,
                sql.deleteCharAt(sql.length() - 1);
            } else if (StringUtils.isNotBlank(param.getPoint())) {
                sql.append("LAST(").append(param.getPoint()).append(") as ").append(param.getPoint());
            } else {
                sql.append("LAST(*)");
            }
        } else if (param.getQueryType() == 0) {
            if (param.getPointList() != null && param.getPointList().size() > 0) {
                param.getPointList().forEach(point -> sql.append(point).append(","));
                //去掉最后的,
                sql.deleteCharAt(sql.length() - 1);
            } else if (StringUtils.isNotBlank(param.getPoint())) {
                sql.append(param.getPoint());
            } else {
                sql.append("*");
            }
        }

        sql.append(" from ").append(param.getProjectId()).append("_").append(param.getObjectId());
        sql.append(" where time>=").append(param.getStartTime());
        sql.append(" and time<=").append(param.getEndTime());

        if (param.getQueryType() == 1) {
            sql.append(" group by time(").append(param.getAvgTimeType()).append(") ");

            if (param.getFillType() == 1) {
                sql.append(" FILL(0)");
            } else if (param.getFillType() == 2) {
                sql.append(" FILL(previous)");
            }
        }

        sql.append(" order by time ").append(param.getSortWay());
        sql.append(" limit ").append(param.getPageSize()).append(" offset ").append((param.getPageNumber() - 1) * param.getPageSize());

        Map<String, Object> res = new HashMap<>(16);
        //加入返回分页参数
        res.put("pageSize", param.getPageSize());
        res.put("pageNumber", param.getPageNumber());
        List<Map<String, String>> resList = processingData(param, sql);
        res.put("list", resList);
        res.put("total", resList.size());
        return res;
    }


    /**
     * 查询平均数
     *
     * @param param
     * @return
     */
    public List<Map<String, String>> queryDataAvgGroupByTime(InfluxDBQueryParam param) {
        processingParam(param);
        // 拼接sql
        StringBuffer sql = new StringBuffer();
        sql.append("select ");

        if (param.getPointList() != null && param.getPointList().size() > 0) {
            param.getPointList().forEach(point -> sql.append("MEAN(\"").append(point).append("\") as ").append(point).append(","));
            //去掉最后的,
            sql.deleteCharAt(sql.length() - 1);
        } else if (StringUtils.isNotBlank(param.getPoint())) {
            sql.append("MEAN(\"").append(param.getPoint()).append("\") as ").append(param.getPoint());
        } else {
            sql.append("MEAN(*)");
        }
        sql.append(" from ").append(param.getProjectId()).append("_").append(param.getObjectId());
        sql.append(" where time>=").append(param.getStartTime());
        sql.append(" and time<=").append(param.getEndTime());
        sql.append(" group by time(").append(param.getAvgTimeType()).append(") ");
        if (param.getFillType() == 1) {
            sql.append(" FILL(0)");
        } else if (param.getFillType() == 2) {
            sql.append(" FILL(previous)");
        }
        sql.append(" order by time ").append(param.getSortWay());

        return processingData(param, sql);
    }

    /**
     * 查询停车时长统计
     *
     * @param param
     * @return
     */
    public Map<String, String> queryParkTime(InfluxDBQueryParam param) {
        processingParam(param);
        // 拼接sql
        StringBuffer sql = new StringBuffer();
        sql.append("select sum(isOccupy)*5");
        sql.append(" from ").append(param.getProjectId()).append("_").append(param.getObjectId());

        if (StringUtils.isNotBlank(param.getStartTime())) {
            sql.append(" where time>=").append(param.getStartTime());
        }
        if (StringUtils.isNotBlank(param.getEndTime())) {
            sql.append(" and time<=").append(param.getEndTime());
        }
        //log.warn("操作sql----{}", sql);
        List<Map<String, String>> res = processingData(param, sql);
        return res.size() == 0 ? new HashMap<>() : res.get(0);
    }


    /**
     * 查询数据操作
     *
     * @param StringBuffer
     * @return
     */
    private List<Map<String, String>> processingData(StringBuffer StringBuffer) {
        String sql = StringBuffer.toString();
        return influxDBTemplate.queryData(sql);
    }


    /**
     * 查询数据操作
     *
     * @param param
     * @param StringBuffer
     * @return
     */
    private List<Map<String, String>> processingData(InfluxDBQueryParam param, StringBuffer StringBuffer) {
        String sql = StringBuffer.toString();
        //log.warn("操作sql----{}", sql);
        List<Map<String, String>> resData = influxDBTemplate.queryData(sql);
        if (resData == null || resData.size() == 0) {
            return new ArrayList<>();
        }
        //处理返回时间格式
        if (param.getResultTimeType() == 0) {
            DateTimeFormatter formatter = DateTimeFormatter.ISO_ZONED_DATE_TIME.withZone(ZoneId.of("Asia/Shanghai"));
            for (Map<String, String> resDatum : resData) {
                // 使用 DateTimeFormatter 解析字符串为 ZonedDateTime
                ZonedDateTime zonedDateTime = ZonedDateTime.parse(resDatum.get("time"), formatter);
                // 将 ZonedDateTime 转换为 Instant
                Instant instant = zonedDateTime.toInstant();
                long time = instant.toEpochMilli();
                resDatum.put("time", String.valueOf(time));
            }
        } else if (param.getResultTimeType() == 1) {
            for (Map<String, String> resDatum : resData) {
                resDatum.put("time", resDatum.get("time").replace("T", " ").replace("Z", ""));
            }
        }

        //使用函数操作全部列时，列名会带上前缀如：mean_tempOutI，last_tempOutI 需要去掉
        for (Map<String, String> resDatum : resData) {
            List<String> keysToRemove = new ArrayList<>();
            Map<String, String> newEntries = new HashMap<>(16);

            for (String key : resDatum.keySet()) {
                if (key.contains("mean_") || key.contains("last_")) {
                    String[] split = key.split("_");
                    newEntries.put(split[1], resDatum.get(key));
                    keysToRemove.add(key);
                }
            }
            // 添加新键值对并删除旧键
            resDatum.putAll(newEntries);
            for (String key : keysToRemove) {
                resDatum.remove(key);
            }
        }
        return resData;
    }

    /**
     * 处理参数
     *
     * @param param
     */
    private void processingParam(InfluxDBQueryParam param) {
        // 默认开始时间为
        if (StringUtils.isEmpty(param.getStartTime())) {
            param.setStartTime("now()+7h");
        } else {
            //格式转换加上T 和结尾的Z
            param.setStartTime(param.getStartTime().replaceAll(" ", "T") + ":00Z");
            //加上''
            param.setStartTime("'" + param.getStartTime() + "'");
        }

        // 默认结束时间为当前时间
        if (StringUtils.isEmpty(param.getEndTime())) {
            param.setEndTime("now()+8h");
        } else {
            //格式转换加上T 和结尾的Z
            param.setEndTime(param.getEndTime().replaceAll(" ", "T") + ":00Z");
            param.setEndTime("'" + param.getEndTime() + "'");
        }
    }


    /**
     * 处理参数
     *
     * @param param
     */
    private void processingParamDmp(InfluxDBQueryParam param) {
        // 默认开始时间为
        if (StringUtils.isEmpty(param.getStartTime())) {
            param.setStartTime("now()+7h");
        } else {
            //格式转换加上T 和结尾的Z
            param.setStartTime(param.getStartTime().replaceAll(" ", "T") + ":00Z");
            //加上''
            param.setStartTime("'" + param.getStartTime() + "'");
        }

        // 默认结束时间为当前时间
        if (StringUtils.isEmpty(param.getEndTime())) {
            param.setEndTime("now()+8h");
        } else {
            //格式转换加上T 和结尾的Z
            param.setEndTime(param.getEndTime().replaceAll(" ", "T") + ":00Z");
            param.setEndTime("'" + param.getEndTime() + "'");
        }
    }
}
