package com.redxun.datacenter.influx.service;

import com.redxun.datacenter.influx.entity.InfluxDBQueryParam;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

/**
 * @author abao
 * @since 2024/10/24
 */
@Slf4j
@Service
public class InfluxDBService {
    @Autowired
    private InfluxDBTemplate influxDBTemplate;

    public Object queryData() {
        String sql = "select * from Pj2102110210_Eq2102110210092aa51868cc47b1b0c00bcdc4c6f109 where time<='2024-10-24T16:20:00Z' and time>'2024-10-24T00:20:00Z' TZ('Asia/Shanghai') ";
        return influxDBTemplate.queryData(sql);
    }

    /**
     * 查询数据
     *
     * @param param
     * @return
     */
    public Object queryData(InfluxDBQueryParam param) {
        processingParam(param);
        // 拼接sql
        StringBuilder sql = new StringBuilder();
        sql.append("select ");

        // 查询点位
        if (param.getPointList() != null && param.getPointList().size() > 0) {
            param.getPointList().forEach(point -> sql.append(point).append(","));
            //去掉最后的,
            sql.deleteCharAt(sql.length() - 1);
        } else {
            sql.append("*");
        }

        sql.append(" from ").append(param.getMeasurement());
        sql.append(" where time>=").append(param.getStartTime());
        sql.append(" and time<=").append(param.getEndTime());
        sql.append(" order by time ").append(param.getSortWay());
        sql.append(" TZ('Asia/Shanghai')");
        log.warn(sql.toString());
        return influxDBTemplate.queryData(sql.toString());
    }



    public Object queryDataAvgGroupByTime(InfluxDBQueryParam param) {
        processingParam(param);

        // 拼接sql
        StringBuilder sql = new StringBuilder();
        sql.append("select ");

        // 查询点位
        if (param.getPointList() != null && param.getPointList().size() > 0) {
            param.getPointList().forEach(point -> sql.append(point).append(","));
            //去掉最后的,
            sql.deleteCharAt(sql.length() - 1);
        } else {
            sql.append("*");
        }

        sql.append(" from ").append(param.getMeasurement());
        sql.append(" where time>=").append(param.getStartTime());
        sql.append(" and time<=").append(param.getEndTime());
        sql.append(" order by time ").append(param.getSortWay());
        sql.append(" TZ('Asia/Shanghai')");
        log.warn(sql.toString());
        return influxDBTemplate.queryData(sql.toString());
    }


    /**
     * 处理参数
     * @param param
     */
    private void processingParam(InfluxDBQueryParam param){
        // 默认开始时间为当前小时数
        if (StringUtils.isEmpty(param.getStartTime())) {
            param.setStartTime("now()-1h");
        } else {
            //格式转换加上T 和结尾的Z
            param.setStartTime(param.getStartTime().replaceAll(" ", "T") + ":00Z");
            //加上''
            param.setStartTime("'" + param.getStartTime() + "'");
        }

        // 默认结束时间为当前时间
        if (StringUtils.isEmpty(param.getEndTime())) {
            param.setEndTime("now()");
        } else {
            //格式转换加上T 和结尾的Z
            param.setEndTime(param.getEndTime().replaceAll(" ", "T") + ":00Z");
            param.setEndTime("'" + param.getEndTime() + "'");
        }
        // 表名
        param.setMeasurement(param.getProjectId() + "_" + param.getObjectId());
    }


}
