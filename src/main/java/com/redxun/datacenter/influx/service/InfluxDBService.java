package com.redxun.datacenter.influx.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

/**
 * @author abao
 * @since 2024/10/24
 */
@Service
public class InfluxDBService {
    @Autowired
    private InfluxDBTemplate influxDBTemplate;

    public Object queryData() {
        String sql = "select * from Pj2102110210_Eq2102110210092aa51868cc47b1b0c00bcdc4c6f109 where time<='2024-10-24T16:20:00Z' and time>'2024-10-24T00:20:00Z' TZ('Asia/Shanghai') ";
        return influxDBTemplate.queryData(sql);
    }
}
