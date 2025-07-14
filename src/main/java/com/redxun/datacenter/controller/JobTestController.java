
package com.redxun.datacenter.controller;

import com.redxun.common.annotation.ClassDefine;
import com.redxun.common.annotation.MethodDefine;
import com.redxun.common.base.entity.JsonResult;
import com.redxun.common.constant.HttpMethodConstants;
import com.redxun.common.utils.ExceptionUtil;
import com.redxun.datacenter.job.QueryDmpDataJob;
import io.swagger.annotations.Api;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@Slf4j
@RestController
@RequestMapping("/datacenter/job")
@Api(tags = "job测试类")
@ClassDefine(title = "job测试类", alias = "JobTestController", path = "/datacenter/job", packages = "datacenter", packageName = "子系统名称")
public class JobTestController {

    @Autowired
    private QueryDmpDataJob queryDmpDataJob;


    @MethodDefine(title = "加载环境品质设备", path = "/loadEnvironment", method = HttpMethodConstants.GET)
    @GetMapping(value = "/loadEnvironment")
    public JsonResult loadEnvironment() {
        JsonResult jsonResult = JsonResult.getSuccessResult("操作成功!");
        try {
            queryDmpDataJob.operationEnvironmentObjectData();
        } catch (Exception ex) {
            jsonResult.setSuccess(false);
            log.error(ExceptionUtil.getExceptionMessage(ex));
            jsonResult.setMessage(ExceptionUtil.getExceptionMessage(ex));
        }
        return jsonResult;
    }


}

