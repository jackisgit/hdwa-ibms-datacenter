//package com.redxun.datacenter.service.sync;
//
//import cn.hutool.json.JSONObject;
//import cn.hutool.json.JSONUtil;
//import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
//import com.baomidou.mybatisplus.core.toolkit.Wrappers;
//import com.google.common.collect.Maps;
//import com.redxun.api.feign.hdwa.*;
//import com.redxun.common.base.entity.JsonPageResult;
//import com.redxun.common.base.entity.JsonResult;
//import com.redxun.common.base.entity.QueryData;
//import com.redxun.core.task.entity.*;
//import com.redxun.core.task.enums.AssessmentTypeEnum;
//import com.redxun.core.task.remote.dto.*;
//import com.redxun.core.task.service.*;
//import com.xxl.job.core.handler.IJobHandler;
//import com.xxl.job.core.handler.annotation.XxlJob;
//import io.seata.common.util.StringUtils;
//import jline.internal.Log;
//import org.apache.commons.collections4.CollectionUtils;
//import org.springframework.beans.BeanUtils;
//import org.springframework.boot.actuate.autoconfigure.management.HeapDumpWebEndpointAutoConfiguration;
//import org.springframework.stereotype.Component;
//import org.springframework.transaction.annotation.Transactional;
//
//import javax.annotation.Resource;
//import javax.json.JsonObject;
//import java.io.Serializable;
//import java.util.ArrayList;
//import java.util.Collection;
//import java.util.HashMap;
//import java.util.List;
//import java.util.Map;
//import java.util.Objects;
//import java.util.stream.Collectors;
//
///**
// * @author: guoleiyang
// * @date: 2023/6/19 10:03
// * @description: 中台组织架构数据同步任务处理类
// */
//@Component
//public class OrganzationInfoSyncJobHandler extends IJobHandler {
//
//    @Resource
//    private HDWAGroupClient groupClient;
//
//    @Resource
//    private HDWAGroupJobClient groupJobClient;
//
//    @Resource
//    private HDWAJobClient jobClient;
//
//    @Resource
//    private HDWAUserClient userClient;
//
//    @Resource
//    private HDWAUserJobClient userJobClient;
//
//    @Resource
//    private WOsGroupService groupService;
//
//    @Resource
//    private WOsGroupInstService groupInstService;
//
//    @Resource
//    private WOsPositionService positionService;
//
//    @Resource
//    private WOsUserService userService;
//
//    @Resource
//    private WOsUserPositionRelService userPositionRelService;
//
//    @Override
//    @XxlJob("organizationInfoSync")
//    @Transactional(rollbackFor = Exception.class)
//    public void execute() throws Exception {
//        Log.info("---------------同步任务---------------");
//        this.syncGroupInfo();
//        this.syncUserInfo();
//        this.syncJobInfo();
//        this.syncGroupJobInfo();
//        this.syncUserJobInfo();
//        Log.info("---------------会议纪要超期未填报考核结束---------------");
//        Log.info("---------------开始同步人员组织数量---------------");
//        syncGroupUserNumJob();
//    }
//
//    /**
//     * 同步分组信息
//     * @return
//     */
//    public Boolean syncGroupInfo() throws Exception {
//        // 1.清理数据表
//        // 校验sdk调用，为空返回
//        QueryData query = new QueryData();
//        query.setPageNo(1);
//        query.setPageSize(5);
//        query.setSortField("");
//        query.setSortOrder("");
//        query.setParams(Maps.newHashMap());
//        JsonPageResult res1 = groupClient.query(query);
//        List resLs1 = res1.getResult().getData();
//        if (CollectionUtils.isEmpty(resLs1)) {
//            Log.error("调用组织sdk返回数据为空 -> {}",resLs1);
//            throw new Exception("调用组织sdk返回数据为空");
//        }
//        LambdaQueryWrapper<WOsGroupEntity> wrapper = Wrappers.lambdaQuery();
//        groupService.remove(wrapper);
//        int count = 1;
//        while (true) {
//            // 2.循环获取分组信息，一次999个
//            QueryData queryData = new QueryData();
//            queryData.setPageNo(count);
//            queryData.setPageSize(999);
//            queryData.setSortField("");
//            queryData.setSortOrder("");
//            queryData.setParams(Maps.newHashMap());
//            JsonPageResult res = groupClient.query(queryData);
//            List<?> resLs = res.getResult().getData();
//            if (CollectionUtils.isEmpty(resLs)) {
//                break;
//            }
//            List<WOsGroupEntity> entities = resLs.stream().map(elem -> {
//                WOsGroupEntity entity = new WOsGroupEntity();
//                MidGroupDTO dto = JSONUtil.toBean(JSONUtil.toJsonStr(elem),MidGroupDTO.class);
//                BeanUtils.copyProperties(dto, entity);
//                entity.setId(dto.getPkId());
//                if (StringUtils.isBlank(entity.getParentId())) {
//                    entity.setParentId("0");
//                }
//                return entity;
//            }).collect(Collectors.toList());
//            // 3.批量保存
//            groupService.saveBatch(entities);
//            count++;
//            if (resLs.size() < 999) {
//                break;
//            }
//        }
//        return Boolean.TRUE;
//    }
//
//    /**
//     * 同步职责信息
//     * @return
//     */
//    public Boolean syncJobInfo() throws Exception {
//        // 1.清理数据表
//        // 校验sdk调用，为空返回
//        QueryData query = new QueryData();
//        query.setPageNo(1);
//        query.setPageSize(5);
//        query.setSortField("");
//        query.setSortOrder("");
//        query.setParams(Maps.newHashMap());
//        JsonPageResult res1 = jobClient.query(query);
//        List resLs1 = res1.getResult().getData();
//        if (CollectionUtils.isEmpty(resLs1)) {
//            Log.error("调用职责sdk返回数据为空 -> {}",resLs1);
//            throw new Exception("调用职责sdk返回数据为空");
//        }
//        LambdaQueryWrapper<WOsPositionEntity> wrapper = Wrappers.lambdaQuery();
//        positionService.remove(wrapper);
//        int count = 1;
//        while (true) {
//            // 2.循环获取职责信息，一次999个
//            QueryData queryData = new QueryData();
//            queryData.setPageNo(count);
//            queryData.setPageSize(999);
//            queryData.setSortField("");
//            queryData.setSortOrder("");
//            queryData.setParams(Maps.newHashMap());
//            JsonPageResult res = jobClient.query(queryData);
//            List<?> resLs = res.getResult().getData();
//            if (CollectionUtils.isEmpty(resLs)) {
//                break;
//            }
//            List<WOsPositionEntity> entities = resLs.stream().map(elem -> {
//                WOsPositionEntity entity = new WOsPositionEntity();
//                MidJobDTO dto = JSONUtil.toBean(JSONUtil.toJsonStr(elem),MidJobDTO.class);
//                BeanUtils.copyProperties(dto, entity);
//                entity.setId(dto.getPkId());
//                entity.setDescription(dto.getDescp());
//                return entity;
//            }).collect(Collectors.toList());
//            // 3.批量保存
//            positionService.saveBatch(entities);
//            count++;
//            if (resLs.size() < 999) {
//                break;
//            }
//        }
//        return Boolean.TRUE;
//    }
//
//    /**
//     * 同步分组职责信息；
//     * @return
//     */
//    public Boolean syncGroupJobInfo() throws Exception {
//        // 1.清理数据表
//        // 校验sdk调用，为空返回
//        QueryData query = new QueryData();
//        query.setPageNo(1);
//        query.setPageSize(5);
//        query.setSortField("");
//        query.setSortOrder("");
//        query.setParams(Maps.newHashMap());
//        JsonPageResult res1 = groupJobClient.query(query);
//        List resLs1 = res1.getResult().getData();
//        if (CollectionUtils.isEmpty(resLs1)) {
//            Log.error("调用组织职责sdk返回数据为空 -> {}",resLs1);
//            throw new Exception("调用组织职责sdk返回数据为空");
//        }
//        LambdaQueryWrapper<WOsGroupInstEntity> wrapper = Wrappers.lambdaQuery();
//        groupInstService.remove(wrapper);
//        int count = 1;
//        while (true) {
//            // 2.循环获取分组职责信息，一次999个
//            QueryData queryData = new QueryData();
//            queryData.setPageNo(count);
//            queryData.setPageSize(999);
//            queryData.setSortField("");
//            queryData.setSortOrder("");
//            queryData.setParams(Maps.newHashMap());
//            JsonPageResult res = groupJobClient.query(queryData);
//            List<?> resLs = res.getResult().getData();
//            if (CollectionUtils.isEmpty(resLs)) {
//                break;
//            }
//            List<WOsGroupInstEntity> entities = resLs.stream().map(elem -> {
//                WOsGroupInstEntity entity = new WOsGroupInstEntity();
//                MidGroupJobDTO dto = JSONUtil.toBean(JSONUtil.toJsonStr(elem),MidGroupJobDTO.class);
//                BeanUtils.copyProperties(dto, entity);
//                entity.setId(dto.getPkId());
//                entity.setParty1Id(dto.getParty1());
//                entity.setPositionId(dto.getParty2());
//                entity.setDescription(dto.getDescp());
//                if (StringUtils.isBlank(entity.getParentId())) {
//                    entity.setParentId("0");
//                }
//                return entity;
//            }).collect(Collectors.toList());
//            // 3.批量保存
//            groupInstService.saveBatch(entities);
//            count++;
//            if (resLs.size() < 999) {
//                break;
//            }
//        }
//        return Boolean.TRUE;
//    }
//
//    /**
//     * 同步用户信息
//     * @return
//     */
//    public Boolean syncUserInfo() throws Exception {
//        // 1.清理数据表
//        // 校验sdk调用，为空返回
//        QueryData query = new QueryData();
//        query.setPageNo(1);
//        query.setPageSize(5);
//        query.setSortField("");
//        query.setSortOrder("");
//        query.setParams(Maps.newHashMap());
//        JsonPageResult res1 = userClient.query(query);
//        List resLs1 = res1.getResult().getData();
//        if (CollectionUtils.isEmpty(resLs1)) {
//            Log.error("调用用户sdk返回数据为空 -> {}",resLs1);
//            throw new Exception("调用组织职责sdk返回数据为空");
//        }
//        LambdaQueryWrapper<WOsUserEntity> wrapper = Wrappers.lambdaQuery();
//        userService.remove(wrapper);
//        int count = 1;
//        while (true) {
//            // 2.循环获取用户信息，一次999个
//            QueryData queryData = new QueryData();
//            queryData.setPageNo(count);
//            queryData.setPageSize(999);
//            queryData.setSortField("");
//            queryData.setSortOrder("");
//            queryData.setParams(Maps.newHashMap());
//            JsonPageResult res = userClient.query(queryData);
//            List<?> resLs = res.getResult().getData();
//            if (CollectionUtils.isEmpty(resLs)) {
//                break;
//            }
//            List<WOsUserEntity> entities = resLs.stream().map(elem -> {
//                WOsUserEntity entity = new WOsUserEntity();
//                MidUserDTO dto = JSONUtil.toBean(JSONUtil.toJsonStr(elem),MidUserDTO.class);
//                BeanUtils.copyProperties(dto, entity);
//                entity.setId(dto.getPkId());
//                entity.setUserNo(dto.getUserNo());
//                return entity;
//            }).collect(Collectors.toList());
//            // 3.批量保存
//            userService.saveBatch(entities);
//            count++;
//            if (resLs.size() < 999) {
//                break;
//            }
//        }
//        return Boolean.TRUE;
//    }
//
//    /**
//     * 同步用户职责信息
//     * @return
//     */
//    public Boolean syncUserJobInfo() throws Exception {
//        // 1.清理数据表
//        // 校验sdk调用，为空返回
//        QueryData query = new QueryData();
//        query.setPageNo(1);
//        query.setPageSize(5);
//        query.setSortField("");
//        query.setSortOrder("");
//        query.setParams(Maps.newHashMap());
//        JsonPageResult res1 = userJobClient.query(query);
//        List resLs1 = res1.getResult().getData();
//        if (CollectionUtils.isEmpty(resLs1)) {
//            Log.error("调用用户职责sdk返回数据为空 -> {}",resLs1);
//            throw new Exception("调用组织职责sdk返回数据为空");
//        }
//        LambdaQueryWrapper<WOsUserPositionRelEntity> wrapper = Wrappers.lambdaQuery();
//        userPositionRelService.remove(wrapper);
//        int count = 1;
//        while (true) {
//            // 2.循环获取用户职责信息，一次999个
//            QueryData queryData = new QueryData();
//            queryData.setPageNo(count);
//            queryData.setPageSize(999);
//            queryData.setSortField("");
//            queryData.setSortOrder("");
//            queryData.setParams(Maps.newHashMap());
//            JsonPageResult res = userJobClient.query(queryData);
//            List<?> resLs = res.getResult().getData();
//            if (CollectionUtils.isEmpty(resLs)) {
//                break;
//            }
//            List<WOsUserPositionRelEntity> entities = resLs.stream()
//                    .map(elem -> {
//                        WOsUserPositionRelEntity entity = new WOsUserPositionRelEntity();
//                        MidUserJobDTO dto = JSONUtil.toBean(JSONUtil.toJsonStr(elem),MidUserJobDTO.class);
//                        BeanUtils.copyProperties(dto, entity);
//                        entity.setId(dto.getPkId());
//                        entity.setParty1Id(dto.getParty1());
//                        entity.setParty2Id(dto.getParty2());
//                        entity.setUserName(dto.getUserNo());
//                        return entity;
//                    }).collect(Collectors.toList());
//            // 3.批量保存
//            userPositionRelService.saveBatch(entities);
//            count++;
//            if (resLs.size() < 999) {
//                break;
//            }
//        }
//        return Boolean.TRUE;
//    }
//
//    private void syncGroupUserNumJob(){
//        Map<String, String> orgUserMap = new HashMap<>();
//        List<WUserGroupInfo> groupUserInfo = groupService.getGroupUserInfo();
//        //查询所有部门信息
//        List<Department> org = groupService.getAllDepartment();
//        for (Department d : org) {
//            String departMentId = d.getDepartmentId();
//            String departMentParentId = d.getParentId();
//            String departMentName = d.getDepartmentName();
//            List<Employee> employees = new ArrayList<>();
//            List<Employee> employeeList = queryDeptByParentDept(departMentName, groupUserInfo, departMentId, departMentParentId, employees);
//            List<Employee> result = employeeList.stream().filter(e -> com.redxun.common.tool.StringUtils.isNotEmpty(e.getEmployeeId())).collect(Collectors.toList());
//            orgUserMap.put(departMentId, String.valueOf(result.size()));
//        }
//        //ORG_USER.forEach((key, value) -> System.out.println(key + "----" +value));
//        //将数据写入到组织表中
//        groupService.batchUpdateTotalCount(orgUserMap);
//    }
//
//    private List<Employee> queryDeptByParentDept(String departmentParentName, List<WUserGroupInfo> userGroupInfos, String departmentId,String departmentParentId, List<Employee> employeeList){
//        Department selectDepartment = new Department(departmentId, departmentParentId, departmentParentName);
//        //获取该部门子部门
//        List<Department> subDepartments = groupService.getSubDepartMent(departmentId);
//        selectDepartment.setSubDepartments(subDepartments);
//        //获取该部门中所有用户
//        List<Employee> employees = userGroupInfos.stream().filter(e -> e.getGroupId().equals(departmentId)).map(e -> new Employee(e.getUserId(),e.getFullName())).collect(Collectors.toList());
//        employeeList.addAll(employees);
//        //如果该部门中有子部门，查询该子部门的所有用户
//        if(selectDepartment.getSubDepartments().size()>0){
//            List<Department> childrenDepartements = selectDepartment.getSubDepartments();
//            if(childrenDepartements != null && !childrenDepartements.isEmpty()){
//                for(Department dep : childrenDepartements){
//                    queryDeptByParentDept(dep.getDepartmentName(), userGroupInfos, dep.getDepartmentId(), dep.getParentId(), employeeList);
//                }
//            }
//        }
//        return employeeList;
//    }
//}
