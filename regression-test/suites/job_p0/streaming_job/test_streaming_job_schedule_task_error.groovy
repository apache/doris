// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.


import org.awaitility.Awaitility

import static java.util.concurrent.TimeUnit.SECONDS

suite("test_streaming_job_schedule_task_error", 'nonConcurrent') {
    def tableName = "test_streaming_job_schedule_task_error_tbl"
    def jobName = "test_streaming_job_schedule_task_error_job"

    sql """drop table if exists `${tableName}` force"""
    sql """
        DROP JOB IF EXISTS where jobname =  '${jobName}'
    """

    sql """
        CREATE TABLE IF NOT EXISTS ${tableName} (
            `c1` int NULL,
            `c2` string NULL,
            `c3` int  NULL,
        ) ENGINE=OLAP
        DUPLICATE KEY(`c1`)
        COMMENT 'OLAP'
        DISTRIBUTED BY HASH(`c1`) BUCKETS 3
        PROPERTIES ("replication_allocation" = "tag.location.default: 1");
    """

    GetDebugPoint().enableDebugPointForAllFEs('StreamingJob.scheduleTask.exception')
    try {
        // create streaming job
        sql """
           CREATE JOB ${jobName}  
           ON STREAMING DO INSERT INTO ${tableName} 
           SELECT * FROM S3
            (
                "uri" = "s3://${s3BucketName}/regression/load/data/example_[0-1].csv",
                "format" = "csv",
                "provider" = "${getS3Provider()}",
                "column_separator" = ",",
                "s3.endpoint" = "${getS3Endpoint()}",
                "s3.region" = "${getS3Region()}",
                "s3.access_key" = "${getS3AK()}",
                "s3.secret_key" = "${getS3SK()}"
            );
        """
        try {
            Awaitility.await().atMost(300, SECONDS)
                    .pollInterval(1, SECONDS).until(
                    {
                        def jobRes = sql """select Status, ErrorMsg, FailedTaskCount, CanceledTaskCount
                                from jobs("type"="insert") where Name = '${jobName}' and ExecuteType='STREAMING'"""
                        log.info("jobRes: " + jobRes)
                        if (jobRes.size() != 1 || jobRes[0][0] != 'PAUSED') {
                            return false
                        }
                        def failedTasks = sql """select ErrorMsg from tasks("type"="insert")
                                where JobName = '${jobName}' and Status = 'FAILED'"""
                        def expectedError = "StreamingJob.scheduleTask.exception"
                        jobRes[0][1]?.contains(expectedError)
                                && (jobRes[0][2] as long) >= 1 && (jobRes[0][3] as long) == 0
                                && failedTasks.any { it[0]?.contains(expectedError) }
                    }
            )
        } catch (Exception ex){
            def showjob = sql """select * from jobs("type"="insert") where Name='${jobName}'"""
            def showtask = sql """select * from tasks("type"="insert") where JobName='${jobName}'"""
            log.info("show job: " + showjob)
            log.info("show task: " + showtask)
            throw ex;
        }

        sql """
        DROP JOB IF EXISTS where jobname =  '${jobName}'
        """

        def jobCountRsp = sql """select count(1) from jobs("type"="insert")  where Name ='${jobName}'"""
        assert jobCountRsp.get(0).get(0) == 0

    } finally {
        GetDebugPoint().disableDebugPointForAllFEs('StreamingJob.scheduleTask.exception')
    }

}
