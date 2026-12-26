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

import org.apache.doris.regression.StorageConfig

suite("test_file_tvf_s3", "p2,external") {

    def export_table_name = "test_file_tvf_s3"

    def outfile_to_S3 = {bucket, s3_endpoint, region, ak, sk  ->
        def outFilePath = "${bucket}/outfile_different_s3/exp_"
        // select ... into outfile ...
        def res = sql """
            SELECT * FROM ${export_table_name} t ORDER BY user_id
            INTO OUTFILE "s3://${outFilePath}"
            FORMAT AS parquet
            PROPERTIES (
                "s3.endpoint" = "${s3_endpoint}",
                "s3.region" = "${region}",
                "s3.secret_key"="${sk}",
                "s3.access_key" = "${ak}"
            );
        """
        return res[0][3]
    }


    sql """ DROP TABLE IF EXISTS ${export_table_name} """
    sql """
    CREATE TABLE IF NOT EXISTS ${export_table_name} (
        `user_id` LARGEINT NOT NULL COMMENT "用户id",
        `Name` STRING COMMENT "用户年龄",
        `Age` int(11) NULL
        )
        DISTRIBUTED BY HASH(user_id) BUCKETS 3
        PROPERTIES("replication_num" = "1");
    """
    StringBuilder sb = new StringBuilder()
    int i = 1
    for (; i < 10; i ++) {
        sb.append("""
            (${i}, 'ftw-${i}', ${i + 18}),
        """)
    }
    sb.append("""
            (${i}, NULL, NULL)
        """)
    sql """ INSERT INTO ${export_table_name} VALUES
            ${sb.toString()}
        """
    qt_select_export """ SELECT * FROM ${export_table_name} t ORDER BY user_id; """


    String ak = ""
    String sk = ""
    String s3_endpoint = ""
    String region = ""
    String bucket = ""
    String outfile_url = ""

    def file_s3_tvf = {uri_prefix, endpoint_key, ak_key, sk_key, region_key, is_path_style  ->
        // http schema
        order_qt_s3_tvf """ SELECT * FROM FILE (
            "uri" = "${uri_prefix}${outfile_url.substring(5 + bucket.length(), outfile_url.length() - 1)}0.parquet",
            "${endpoint_key}" = "${s3_endpoint}",
            "${ak_key}"= "${ak}",
            "${sk_key}" = "${sk}",
            "${region_key}" = "${region}",
            "use_path_style" = "${is_path_style}",
            "format" = "parquet"
        );
        """
    }



    /*******************************************************************************************************
     *****************************      TEST COS & COSN    *************************************************
     *******************************************************************************************************/
    try {
        // Select the bucket and its credentials from the same profile.
        boolean useTxYun = getConf("txYunBucket")?.trim()
        ak = requireConf(useTxYun ? "txYunAk" : "cosAccessKey")
        sk = requireConf(useTxYun ? "txYunSk" : "cosSecretKey")
        s3_endpoint = requireConf(useTxYun ? "txYunEndpoint" : "cosEndpoint")
        String authority = StorageConfig.endpointAuthority(s3_endpoint)
        region = requireConf(useTxYun ? "txYunRegion" : "cosRegion")
        bucket = requireConf(useTxYun ? "txYunBucket" : "cosBucket");

        outfile_url = outfile_to_S3(bucket, s3_endpoint, region, ak, sk)

        file_s3_tvf("http://${bucket}.${authority}", "", "s3.access_key" , "s3.secret_key", "region", "false");
        file_s3_tvf("http://${bucket}.${authority}", "", "AWS_ACCESS_KEY" , "AWS_SECRET_KEY", "region", "false");
        file_s3_tvf("http://${bucket}.${authority}", "", "s3.access_key" , "s3.secret_key", "s3.region", "false");
        file_s3_tvf("http://${bucket}.${authority}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "region", "false");
        // COS requires the bucket in the host for both HTTP and HTTPS.
        file_s3_tvf("https://${bucket}.${authority}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "region", "false");
        file_s3_tvf("s3://${bucket}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "region", "false");
        file_s3_tvf("s3://${bucket}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "s3.region", "false");
        file_s3_tvf("s3://${bucket}", "s3.endpoint", "AWS_ACCESS_KEY" , "AWS_SECRET_KEY", "region", "false");
        file_s3_tvf("cos://${bucket}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "region", "false");
        file_s3_tvf("cos://${bucket}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "region", "false");

    } finally {
    }

     /*******************************************************************************************************
     *****************************      TEST OSS    ********************************************************
     *******************************************************************************************************/
     try {
        ak = requireConf("ossAccessKey")
        sk = requireConf("ossSecretKey")
        s3_endpoint = requireConf("ossEndpoint")
        String authority = StorageConfig.endpointAuthority(s3_endpoint)
        String endpointKey = StorageConfig.ossTvfEndpointKey(authority)
        region = requireConf("ossRegion")
        bucket = requireConf("ossBucket");


        outfile_url = outfile_to_S3(bucket, s3_endpoint, region, ak, sk)

        file_s3_tvf("http://${bucket}.${authority}", endpointKey, "s3.access_key" , "s3.secret_key", "region", "false");
        file_s3_tvf("http://${bucket}.${authority}", endpointKey, "AWS_ACCESS_KEY" , "AWS_SECRET_KEY", "region", "false");
        file_s3_tvf("http://${bucket}.${authority}", endpointKey, "s3.access_key" , "s3.secret_key", "s3.region", "false");
        file_s3_tvf("http://${bucket}.${authority}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "region", "false");

        file_s3_tvf("s3://${bucket}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "region", "false");

        file_s3_tvf("s3://${bucket}", "s3.endpoint", "AWS_ACCESS_KEY" , "AWS_SECRET_KEY", "region", "false");
        file_s3_tvf("cos://${bucket}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "region", "false");
        file_s3_tvf("cos://${bucket}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "region", "false");

     } finally {

     }


    /*******************************************************************************************************
     *****************************      TEST OBS    ********************************************************
     *******************************************************************************************************/
    try {
        ak = requireConf("obsAccessKey")
        sk = requireConf("obsSecretKey")
        s3_endpoint = requireConf("obsEndpoint")
        String authority = StorageConfig.endpointAuthority(s3_endpoint)
        region = requireConf("obsRegion")
        bucket = requireConf("obsBucket");


        outfile_url = outfile_to_S3(bucket, s3_endpoint, region, ak, sk)

        file_s3_tvf("http://${bucket}.${authority}", "", "s3.access_key" , "s3.secret_key", "region", "false");
        file_s3_tvf("http://${bucket}.${authority}", "", "AWS_ACCESS_KEY" , "AWS_SECRET_KEY", "region", "false");
        file_s3_tvf("http://${bucket}.${authority}", "", "s3.access_key" , "s3.secret_key", "s3.region", "false");
        file_s3_tvf("http://${bucket}.${authority}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "region", "false");
        // OBS requires the bucket in the host for both HTTP and HTTPS.
        file_s3_tvf("https://${bucket}.${authority}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "region", "false");
        file_s3_tvf("s3://${bucket}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "region", "false");
        file_s3_tvf("s3://${bucket}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "s3.region", "false");
        file_s3_tvf("s3://${bucket}", "s3.endpoint", "AWS_ACCESS_KEY" , "AWS_SECRET_KEY", "region", "false");
        file_s3_tvf("cos://${bucket}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "region", "false");
        file_s3_tvf("cos://${bucket}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "region", "false");
    } finally {
    }

    /*******************************************************************************************************
     *****************************      TEST AWS      *****************************************************
     *******************************************************************************************************/
    ak = requireConf("awsAccessKey")
    sk = requireConf("awsSecretKey")
    s3_endpoint = requireConf("awsEndpoint")
    String authority = StorageConfig.endpointAuthority(s3_endpoint)
    region = requireConf("awsRegion")
    bucket = requireConf("awsBucket")
    String awsEndpointKey = StorageConfig.awsTvfEndpointKey(s3_endpoint, region)
    boolean awsPathStyle = bucket.contains(".")
    String awsUrl = StorageConfig.fixtureUrl("S3", bucket, authority, "http", awsPathStyle)
    outfile_url = outfile_to_S3(bucket, s3_endpoint, region, ak, sk)

    file_s3_tvf(awsUrl, awsEndpointKey, "s3.access_key" , "s3.secret_key", "region", awsPathStyle);
    file_s3_tvf(awsUrl, awsEndpointKey, "AWS_ACCESS_KEY" , "AWS_SECRET_KEY", "region", awsPathStyle);
    file_s3_tvf(awsUrl, awsEndpointKey, "s3.access_key" , "s3.secret_key", "s3.region", awsPathStyle);
    file_s3_tvf(awsUrl, "s3.endpoint", "s3.access_key" , "s3.secret_key", "region", awsPathStyle);
    file_s3_tvf("http://${authority}/${bucket}", awsEndpointKey, "s3.access_key" , "s3.secret_key", "region", "true");
    file_s3_tvf("s3://${bucket}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "region", "false");
    file_s3_tvf("s3://${bucket}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "s3.region", "true");
    file_s3_tvf("s3://${bucket}", "s3.endpoint", "AWS_ACCESS_KEY" , "AWS_SECRET_KEY", "region", "false");
    file_s3_tvf("cos://${bucket}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "region", "false");
    file_s3_tvf("cos://${bucket}", "s3.endpoint", "s3.access_key" , "s3.secret_key", "region", "false");
}
