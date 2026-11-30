<!-- 
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->


```
tools:
    gen_data.py: generate random data
    save_docker.sh: save the current docker state
```

## Paimon Spark fixture

Spark 4.0.0 uses the Paimon 2.1.0 Spark 4.0 / Scala 2.13 connector and S3
filesystem plugin from `iceberg_data_spark40_paimon210.zip`. The startup script
downloads this archive from
`https://${s3BucketName}.${s3Endpoint}/regression/datalake/pipeline_data/`
using the existing settings in `custom_settings.env`, and mounts the jars from
`data/input/jars`. Configure the bucket and endpoint for the pipeline's fixture storage.
Existing data directories missing the required Paimon jars are replaced with the current archive. The Lance jar keeps its
separate download path.

The Paimon catalog explicitly enables path-style S3 access for the standalone
MinIO service.
