/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package doris

import (
    "context"
    "encoding/json"
    "flag"
    "fmt"
    "net/http"
    "strings"
    "testing"
    "time"

    "gotest.tools/assert"

    "github.com/elastic/beats/v7/libbeat/beat"
    "github.com/elastic/beats/v7/libbeat/common"
    "github.com/elastic/beats/v7/libbeat/outputs"
    _ "github.com/elastic/beats/v7/libbeat/outputs/codec/format"
    _ "github.com/elastic/beats/v7/libbeat/outputs/codec/json"
    "github.com/elastic/beats/v7/libbeat/outputs/outest"
)

var fenodes = flag.String("fenodes", "http://localhost:8030", "fe node address")
var user = flag.String("user", "root", "doris user")
var password = flag.String("password", "", "doris password")
var database = flag.String("database", "test", "doris database")

func TestDorisPublish(t *testing.T) {
    dorisConfig := map[string]interface{}{
        "fenodes":  strings.Split(*fenodes, ","),
        "user":     *user,
        "password": *password,
        "database": *database,
    }
    testDorisPublishMessage(t, dorisConfig)
}

type eventInfo struct {
    events []beat.Event
}

func makeConfig(t *testing.T, in map[string]interface{}) *common.Config {
    cfg, err := common.NewConfigFrom(in)
    if err != nil {
        t.Fatal(err)
    }
    return cfg
}

func flatten(infos []eventInfo) []beat.Event {
    var out []beat.Event
    for _, info := range infos {
        out = append(out, info.events...)
    }
    return out
}

func testDorisPublishMessage(t *testing.T, cfg map[string]interface{}) {
    tests := []struct {
        title  string
        config map[string]interface{}
        events []eventInfo
    }{
        {
            "test csv events",
            map[string]interface{}{
                "table":               "test_beats_csv",
                "codec_format_string": "%{[message]},%{[@timestamp]},%{[@metadata.type]}",
                "headers": map[string]interface{}{
                    "column_separator": ",",
                },
            },
            []eventInfo{
                {
                    events: []beat.Event{
                        {
                            Timestamp: time.Now(),
                            Meta: common.MapStr{
                                "beat":    "filebeat",
                                "type":    "_doc",
                                "version": "7.4.2",
                            },
                            Fields: common.MapStr{
                                "message": "1,A",
                            },
                        },
                        {
                            Timestamp: time.Now(),
                            Meta: common.MapStr{
                                "beat":    "filebeat",
                                "type":    "_doc",
                                "version": "7.4.2",
                            },
                            Fields: common.MapStr{
                                "message": "2,B",
                            },
                        },
                    },
                },
            },
        },
        {
            "test json events",
            map[string]interface{}{
                "table":               "test_beats_json",
                "codec_format_string": "%{[message]}",
                "headers": map[string]interface{}{
                    "format":            "json",
                    "read_json_by_line": true,
                },
            },
            []eventInfo{
                {
                    events: []beat.Event{
                        {
                            Timestamp: time.Now(),
                            Meta: common.MapStr{
                                "beat":    "filebeat",
                                "type":    "_doc",
                                "version": "7.4.2",
                            },
                            Fields: common.MapStr{
                                "message": "{\"id\": 1, \"name\": \"A\"}",
                            },
                        },
                        {
                            Timestamp: time.Now(),
                            Meta: common.MapStr{
                                "beat":    "filebeat",
                                "type":    "_doc",
                                "version": "7.4.2",
                            },
                            Fields: common.MapStr{
                                "message": "{\"id\": 2, \"name\": \"B\"}",
                            },
                        },
                    },
                },
            },
        },
        {
            "test codec events",
            map[string]interface{}{
                "table":               "test_beats_codec",
                "codec_format_string": "{\"id\": %{[fields.id]}, \"name\": \"%{[fields.name]}\", \"timestamp\": \"%{[@timestamp]}\", \"type\": \"%{[@metadata.type]}\"}",
                "headers": map[string]interface{}{
                    "format":            "json",
                    "read_json_by_line": true,
                },
            },
            []eventInfo{
                {
                    events: []beat.Event{
                        {
                            Timestamp: time.Now(),
                            Meta: common.MapStr{
                                "beat":    "filebeat",
                                "type":    "_doc",
                                "version": "7.4.2",
                            },
                            Fields: common.MapStr{
                                "fields": common.MapStr{
                                    "id":   1,
                                    "name": "A",
                                },
                            },
                        },
                        {
                            Timestamp: time.Now(),
                            Meta: common.MapStr{
                                "beat":    "filebeat",
                                "type":    "_doc",
                                "version": "7.4.2",
                            },
                            Fields: common.MapStr{
                                "fields": common.MapStr{
                                    "id":   2,
                                    "name": "B",
                                },
                            },
                        },
                    },
                },
            },
        },
    }
    for i, test := range tests {
        config := makeConfig(t, cfg)
        if test.config != nil {
            config.Merge(makeConfig(t, test.config))
        }

        name := fmt.Sprintf("run test(%v): %v", i, test.title)
        t.Run(name, func(t *testing.T) {
            grp, err := makeDoris(nil, beat.Info{Beat: "libbeat"}, outputs.NewNilObserver(), config)
            if err != nil {
                t.Fatal(err)
            }

            output := grp.Clients[0].(outputs.NetworkClient)
            if err := output.Connect(); err != nil {
                t.Fatal(err)
            }
            defer output.Close()
            table := test.config["table"].(string)
            before := testReadFromDoris(t, table)
            // publish test events
            for i := range test.events {
                batch := outest.NewBatch(test.events[i].events...)

                assert.NilError(t, output.Publish(context.Background(), batch))
            }

            // Publish Timeout can precede visibility. Count only this run's rows.
            want := before + int64(len(flatten(test.events)))
            deadline := time.Now().Add(30 * time.Second)
            stored := testReadFromDoris(t, table)
            for stored < want && time.Now().Before(deadline) {
                time.Sleep(200 * time.Millisecond)
                stored = testReadFromDoris(t, table)
            }
            assert.Equal(t, want, stored)
        })
    }
}

func testReadFromDoris(t *testing.T, table string) int64 {
    t.Helper()
    endpoint := fmt.Sprintf("%s/api/query/default_cluster/%s", strings.Split(*fenodes, ",")[0], *database)
    query := fmt.Sprintf(`{"stmt":"SELECT COUNT(*) FROM %s"}`, table)
    req, err := http.NewRequest(http.MethodPost, endpoint, strings.NewReader(query))
    assert.NilError(t, err)
    req.SetBasicAuth(*user, *password)
    req.Header.Set("Content-Type", "application/json")
    client := http.Client{Timeout: 10 * time.Second}
    resp, err := client.Do(req)
    assert.NilError(t, err)
    defer resp.Body.Close()
    assert.Equal(t, resp.StatusCode, http.StatusOK)
    var result struct {
        Code int
        Msg string
        Data struct { Data [][]int64 }
    }
    assert.NilError(t, json.NewDecoder(resp.Body).Decode(&result))
    assert.Equal(t, result.Code, 0, "%s", result.Msg)
    assert.Equal(t, len(result.Data.Data), 1)
    assert.Equal(t, len(result.Data.Data[0]), 1)
    return result.Data.Data[0][0]
}
