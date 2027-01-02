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
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/elastic/beats/v7/libbeat/beat"
	"github.com/elastic/beats/v7/libbeat/common"
	"github.com/elastic/beats/v7/libbeat/logp"
	"github.com/elastic/beats/v7/libbeat/outputs"
	"github.com/elastic/beats/v7/libbeat/outputs/codec"
	"github.com/elastic/beats/v7/libbeat/outputs/outil"
)

const logSelector = "doris"

func init() {
	outputs.RegisterType("doris", makeDoris)
}

func makeDoris(
	_ outputs.IndexManager,
	beat beat.Info,
	observer outputs.Observer,
	cfg *common.Config,
) (outputs.Group, error) {
	logger := logp.NewLogger(logSelector)

	config := defaultConfig()
	if err := cfg.Unpack(&config); err != nil {
		return outputs.Fail(err)
	}
	if err := config.Validate(); err != nil {
		return outputs.Fail(err)
	}

	codecConfig := config.Codec
	if config.CodecFormatString != "" {
		codecConfig = codec.Config{}
		format := common.MustNewConfigFrom(map[string]interface{}{"format.string": config.CodecFormatString})
		if err := format.Unpack(&codecConfig); err != nil {
			return outputs.Fail(err)
		}
	}
	headers, delimiter := config.createHeaders()
	clients := make([]outputs.NetworkClient, 0, len(config.Hosts)*config.Worker)
	for _, host := range config.Hosts {
		u, err := parseURL(host)
		if err != nil {
			return outputs.Fail(err)
		}
		prefix, err := common.MakeURL(u.Scheme, "/api", host, 8030)
		if err != nil {
			return outputs.Fail(err)
		}
		for i := 0; i < config.Worker; i++ {
			// Encoders reuse scratch buffers. Each output worker owns one.
			var encoder codec.Codec = config.JSONFields
			if len(config.JSONFields) == 0 {
				encoder, err = codec.CreateEncoder(beat, codecConfig)
				if err != nil {
					return outputs.Fail(err)
				}
			}
			selector, err := buildTableSelector(cfg)
			if err != nil {
				return outputs.Fail(err)
			}
			c := &client{
				urlPrefix:      prefix,
				database:       config.Database,
				httpClient:     &http.Client{Timeout: config.Timeout},
				headers:        headers,
				delimiter:      delimiter,
				limitedRetries: config.MaxRetries > 0,
				selector:       selector,
				defaultTable:   config.DefaultTable,
				labelPrefix:    config.LabelPrefix,
				codec:          encoder,
				index:          beat.Beat,
				observer:       observer,
				logger:         logger,
				logRequest:     config.LogRequest,
				interval:       time.Duration(config.LogProgressInterval) * time.Second,
				last:           time.Now(),
			}
			clients = append(clients, outputs.WithBackoff(c, config.Backoff.Init, config.Backoff.Max))
		}
	}
	return outputs.SuccessNet(true, config.BulkMaxSize, config.MaxRetries, clients)
}

func buildTableSelector(cfg *common.Config) (outil.Selector, error) {
	return outil.BuildSelectorFromConfig(cfg, outil.Settings{
		Key:              "table",
		MultiKey:         "tables",
		EnableSingleOnly: true,
		FailEmpty:        true,
		Case:             outil.SelectorKeepCase,
	})
}

// jsonFields maps output columns to event paths. Missing fields match the
// empty-string fallback of format expressions such as %{[message]:}.
type jsonFields map[string]string

func (fields jsonFields) Encode(_ string, event *beat.Event) ([]byte, error) {
	row := make(map[string]interface{}, len(fields))
	for column, path := range fields {
		value, err := event.GetValue(path)
		// Beats returns a nil map without an error for missing metadata paths.
		if err != nil || (event.Meta == nil && strings.HasPrefix(path, "@metadata.")) {
			value = ""
		}
		row[column] = value
	}
	return json.Marshal(row)
}
