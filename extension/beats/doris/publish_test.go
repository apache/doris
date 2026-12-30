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
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/elastic/beats/v7/libbeat/beat"
	"github.com/elastic/beats/v7/libbeat/common"
	"github.com/elastic/beats/v7/libbeat/outputs"
	"github.com/elastic/beats/v7/libbeat/outputs/outest"
	"github.com/elastic/beats/v7/libbeat/publisher"
	"github.com/stretchr/testify/require"
)

type counts struct {
	outputs.Observer
	total, acked, failed, dropped int
}

func (o *counts) NewBatch(n int) { o.total += n }
func (o *counts) Acked(n int)    { o.acked += n }
func (o *counts) Failed(n int)   { o.failed += n }
func (o *counts) Dropped(n int)  { o.dropped += n }

func testOutput(t testing.TB, url string, observer outputs.Observer, options map[string]interface{}) []outputs.Client {
	t.Helper()
	cfg := map[string]interface{}{
		"fenodes": []string{url}, "user": "test", "database": "db", "table": "logs",
		"log_request": false, "log_progress_interval": 0,
		"backoff.init": "1ms", "backoff.max": "2ms",
	}
	for k, v := range options {
		cfg[k] = v
	}
	g, err := makeDoris(nil, beat.Info{Beat: "filebeat"}, observer, common.MustNewConfigFrom(cfg))
	require.NoError(t, err)
	for _, c := range g.Clients {
		c := c
		t.Cleanup(func() { c.Close() })
	}
	return g.Clients
}

func TestLoadResults(t *testing.T) {
	for _, tc := range []struct {
		name  string
		code  int
		body  string
		retry bool
	}{
		{"ok", 200, `{"Status":"Success"}`, false},
		{"committed", 200, `{"Status":"Publish Timeout"}`, false},
		{"finished", 200, `{"Status":"Label Already Exists","ExistingJobStatus":"FINISHED"}`, false},
		{"running", 200, `{"Status":"Label Already Exists","ExistingJobStatus":"RUNNING"}`, true},
		{"unknown", 200, `{"Status":"Label Already Exists"}`, true},
		{"unauthorized", 200, `{"msg":"Unauthorized","code":401}`, true},
		{"badHTTP", 503, `{"Status":"Success"}`, true},
		{"truncated", 200, `{"Status":"Success"`, true},
		{"quality", 200, `{"Status":"Fail","Message":"[DATA_QUALITY_ERROR]bad input"}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(tc.code); io.WriteString(w, tc.body) }))
			defer s.Close()
			o := &counts{Observer: outputs.NewNilObserver()}
			c := testOutput(t, s.URL, o, nil)[0]
			b := outest.NewBatch(beat.Event{Fields: common.MapStr{"message": "row"}})
			err := c.Publish(context.Background(), b)
			require.Len(t, b.Signals, 1)
			if tc.retry {
				require.Error(t, err)
				require.Equal(t, outest.BatchRetryEvents, b.Signals[0].Tag)
				require.Equal(t, 1, o.failed)
			} else {
				require.NoError(t, err)
				require.Equal(t, outest.BatchACK, b.Signals[0].Tag)
				require.Equal(t, 1, o.acked)
			}
			require.Equal(t, 1, o.total)
		})
	}
}

func BenchmarkPublish(b *testing.B) {
	for _, n := range []int{1, 256} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				io.WriteString(w, `{"Status":"Success"}`)
			}))
			defer s.Close()
			c := testOutput(b, s.URL, outputs.NewNilObserver(), map[string]interface{}{"headers.group_commit": "async_mode"})[0]
			events := make([]beat.Event, n)
			for i := range events {
				events[i].Fields = common.MapStr{"message": strings.Repeat("a", 980)}
			}
			batch := outest.NewBatch(events...)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				batch.Signals = batch.Signals[:0]
				if err := c.Publish(context.Background(), batch); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestRetryAcrossWorkers(t *testing.T) {
	type request struct{ path, label, body string }
	received := make(chan request, 4)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		received <- request{r.URL.Path, r.Header.Get("label"), string(data)}
		if strings.Contains(r.URL.Path, "/bad/") {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		io.WriteString(w, `{"Status":"Success"}`)
	}))
	defer s.Close()
	o := &counts{Observer: outputs.NewNilObserver()}
	clients := testOutput(t, s.URL, o, map[string]interface{}{
		"workers": 2, "table": "%{[target]}", "codec_format_string": "%{[message]}",
	})
	require.Len(t, clients, 2)
	batch := outest.NewBatch(
		beat.Event{Fields: common.MapStr{"target": "good", "message": "done"}},
		beat.Event{Fields: common.MapStr{"target": "bad", "message": "retry"}},
		beat.Event{Fields: common.MapStr{"target": "bad"}},
	)
	require.Error(t, clients[0].Publish(context.Background(), batch))
	require.Equal(t, []int{3, 1, 1, 1}, []int{o.total, o.acked, o.failed, o.dropped})
	a, b := <-received, <-received
	if a.body != "retry\n" {
		a, b = b, a
	}
	require.Equal(t, "done\n", b.body)
	require.Equal(t, "retry\n", a.body)
	require.NotEmpty(t, a.label)
	retry := batch.Signals[0].Events
	require.Len(t, retry, 1)
	require.Equal(t, common.MapStr{"target": "bad", "message": "retry"}, retry[0].Content.Fields)
	retry[0].Content.Fields["message"] = "changed"
	retry[0].Content.Fields["target"] = "other"
	next := outest.NewBatch(beat.Event{})
	copy(next.Events(), retry)
	require.Error(t, clients[1].Publish(context.Background(), next))
	require.Equal(t, a, <-received)
	require.Empty(t, received)
}

func TestJSONFields(t *testing.T) {
	const message = "quoted \"\x00\x1b[31m\n\r\t\\中文"
	fields := jsonFields{"text": "message", "nested": "meta.id", "missing": "absent"}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("label") != "" {
			t.Error("unexpected group commit label")
		}
		var row map[string]interface{}
		if err := json.NewDecoder(r.Body).Decode(&row); err != nil || row["text"] != message || row["nested"] != float64(42) || row["missing"] != "" {
			t.Errorf("wrong row %v: %v", row, err)
		}
		io.WriteString(w, `{"Status":"Label Already Exists","ExistingJobStatus":"FINISHED"}`)
	}))
	defer s.Close()
	c := testOutput(t, s.URL, outputs.NewNilObserver(), map[string]interface{}{
		"json_fields": fields, "headers": map[string]string{"Group_Commit": "async_mode", "label": "ignored"},
	})[0]
	b := outest.NewBatch(beat.Event{Fields: common.MapStr{"message": message, "meta": common.MapStr{"id": 42}}})
	require.Error(t, c.Publish(context.Background(), b))
	require.Equal(t, outest.BatchRetryEvents, b.Signals[0].Tag)
}

func TestCancelledPublish(t *testing.T) {
	c := testOutput(t, "http://127.0.0.1:1", outputs.NewNilObserver(), nil)[0]
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	batch := outest.NewBatch(beat.Event{Fields: common.MapStr{"message": "retry"}})
	require.ErrorIs(t, c.Publish(ctx, batch), context.Canceled)
	require.Equal(t, outest.BatchRetryEvents, batch.Signals[0].Tag)
}

func TestLoadPathAndDelimiter(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.RequestURI != "/api/db%3F/log%25zz%2F%23%0A/_stream_load" {
			t.Errorf("unexpected request URI %q", r.RequestURI)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != "row|" || r.Header.Get("line_delimiter") != "|" {
			t.Errorf("unexpected row %q or delimiter %q: %v", body, r.Header.Get("line_delimiter"), err)
		}
		if !strings.HasPrefix(r.Header.Get("label"), "test_") {
			t.Errorf("unexpected label %q", r.Header.Get("label"))
		}
		io.WriteString(w, `{"Status":"Success"}`)
	}))
	defer s.Close()
	c := testOutput(t, s.URL, outputs.NewNilObserver(), map[string]interface{}{
		"database": "db?", "table": "%{[target]}", "label_prefix": "test",
		"codec_format_string": "%{[message]}", "line_delimiter": ";", "headers.Line_Delimiter": "|",
	})[0]
	b := outest.NewBatch(beat.Event{Fields: common.MapStr{"target": "log%zz/#\n", "message": "row"}})
	require.NoError(t, c.Publish(context.Background(), b))
	require.Equal(t, outest.BatchACK, b.Signals[0].Tag)
}

func TestMixedDeliveryRetry(t *testing.T) {
	for _, table := range []string{"logs", "%{[target]}"} {
		t.Run(table, func(t *testing.T) {
			var mu sync.Mutex
			var bodies []string
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				data, _ := io.ReadAll(r.Body)
				mu.Lock()
				defer mu.Unlock()
				bodies = append(bodies, string(data))
				if len(bodies) <= 2 {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				io.WriteString(w, `{"Status":"Success"}`)
			}))
			defer s.Close()
			c := testOutput(t, s.URL, outputs.NewNilObserver(), map[string]interface{}{
				"max_retries": 1, "table": table, "codec_format_string": "%{[message]}",
			})[0]
			b := outest.NewBatch(
				beat.Event{Fields: common.MapStr{"target": "logs", "message": "expired"}},
				beat.Event{Fields: common.MapStr{"target": "logs", "message": "keep"}},
			)
			b.Events()[1].Flags = publisher.GuaranteedSend
			require.Error(t, c.Publish(context.Background(), b))
			require.Equal(t, outest.BatchRetryEvents, b.Signals[0].Tag)
			require.Len(t, b.Signals[0].Events, 2)

			// At the retry limit Beats retains only guaranteed events.
			next := outest.NewBatch(beat.Event{})
			for _, event := range b.Signals[0].Events {
				if event.Guaranteed() {
					next.Events()[0] = event
				}
			}
			require.NoError(t, c.Publish(context.Background(), next))
			require.Equal(t, outest.BatchACK, next.Signals[0].Tag)
			mu.Lock()
			defer mu.Unlock()
			require.Len(t, bodies, 3)
			require.ElementsMatch(t, []string{"expired\n", "keep\n"}, bodies[:2])
			require.Equal(t, "keep\n", bodies[2])
		})
	}
}

func TestConcurrentWorkers(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var row map[string]interface{}
		if err := json.NewDecoder(r.Body).Decode(&row); err != nil || row["message"] != "row" {
			t.Errorf("wrong row: %v", err)
		}
		io.WriteString(w, `{"Status":"Success"}`)
	}))
	defer s.Close()
	clients := testOutput(t, s.URL, outputs.NewNilObserver(), map[string]interface{}{"worker": 4})
	var wg sync.WaitGroup
	for _, c := range clients {
		c := c
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 12; i++ {
				b := outest.NewBatch(beat.Event{Fields: common.MapStr{"message": "row"}})
				if err := c.Publish(context.Background(), b); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
}

func TestInvalidConfig(t *testing.T) {
	for _, option := range []map[string]interface{}{
		{"fenodes": []string{""}}, {"worker": 0}, {"workers": 0},
		{"json_fields": map[string]string{"x": "message"}, "codec_format_string": "%{[message]}"},
		{"json_fields": map[string]string{"x": "message"}, "codec.json.pretty": true},
	} {
		cfg := common.MustNewConfigFrom(map[string]interface{}{"fenodes": []string{"localhost"}, "user": "test", "database": "db", "table": "events"})
		require.NoError(t, cfg.Merge(common.MustNewConfigFrom(option)))
		_, err := makeDoris(nil, beat.Info{}, outputs.NewNilObserver(), cfg)
		require.Error(t, err, "%v", option)
	}
}

func TestEmptyTableMapping(t *testing.T) {
	cfg := common.MustNewConfigFrom(map[string]interface{}{
		"tables": []map[string]interface{}{{"table": "prod", "mappings": map[string]string{"dev": "logs"}}},
	})
	selector, err := buildTableSelector(cfg)
	require.NoError(t, err)
	c := client{selector: selector}
	events := []publisher.Event{{}, {}}
	require.Empty(t, c.groupEvents(events))
	c.defaultTable = "fallback"
	groups := c.groupEvents(events)
	require.Len(t, groups, 1)
	require.Equal(t, "fallback", groups[0].load.table)
	require.Len(t, groups[0].events, 2)
}

func TestMissingMetadata(t *testing.T) {
	fields := jsonFields{"id": "@metadata._id", "nullable": "explicit"}
	for _, meta := range []common.MapStr{nil, {"other": "value"}} {
		row, err := fields.Encode("", &beat.Event{Meta: meta, Fields: common.MapStr{"explicit": nil}})
		require.NoError(t, err)
		require.JSONEq(t, `{"id":"","nullable":null}`, string(row))
	}
}

func TestLegacyFormatOverridesCodec(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		if string(data) != "row\n" {
			t.Errorf("unexpected payload %q", data)
		}
		io.WriteString(w, `{"Status":"Success"}`)
	}))
	defer s.Close()
	c := testOutput(t, s.URL, outputs.NewNilObserver(), map[string]interface{}{
		"codec.json.pretty": false, "codec_format_string": "%{[message]}",
	})[0]
	b := outest.NewBatch(beat.Event{Fields: common.MapStr{"message": "row"}})
	require.NoError(t, c.Publish(context.Background(), b))
}
