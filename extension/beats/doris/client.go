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
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/elastic/beats/v7/libbeat/logp"
	"github.com/elastic/beats/v7/libbeat/outputs"
	"github.com/elastic/beats/v7/libbeat/outputs/codec"
	"github.com/elastic/beats/v7/libbeat/outputs/outil"
	"github.com/elastic/beats/v7/libbeat/publisher"
	"github.com/google/uuid"
)

type client struct {
	urlPrefix, database       string
	defaultTable, labelPrefix string
	delimiter, index          string
	httpClient                *http.Client
	headers                   http.Header
	selector                  outil.Selector
	codec                     codec.Codec
	observer                  outputs.Observer
	logger                    *logp.Logger
	logRequest                bool
	limitedRetries            bool
	interval                  time.Duration
	last                      time.Time
	rows, bytes, failed       int
}

func (c *client) Connect() error { return nil }
func (c *client) Close() error   { return nil }
func (c *client) String() string { return fmt.Sprintf("doris{%s/%s}", c.urlPrefix, c.database) }

// A label identifies the entire serialized request, even if another worker retries it.
type load struct {
	table, label, body string
}

type group struct {
	load   *load
	events []publisher.Event
	err    error
}

const retryKey = "dorisLoad"

func (c *client) Publish(ctx context.Context, batch publisher.Batch) error {
	events := batch.Events()
	c.observer.NewBatch(len(events))
	groups := c.groupEvents(events)
	// Encode on the owning worker before sending different tables concurrently.
	var wg sync.WaitGroup
	for _, g := range groups {
		if g.load.body == "" {
			c.encode(g)
		}
		if len(g.events) == 0 {
			continue
		}
		if len(groups) == 1 {
			g.err = c.send(ctx, g.load)
		} else {
			wg.Add(1)
			go func(g *group) {
				defer wg.Done()
				g.err = c.send(ctx, g.load)
			}(g)
		}
	}
	wg.Wait()

	var retry []publisher.Event
	var errs []error
	acked, size := 0, 0
	for _, g := range groups {
		if g.err != nil {
			errs = append(errs, g.err)
			for _, event := range g.events {
				event.Cache.Put(retryKey, g.load)
				retry = append(retry, event)
			}
			continue
		}
		acked += len(g.events)
		size += len(g.load.body)
	}
	dropped := len(events) - acked - len(retry)
	c.observer.Acked(acked)
	c.observer.Dropped(dropped)
	c.observer.Failed(len(retry))
	c.report(acked, size, len(retry))
	if dropped > 0 {
		c.logger.Warnf("Dropped %d events without a target table or valid encoding", dropped)
	}
	if len(retry) > 0 {
		batch.RetryEvents(retry)
	} else {
		batch.ACK()
	}
	return errors.Join(errs...)
}

func (c *client) targetTable(event *publisher.Event) string {
	table, err := c.selector.Select(&event.Content)
	if err != nil || table == "" {
		return c.defaultTable
	}
	return table
}

func sameGuarantee(events []publisher.Event) bool {
	guaranteed := events[0].Guaranteed()
	for i := 1; i < len(events); i++ {
		if events[i].Guaranteed() != guaranteed {
			return false
		}
	}
	return true
}

func (c *client) groupEvents(events []publisher.Event) []*group {
	if len(events) == 0 {
		return nil
	}
	// Beats retries the failed subset as a batch, possibly on another worker.
	// Keep the exact request without adding fields to the event.
	if cached, _ := events[0].Cache.GetValue(retryKey); cached != nil {
		var groups []*group
		start := 0
		for i := 1; i < len(events); i++ {
			next, _ := events[i].Cache.GetValue(retryKey)
			if next != cached {
				groups = append(groups, &group{load: cached.(*load), events: events[start:i]})
				start, cached = i, next
			}
		}
		groups = append(groups, &group{load: cached.(*load), events: events[start:]})
		return groups
	}
	// At the retry limit Beats removes non-guaranteed events. Keep them in
	// separate requests so a cached body never replays expired rows.
	if c.selector.IsConst() && (!c.limitedRetries || sameGuarantee(events)) {
		table := c.targetTable(&events[0])
		if table == "" {
			return nil
		}
		return []*group{{load: &load{table: table}, events: events}}
	}
	type route struct {
		table      string
		guaranteed bool
	}
	byRoute := make(map[route]*group)
	var groups []*group
	for i := range events {
		e := &events[i]
		table := c.targetTable(e)
		if table == "" {
			continue
		}
		key := route{table, c.limitedRetries && e.Guaranteed()}
		g := byRoute[key]
		if g == nil {
			g = &group{load: &load{table: table}}
			groups = append(groups, g)
			byRoute[key] = g
		}
		g.events = append(g.events, *e)
	}
	return groups
}

func (c *client) encode(g *group) {
	var body strings.Builder
	var valid []publisher.Event
	for i := range g.events {
		row, err := c.codec.Encode(c.index, &g.events[i].Content)
		if err != nil {
			if valid == nil {
				c.logger.Warnf("Failed to encode event for %s: %v", g.load.table, err)
				valid = make([]publisher.Event, i, len(g.events))
				copy(valid, g.events[:i])
			}
			continue
		}
		if body.Cap() == 0 {
			// Bound the estimate so a single large first row cannot size the entire batch.
			size := len(row)
			if size > 2048 {
				size = 2048
			}
			body.Grow((size + len(c.delimiter)) * len(g.events))
		}
		body.Write(row)
		body.WriteString(c.delimiter)
		if valid != nil {
			valid = append(valid, g.events[i])
		}
	}
	if valid != nil {
		g.events = valid
	}
	g.load.body = body.String()
	mode := c.headers.Get("group_commit")
	if mode == "" || strings.EqualFold(mode, "off_mode") {
		g.load.label = c.labelPrefix + "_" + uuid.NewString()
	}
}

func (c *client) send(ctx context.Context, l *load) error {
	endpoint := fmt.Sprintf("%s/%s/%s/_stream_load", c.urlPrefix, url.PathEscape(c.database), url.PathEscape(l.table))
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint, strings.NewReader(l.body))
	if err != nil {
		return err
	}
	req.Header = c.headers.Clone()
	if l.label != "" {
		req.Header.Set("label", l.label)
	} else {
		req.Header.Del("label")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("stream load %s: HTTP %s", l.table, resp.Status)
	}
	var result struct {
		Status, ExistingJobStatus, Message, Label string
		Msg                                       string
		NumberFilteredRows                        int64
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return fmt.Errorf("stream load %s: %w", l.table, err)
	}
	if result.Status == "" {
		return fmt.Errorf("stream load %s: missing status (%s)", l.table, result.Msg)
	}
	if c.logRequest {
		c.logger.Infof("Stream load table=%s label=%s status=%s", l.table, result.Label, result.Status)
	}
	if result.NumberFilteredRows > 0 {
		c.logger.Warnf("Stream load table=%s filtered %d rows", l.table, result.NumberFilteredRows)
	}
	switch result.Status {
	case "Success", "Publish Timeout":
		return nil
	case "Label Already Exists":
		if l.label != "" && result.ExistingJobStatus == "FINISHED" {
			return nil
		}
	}
	return fmt.Errorf("stream load %s: status=%q job=%q message=%q", l.table, result.Status, result.ExistingJobStatus, result.Message)
}

// Report on the publish path so idle or closed outputs need no background goroutine.
func (c *client) report(rows, size, failed int) {
	if c.interval <= 0 {
		return
	}
	c.rows += rows
	c.bytes += size
	c.failed += failed
	elapsed := time.Since(c.last)
	if elapsed >= c.interval {
		c.logger.Infof("Stream load: %d events, %d failed attempts, %.0f events/s, %.2f MiB/s", c.rows, c.failed, float64(c.rows)/elapsed.Seconds(), float64(c.bytes)/elapsed.Seconds()/(1<<20))
		c.rows, c.bytes, c.failed = 0, 0, 0
		c.last = time.Now()
	}
}
