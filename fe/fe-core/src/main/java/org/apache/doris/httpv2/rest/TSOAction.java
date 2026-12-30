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

package org.apache.doris.httpv2.rest;

import org.apache.doris.catalog.Env;
import org.apache.doris.httpv2.entity.ResponseEntityBuilder;
import org.apache.doris.tso.TSOService;
import org.apache.doris.tso.TSOTimestamp;

import com.google.common.collect.Maps;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * TSOAction is used to get TSO (Timestamp Oracle) information via HTTP interface.
 * This interface only allows retrieving TSO information without increasing the TSO value.
 *
 * Example usage:
 * GET /api/tso
 * GET /api/tso?local=true
 * Response:
 * {
 *   "window_end_physical_time": 1625097600000,
 *   "current_tso": 123456789012345678,
 *   "current_tso_physical_time": 1625097600000,
 *   "current_tso_logical_counter": 123
 * }
 */
@RestController
public class TSOAction extends RestBaseController {

    private static final Logger LOG = LogManager.getLogger(TSOAction.class);

    /**
     * Get current TSO information.
     * This interface only returns TSO information without increasing the TSO value.
     * Requests are forwarded to the master FE by default. Set local=true to query
     * the TSO state of the FE that receives the request.
     *
     * @param request  HTTP request
     * @param response HTTP response
     * @return ResponseEntity with TSO information including:
     *         - window_end_physical_time: The end time of the current TSO window
     *         - current_tso: The current composed TSO timestamp
     *         - current_tso_physical_time: The physical time part of current TSO
     *         - current_tso_logical_counter: The logical counter part of current TSO
     */
    @RequestMapping(path = "/api/tso", method = RequestMethod.GET)
    public Object getTSO(HttpServletRequest request, HttpServletResponse response) {
        if (!checkOpsToken(request)) {
            executeCheckPassword(request, response);
        }
        try {
            if (!Boolean.parseBoolean(request.getParameter("local")) && checkForwardToMaster(request)) {
                return forwardToMaster(request);
            }

            Env env = Env.getCurrentEnv();
            if (env == null || !env.isReady()) {
                LOG.warn("TSO HTTP API: FE is not ready");
                return ResponseEntityBuilder.badRequest("FE is not ready");
            }
            TSOService.TSOStatusSnapshot statusSnapshot = env.getTSOService().getStatusSnapshot();
            long currentTso = statusSnapshot.getCurrentTso();

            // Prepare response data with detailed TSO information
            Map<String, Object> result = Maps.newHashMap();
            result.put("window_end_physical_time", statusSnapshot.getWindowEndPhysicalTimeMs());
            result.put("current_tso", currentTso);
            result.put("current_tso_physical_time", TSOTimestamp.extractPhysicalTime(currentTso));
            result.put("current_tso_logical_counter", TSOTimestamp.extractLogicalCounter(currentTso));
            return ResponseEntityBuilder.ok(result);
        } catch (Exception e) {
            LOG.warn("Failed to get TSO information", e);
            return ResponseEntityBuilder.badRequest(e.getMessage());
        }
    }
}
