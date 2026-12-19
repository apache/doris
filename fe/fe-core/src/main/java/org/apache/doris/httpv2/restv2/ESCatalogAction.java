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

package org.apache.doris.httpv2.restv2;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.util.JsonUtil;
import org.apache.doris.connector.spi.rest.ConnectorRestPassthrough;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.httpv2.entity.ResponseEntityBuilder;
import org.apache.doris.httpv2.exception.BadRequestException;
import org.apache.doris.httpv2.rest.RestBaseController;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.qe.ConnectContext;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.base.Strings;
import com.google.common.collect.Maps;
import com.google.common.net.UrlEscapers;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RestController;

import java.io.BufferedReader;
import java.io.IOException;
import java.util.Map;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/rest/v2/api/es_catalog")
public class ESCatalogAction extends RestBaseController {

    private static final Logger LOG = LogManager.getLogger(ESCatalogAction.class);
    private static final String CATALOG = "catalog";
    private static final String TABLE = "table";

    private Object handleRequest(HttpServletRequest request, HttpServletResponse response,
            String operation) {
        executeCheckPassword(request, response);
        // Raw ES DSL can reference other indices (e.g. terms lookup), bypassing table-level SQL grants.
        checkGlobalAuth(ConnectContext.get(), PrivPredicate.ADMIN);

        if (needRedirect(request.getScheme())) {
            return redirectToHttps(request);
        }

        // Read the raw DSL before getParameter() can consume a form-typed POST body.
        String body = null;
        if ("_search".equals(operation)) {
            try {
                body = getRequestBody(request);
            } catch (IOException e) {
                return ResponseEntityBuilder.okWithCommonError(e.getMessage());
            }
        }
        Map<String, Object> resultMap = Maps.newHashMap();
        Env env = Env.getCurrentEnv();
        String catalogName = request.getParameter(CATALOG);
        String tableName = request.getParameter(TABLE);
        if (Strings.isNullOrEmpty(catalogName)) {
            throw new BadRequestException("catalog is required");
        }
        String indexPath = encodeIndexName(tableName);
        CatalogIf catalog = env.getCatalogMgr().getCatalog(catalogName);
        if (!(catalog instanceof PluginDrivenExternalCatalog)
                || !"es".equals(((PluginDrivenExternalCatalog) catalog).getType())) {
            return ResponseEntityBuilder.badRequest("unknown ES Catalog: " + catalogName);
        }
        PluginDrivenExternalCatalog esCatalog = (PluginDrivenExternalCatalog) catalog;
        esCatalog.makeSureInitialized();
        // These endpoints emulate the ES HTTP API, so they need the connector to forward the request. A
        // connector that cannot is not usable here; probe rather than call and catch.
        ConnectorRestPassthrough rest = esCatalog.getConnector().getRestPassthrough();
        if (rest == null) {
            return ResponseEntityBuilder.badRequest("unknown ES Catalog: " + catalogName);
        }
        String result = rest.executeRestRequest(indexPath + "/" + operation, body);
        ObjectNode jsonResult = JsonUtil.parseObject(result);

        resultMap.put("catalog", catalogName);
        resultMap.put("table", tableName);
        resultMap.put("result", jsonResult);

        return ResponseEntityBuilder.ok(resultMap);
    }

    @RequestMapping(path = "/get_mapping", method = RequestMethod.GET)
    public Object getMapping(HttpServletRequest request, HttpServletResponse response) {
        return handleRequest(request, response, "_mapping");
    }

    @RequestMapping(path = "/search", method = RequestMethod.POST)
    public Object search(HttpServletRequest request, HttpServletResponse response) {
        return handleRequest(request, response, "_search");
    }

    private String encodeIndexName(String indexName) {
        String error = "table must name a single Elasticsearch index or alias";
        // Keep selector/REST prefixes unsupported, including aliases created before ES 5.1.
        // Use a replacement alias without an '_', '+', or '-' prefix on both routes.
        if (Strings.isNullOrEmpty(indexName) || ".".equals(indexName) || "..".equals(indexName)
                || "_+-".indexOf(indexName.charAt(0)) >= 0) {
            throw new BadRequestException(error);
        }
        // Reject URL delimiters and ES expressions that can select additional indices.
        // ':' also selects remote clusters in search. Reject legacy ES 6.8 names such as
        // 'orders:archive' on both routes; use a colon-free local alias for those indices.
        String forbidden = "\\/*?\"<>| ,#:";
        for (int i = 0; i < indexName.length(); i++) {
            char ch = indexName.charAt(i);
            if (forbidden.indexOf(ch) >= 0 || Character.isISOControl(ch)) {
                throw new BadRequestException(error);
            }
        }
        // Escape the servlet-decoded name as literal data: '%2f' must become '%252f'.
        // Elasticsearch 6.8 decodes '+' as a space even in path parameters.
        return UrlEscapers.urlPathSegmentEscaper().escape(indexName).replace("+", "%2B");
    }

    private String getRequestBody(HttpServletRequest request) throws IOException {
        BufferedReader reader = request.getReader();
        return reader.lines().collect(Collectors.joining(System.lineSeparator()));
    }
}
