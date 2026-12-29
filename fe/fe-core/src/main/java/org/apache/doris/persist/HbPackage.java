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

package org.apache.doris.persist;

import org.apache.doris.catalog.TokenManager.TokenEntry;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.io.Writable;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.system.HeartbeatResponse;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.gson.annotations.SerializedName;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.List;

public class HbPackage implements Writable {

    @SerializedName("hbr")
    private List<HeartbeatResponse> hbResults = Lists.newArrayList();

    @SerializedName("tokens")
    private List<TokenEntry> tokens;
    @SerializedName("activeSigningTokenId")
    private String activeSigningTokenId;

    public HbPackage() {

    }

    public void addHbResponse(HeartbeatResponse result) {
        hbResults.add(result);
    }

    public List<HeartbeatResponse> getHbResults() {
        return hbResults;
    }

    public void setTokens(List<TokenEntry> tokens, String activeSigningTokenId) {
        this.tokens = ImmutableList.copyOf(tokens);
        this.activeSigningTokenId = activeSigningTokenId;
    }

    public List<TokenEntry> getTokens() {
        return tokens;
    }

    public String getActiveSigningTokenId() {
        return activeSigningTokenId;
    }

    public static HbPackage read(DataInput in) throws IOException {
        return GsonUtils.GSON.fromJson(Text.readString(in), HbPackage.class);
    }

    @Override
    public void write(DataOutput out) throws IOException {
        Text.writeString(out, GsonUtils.GSON.toJson(this));
    }
}
