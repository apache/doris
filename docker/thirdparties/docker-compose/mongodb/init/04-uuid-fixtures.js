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

const fixture = db.getSiblingDB('uuid_transport');
for (const name of ['uuid_values', 'uuid_mixed', 'uuid_nested_mixed', 'uuid_legacy']) fixture.getCollection(name).drop();
const low = UUID('00112233-4455-6677-8899-aabbccddeeff');
const high = UUID('fedcba98-7654-3210-8123-456789abcdef');
const legacy = BinData(3, 'ABEiM0RVZneImaq7zN3u/w==');
const plain = BinData(0, 'ABEiM0RVZneImaq7zN3u/w==');
fixture.uuid_values.insertMany([
 {_id:1, u:low, items:[low,null,high], nested:{u:high, items:[null,low]}, raw:plain, legacy:legacy},
 {_id:2, u:high, items:[], nested:{u:null, items:[]}, raw:BinData(0,''), legacy:legacy},
 {_id:3, u:null, items:null, nested:null},
 {_id:4}
]);
fixture.uuid_mixed.insertMany([
 {_id:1, u:low}, {_id:2, u:null}, {_id:3, u:legacy}, {_id:4, u:plain}, {_id:5, u:'00112233-4455-6677-8899-aabbccddeeff'}, {_id:6}
]);
fixture.uuid_nested_mixed.insertMany([
 {_id:1, items:[low,null,high], nested:{u:high, items:[null,low]}},
 {_id:2, items:[low,legacy], nested:{u:high, items:[low,legacy]}},
 {_id:3, items:[], nested:{u:null, items:[]}},
 {_id:4, items:null, nested:null}, {_id:5}
]);
fixture.uuid_legacy.insertMany([{_id:1, u:legacy},{_id:2,u:null},{_id:3}]);
