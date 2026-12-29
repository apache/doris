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

import { createHash } from 'node:crypto';

/**
 * Returns a policy that only runs the scripts of the Doris FE and the inline
 * scripts of the given page. The inline script of index.html cannot move to a
 * file, because it sets the base URL that is needed to load files.
 */
export function contentSecurityPolicy(html: string): string {
  // Browsers normalize line breaks before they compute the hash.
  const inlineScripts = html.replace(/\r\n?/g, '\n').matchAll(/<script>([\s\S]*?)<\/script>/g);
  const hashes = Array.from(inlineScripts)
    .map(([, source]) => `'sha256-${createHash('sha256').update(source).digest('base64')}'`);
  return [
    "default-src 'self'",
    ["script-src 'self'", ...hashes].join(' '),
    // Ant Design and CodeMirror create style elements.
    "style-src 'self' 'unsafe-inline'",
    "img-src 'self' data:",
    "object-src 'none'",
    "base-uri 'self'",
    "form-action 'self'",
  ].join('; ');
}
