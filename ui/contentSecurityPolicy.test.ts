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

import { readFileSync } from 'node:fs';

import { describe, expect, it } from 'vitest';

import { contentSecurityPolicy } from './contentSecurityPolicy';

function scriptSources(html: string): string[] {
  const directive = contentSecurityPolicy(html).split('; ').find((value) => value.startsWith('script-src '));
  return directive?.split(' ').slice(1) ?? [];
}

describe('contentSecurityPolicy', () => {
  it('allows inline scripts by hash only', () => {
    expect(scriptSources('<script>alert(1)</script><script type="module" src="./a.js"></script>')).toEqual([
      "'self'", "'sha256-bhHHL3z2vDgxUt0W3dWQOrprscmda2Y5pLsLg4GF+pI='",
    ]);
  });

  it('allows the one inline script of index.html', () => {
    expect(scriptSources(readFileSync('index.html', 'utf8'))).toHaveLength(2);
  });

  it('computes the same hash for all line breaks', () => {
    expect(scriptSources('<script>\r\nalert(1)\r\n</script>'))
      .toEqual(scriptSources('<script>\nalert(1)\n</script>'));
  });
});
