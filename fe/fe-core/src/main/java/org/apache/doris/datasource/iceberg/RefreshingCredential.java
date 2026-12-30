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

package org.apache.doris.datasource.iceberg;

import java.time.Duration;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * One immutable credential at a time for one authorization scope. The connector owns the scope and
 * supplies the authenticated loader on demand, so this cache never needs to retain a session or run a timer.
 */
public final class RefreshingCredential<T> {
    private final Function<T, OptionalLong> expiresAtMillis;
    private final long refreshAheadMillis;
    private final long maxAgeMillis;
    private final LongSupplier clock;
    private CompletableFuture<T> inFlight;
    private T current;
    private long refreshAt;

    public RefreshingCredential(T initial, Function<T, OptionalLong> expiresAtMillis,
            Duration refreshAhead, Duration maxAge, LongSupplier clock) {
        this.expiresAtMillis = expiresAtMillis;
        this.refreshAheadMillis = refreshAhead.toMillis();
        this.maxAgeMillis = maxAge.toMillis();
        this.clock = clock;
        if (refreshAheadMillis < 0 || maxAgeMillis <= 0) {
            throw new IllegalArgumentException("Invalid credential refresh interval");
        }
        install(initial, true);
    }

    public T get(Supplier<T> refresh) {
        CompletableFuture<T> attempt;
        boolean owner;
        synchronized (this) {
            if (clock.getAsLong() < refreshAt) {
                return current;
            }
            // Share failures too. Queued readers must not each pay for another remote timeout.
            owner = inFlight == null;
            if (owner) {
                inFlight = new CompletableFuture<>();
            }
            attempt = inFlight;
        }
        if (!owner) {
            try {
                return attempt.join();
            } catch (CompletionException e) {
                if (e.getCause() instanceof RuntimeException) {
                    throw (RuntimeException) e.getCause();
                }
                throw e;
            }
        }

        try {
            T value = refresh.get();
            synchronized (this) {
                install(value, false);
            }
            attempt.complete(value);
            return value;
        } catch (RuntimeException | Error failure) {
            attempt.completeExceptionally(failure);
            throw failure;
        } finally {
            synchronized (this) {
                inFlight = null;
            }
        }
    }

    private void install(T value, boolean initial) {
        long now = clock.getAsLong();
        long deadline = now + maxAgeMillis;
        OptionalLong expiry = expiresAtMillis.apply(Objects.requireNonNull(value));
        if (expiry.isPresent()) {
            long expires = expiry.getAsLong();
            if (!initial && expires <= now) {
                throw new IllegalStateException("Refreshed credential has already expired");
            }
            // A newly issued, short-lived credential must not cause a refresh on every request.
            long margin = initial ? refreshAheadMillis : Math.min(refreshAheadMillis, (expires - now) / 2);
            deadline = expires <= now ? now : Math.min(deadline, expires - margin);
        }
        current = value;
        refreshAt = deadline;
    }
}
