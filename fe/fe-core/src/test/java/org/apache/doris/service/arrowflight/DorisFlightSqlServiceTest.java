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

package org.apache.doris.service.arrowflight;

import org.apache.doris.common.Config;
import org.apache.doris.common.ConfigBase;
import org.apache.doris.common.ConfigException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;

public class DorisFlightSqlServiceTest {
    @Test
    public void testTicketLifetimeBounds() throws Exception {
        Field field = Config.class.getField("arrow_flight_ticket_lifetime_seconds");
        ConfigBase.ConfHandler handler = field.getAnnotation(ConfigBase.ConfField.class)
                .callback().getDeclaredConstructor().newInstance();
        int previous = Config.arrow_flight_ticket_lifetime_seconds;
        try {
            handler.handle(field, "1");
            Assertions.assertEquals(1, Config.arrow_flight_ticket_lifetime_seconds);
            handler.handle(field, "86400");
            Assertions.assertEquals(86400, Config.arrow_flight_ticket_lifetime_seconds);
            Assertions.assertThrows(ConfigException.class, () -> handler.handle(field, "0"));
            Assertions.assertThrows(ConfigException.class, () -> handler.handle(field, "86401"));
            Assertions.assertEquals(86400, Config.arrow_flight_ticket_lifetime_seconds);
        } finally {
            Config.arrow_flight_ticket_lifetime_seconds = previous;
        }
    }

    @Test
    public void testTicketRetentionReservesAnActiveTokenSlot() {
        Assertions.assertFalse(DorisFlightSqlService.ticketRetentionWarning(10800, 12, 6).isPresent());
        Assertions.assertTrue(DorisFlightSqlService.ticketRetentionWarning(1, 12, 1).isPresent());
        Assertions.assertFalse(DorisFlightSqlService.ticketRetentionWarning(3600, 1, 2).isPresent());
        String warning = DorisFlightSqlService.ticketRetentionWarning(3601, 1, 2)
                .orElseThrow(AssertionError::new);
        Assertions.assertTrue(warning.contains("token_queue_size to at least 3"));
        Assertions.assertFalse(DorisFlightSqlService.ticketRetentionWarning(86400, 1, 25).isPresent());
        // TokenManager clamps nonpositive generation periods to one hour.
        Assertions.assertFalse(DorisFlightSqlService.ticketRetentionWarning(10800, 0, 4).isPresent());
        Assertions.assertTrue(DorisFlightSqlService.ticketRetentionWarning(10800, 0, 3).isPresent());
    }
}
