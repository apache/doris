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

package org.apache.doris.qe;

import org.apache.doris.common.VariableAnnotation;

import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.util.Locale;

/**
 * Variable attribute definitions for session and global variables.
 */
public class VarAttrDef {
    // variable have this flag means that every session have a copy of this variable,
    // and can modify its own variable.
    public static final int SESSION = 1;
    // Variables with this flag have only one instance in one process.
    public static final int GLOBAL = 2;
    // Variables with this flag only exist in each session.
    public static final int SESSION_ONLY = 4;
    // Variables with this flag can only be read.
    public static final int READ_ONLY = 8;
    // Variables with this flag can not be seen with `SHOW VARIABLES` statement.
    public static final int INVISIBLE = 16;

    /**
     * Case normalization applied when assigning a String variable.
     */
    public enum StringCase {
        NONE,
        LOWER,
        UPPER
    }

    public static String normalizeString(StringCase stringCase, String value) {
        if (value == null || stringCase == null) {
            return value;
        }
        switch (stringCase) {
            case LOWER:
                return value.toLowerCase(Locale.ROOT);
            case UPPER:
                return value.toUpperCase(Locale.ROOT);
            default:
                return value;
        }
    }

    @Retention(RetentionPolicy.RUNTIME)
    public @interface VarAttr {
        // Name in show variables and set statement;
        String name();

        String[] alias() default {};

        int flag() default 0;

        // Empty bounds preserve variables with documented negative sentinels.
        String minValue() default "";

        String maxValue() default "";

        // the function name that check the VarAttr before setting it to sessionVariable
        // The checker takes a String and returns void; it throws an exception for invalid input.
        // Statement-only checkers are resolved on the field's declaring class and can be static.
        String checker() default "";

        // Check new SET inputs only. Replay and historical restoration apply the accepted value.
        boolean checkerOnSetOnly() default false;

        // could specify the setter method for a variable, not depend on reflect mechanism
        String setter() default "";

        // Case normalization applied when storing a String variable.
        StringCase stringCase() default StringCase.NONE;

        // Set to true if the variables need to be forwarded along with forward statement.
        boolean needForward() default false;

        // Set to true if this variable is fuzzy
        boolean fuzzy() default false;

        VariableAnnotation varType() default VariableAnnotation.NONE;

        // description for this config item
        String description() default "TODO";

        // Enum options for this config item, if it has.
        String[] options() default {};

        String convertBoolToLongMethod() default "";
        // If the variable affects the outcome, set it to true.
        // If this value is true, it will ignore needForward and enforce forwarding.
        boolean affectQueryResultInPlan() default false;

        boolean affectQueryResultInExecution() default false;
    }
}
