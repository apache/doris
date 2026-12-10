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

package org.apache.doris.common;

import org.apache.doris.common.util.NumericRange;
import org.apache.doris.qe.QueryAuditPolicy;

import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.File;
import java.io.FileOutputStream;
import java.io.FileReader;
import java.io.IOException;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class ConfigBase {
    private static final Logger LOG = LogManager.getLogger(ConfigBase.class);

    @Retention(RetentionPolicy.RUNTIME)
    public @interface ConfField {
        boolean mutable() default false;

        boolean masterOnly() default false;

        // Bounds apply to startup files and runtime updates before a value is stored.
        String minValue() default "";

        String maxValue() default "";

        // If true, the value is a secret (e.g. a token or password) and is masked in every
        // config dump API (Config.dump / getConfigInfo), so it is never returned in plaintext.
        boolean sensitive() default false;

        String comment() default "";

        VariableAnnotation varType() default VariableAnnotation.NONE;

        Class<? extends ConfHandler> callback() default DefaultConfHandler.class;

        String callbackClassString() default "";

        // description for this config item.
        String description() default "TODO";

        // Enum options for this config item, if it has.
        String[] options() default {};
    }

    public interface ConfHandler {
        void handle(Field field, String confVal) throws Exception;
    }

    public static class DefaultConfHandler implements ConfHandler {
        @Override
        public void handle(Field field, String confVal) throws Exception {
            setConfigField(field, confVal);
        }
    }

    public static class RegexConfHandler implements ConfHandler {
        @Override
        public void handle(Field field, String confVal) throws Exception {
            Pattern.compile(confVal.trim());
            setConfigField(field, confVal);
        }
    }

    // The value must be one of the annotation's options; stored as the option's own spelling.
    public static class OptionsConfHandler implements ConfHandler {
        @Override
        public void handle(Field field, String confVal) throws Exception {
            setConfigField(field, checkedOption(field, confVal));
        }

        // Pure validation shared by startup loading and dynamic updates.
        private static String checkedOption(Field field, String confVal) throws ConfigException {
            for (String option : field.getAnnotation(ConfField.class).options()) {
                if (option.equalsIgnoreCase(confVal.trim())) {
                    return option;
                }
            }
            throw new ConfigException("Config '" + field.getName() + "' must be one of "
                    + String.join(", ", field.getAnnotation(ConfField.class).options()));
        }
    }

    static class CommaSeparatedIntersectConfHandler implements ConfHandler {
        @Override
        public void handle(Field field, String newVal) throws Exception {
            String oldVal = String.valueOf(field.get(null));
            Set<String> oldSets = Sets.newHashSet(oldVal.split(","));
            Set<String> newSets = Sets.newHashSet(newVal.split(","));
            if (!oldSets.removeAll(newSets)) {
                throw new ConfigException("Config '" + field.getName()
                    + "' must have intersection between the configs");
            }
            setConfigField(field, newVal);
        }
    }

    static class PartitionInvertedIndexStorageFormatRolloutConfHandler implements ConfHandler {
        @Override
        public void handle(Field field, String confVal) throws Exception {
            confVal = confVal.trim();
            if (!"true".equalsIgnoreCase(confVal) && !"false".equalsIgnoreCase(confVal)) {
                throw new IllegalArgumentException("value must be true or false");
            }
            boolean enabled = Boolean.parseBoolean(confVal);
            if (!enabled && field.getBoolean(null)) {
                throw new IllegalStateException("can only be enabled and cannot be disabled");
            }
            setConfigField(field, confVal);
        }
    }

    private static String confFile;
    private static String customConfFile;
    private static String lastReadableCustomAuditPolicy;
    public static Class<? extends ConfigBase> confClass;
    public static Map<String, Field> confFields;

    private static String ldapConfFile;
    private static String ldapCustomConfFile;
    public static Class<? extends ConfigBase> ldapConfClass;

    public static Map<String, Field> ldapConfFields = Maps.newHashMap();

    private boolean isLdapConfig = false;

    public void init(String configFile) throws Exception {
        if (this instanceof Config) {
            confClass = this.getClass();
            confFile = configFile;
            confFields = Maps.newHashMap();
            for (Field field : confClass.getFields()) {
                ConfField confField = field.getAnnotation(ConfField.class);
                if (confField == null) {
                    continue;
                }
                confFields.put(field.getName(), field);
                confFields.put(confField.varType().getPrefix() + field.getName(), field);
            }

            initConf(confFile);
        } else if (this instanceof LdapConfig) {
            isLdapConfig = true;
            ldapConfClass = this.getClass();
            ldapConfFile = configFile;
            for (Field field : ldapConfClass.getFields()) {
                ConfField confField = field.getAnnotation(ConfField.class);
                if (confField == null) {
                    continue;
                }
                ldapConfFields.put(field.getName(), field);
                ldapConfFields.put(confField.varType().getPrefix() + field.getName(), field);
            }
            initConf(ldapConfFile);
        }
    }

    public static Field getField(String name) {
        return confFields.get(name);
    }

    public void initCustom(String customConfFile) throws Exception {
        this.customConfFile = customConfFile;
        lastReadableCustomAuditPolicy = null;
        File file = new File(customConfFile);
        if (file.exists() && file.isFile()) {
            // customConfFile is introduced in version 0.14, for compatibility, check if it exist
            // config in customConfFile will overwrite the config in confFile
            lastReadableCustomAuditPolicy = initConf(customConfFile);
        }
    }

    private String initConf(String confFile) throws Exception {
        Properties props = new Properties();
        try (FileReader fr = new FileReader(confFile)) {
            props.load(fr);
        }
        String auditPolicy = props.getProperty(QueryAuditPolicy.QUERY_AUDIT_ALWAYS_ON);
        replacedByEnv(props);
        setFields(props, isLdapConfig);
        warnUnknownConfigKeys(confFile, props);
        return auditPolicy;
    }

    // Keys that start with an uppercase letter and consist only of uppercase letters,
    // digits and underscores (e.g. JAVA_OPTS, LOG_DIR) are exported as environment
    // variables by bin/start_fe.sh and are not Doris config fields, so they must not
    // be reported as unknown.
    private static final Pattern ENV_STYLE_KEY_PATTERN = Pattern.compile("[A-Z][A-Z0-9_]*");

    // Emit a warning for every key present in the config file that does not correspond
    // to a known config field. Such keys (typos or configs removed in a newer version)
    // are silently ignored by setFields(), so without this warning operators would have
    // no feedback that the value is not taking effect. FE startup is not affected.
    private void warnUnknownConfigKeys(String confFile, Properties props) {
        Map<String, Field> fieldMap = isLdapConfig ? ldapConfFields : confFields;
        if (fieldMap == null) {
            return;
        }
        for (String key : props.stringPropertyNames()) {
            if (ENV_STYLE_KEY_PATTERN.matcher(key).matches()) {
                continue;
            }
            if (fieldMap.containsKey(key)) {
                continue;
            }
            System.err.println(String.format(
                    "[WARN] Unknown config '%s' in %s is ignored, please check whether it is a typo "
                            + "or has been removed in this version.", key, confFile));
        }
    }

    // Placeholder returned instead of a sensitive config's real value in any dump API.
    public static final String SENSITIVE_CONF_MASK = "********";

    // Mask the value of a sensitive config (a non-empty secret) so it is never dumped in plaintext.
    // An empty value is left as-is: it reveals nothing and keeps "unset" visible.
    private static String maskIfSensitive(Field field, String value) {
        ConfField anno = field.getAnnotation(ConfField.class);
        if (anno != null && anno.sensitive() && !Strings.isNullOrEmpty(value)) {
            return SENSITIVE_CONF_MASK;
        }
        return value;
    }

    public static HashMap<String, String> dump() {
        HashMap<String, String> map = new HashMap<>();
        Field[] fields = confClass.getFields();
        for (Field f : fields) {
            ConfField anno = f.getAnnotation(ConfField.class);
            if (anno != null) {
                map.put(f.getName(), maskIfSensitive(f, getConfValue(f)));
            }
        }
        return map;
    }

    public static String getConfValue(Field field) {
        try {
            if (field.getType().isArray()) {
                switch (field.getType().getSimpleName()) {
                    case "boolean[]":
                        return Arrays.toString((boolean[]) field.get(null));
                    case "char[]":
                        return Arrays.toString((char[]) field.get(null));
                    case "byte[]":
                        return Arrays.toString((byte[]) field.get(null));
                    case "short[]":
                        return Arrays.toString((short[]) field.get(null));
                    case "int[]":
                        return Arrays.toString((int[]) field.get(null));
                    case "long[]":
                        return Arrays.toString((long[]) field.get(null));
                    case "float[]":
                        return Arrays.toString((float[]) field.get(null));
                    case "double[]":
                        return Arrays.toString((double[]) field.get(null));
                    default:
                        return Arrays.toString((Object[]) field.get(null));
                }
            } else {
                return String.valueOf(field.get(null));
            }
        } catch (Exception e) {
            return String.format("Failed to get config %s: %s", field.getName(), e.getMessage());
        }
    }

    // there is some config in fe.conf like:
    // config_key={CONFIG_VALUE}
    // the "CONFIG_VALUE" should be replaced be env variable CONFIG_VALUE
    private void replacedByEnv(Properties props) throws Exception {
        // pattern to match string like "{CONFIG_VALUE}"
        Pattern pattern = Pattern.compile("\\$\\{([^}]*)\\}");
        for (String key : props.stringPropertyNames()) {
            String value = props.getProperty(key);
            Matcher m = pattern.matcher(value);
            while (m.find()) {
                String envValue = System.getProperty(m.group(1));
                envValue = (envValue != null) ? envValue : System.getenv(m.group(1));
                if (envValue != null) {
                    value = value.replace("${" + m.group(1) + "}", envValue);
                } else {
                    throw new Exception("no such env variable: " + m.group(1));
                }
            }
            props.setProperty(key, value);
        }
    }

    private static void setFields(Properties props, boolean isLdapConfig) throws Exception {
        Class<? extends ConfigBase> theClass = isLdapConfig ? ldapConfClass : confClass;
        Field[] fields = theClass.getFields();
        for (Field f : fields) {
            // ensure that field has "@ConfField" annotation
            ConfField anno = f.getAnnotation(ConfField.class);
            if (anno == null) {
                continue;
            }

            // ensure that field has property string
            String confKey = f.getName();
            String confVal = props.getProperty(confKey, props.getProperty(anno.varType().getPrefix() + confKey));
            if (confVal == null) {
                continue;
            }

            try {
                // Regex validation must run at startup too; a bad masking rule cannot reach query rendering.
                if (anno.callback() == RegexConfHandler.class) {
                    new RegexConfHandler().handle(f, confVal);
                    continue;
                }
                // Other runtime callbacks can have side effects; only pure validators run at startup.
                if (anno.callback() == OptionsConfHandler.class) {
                    confVal = OptionsConfHandler.checkedOption(f, confVal);
                }
                if (confVal.isEmpty()) {
                    continue;
                }
                setConfigField(f, confVal);
            } catch (Exception e) {
                String msg = String.format("Failed to set config, name: %s, value: %s", f.getName(), confVal);
                throw new IllegalArgumentException(msg, e);
            }
        }
    }

    private static void setConfigField(Field f, String confVal) throws Exception {
        confVal = confVal.trim();
        ConfField bounds = f.getAnnotation(ConfField.class);
        NumericRange.check(f.getName(), confVal, bounds.minValue(), bounds.maxValue());

        String[] sa = confVal.split(",");
        for (int i = 0; i < sa.length; i++) {
            sa[i] = sa[i].trim();
        }
        if (Strings.isNullOrEmpty(confVal)) {
            // if confVal is empty, confVal.split(",") will be [""]
            // so reset it with an empty array
            sa = new String[0];
        }

        // set config field
        switch (f.getType().getSimpleName()) {
            case "short":
                f.setShort(null, Short.parseShort(confVal));
                break;
            case "int":
                f.setInt(null, Integer.parseInt(confVal));
                break;
            case "long":
                f.setLong(null, Long.parseLong(confVal));
                break;
            case "double":
                f.setDouble(null, Double.parseDouble(confVal));
                break;
            case "boolean":
                if (isBoolean(confVal)) {
                    f.setBoolean(null, Boolean.parseBoolean(confVal));
                }
                break;
            case "String":
                f.set(null, confVal);
                break;
            case "short[]":
                short[] sha = new short[sa.length];
                for (int i = 0; i < sha.length; i++) {
                    sha[i] = Short.parseShort(sa[i]);
                }
                f.set(null, sha);
                break;
            case "int[]":
                int[] ia = new int[sa.length];
                for (int i = 0; i < ia.length; i++) {
                    ia[i] = Integer.parseInt(sa[i]);
                }
                f.set(null, ia);
                break;
            case "long[]":
                long[] la = new long[sa.length];
                for (int i = 0; i < la.length; i++) {
                    la[i] = Long.parseLong(sa[i]);
                }
                f.set(null, la);
                break;
            case "double[]":
                double[] da = new double[sa.length];
                for (int i = 0; i < da.length; i++) {
                    da[i] = Double.parseDouble(sa[i]);
                }
                f.set(null, da);
                break;
            case "boolean[]":
                boolean[] ba = new boolean[sa.length];
                for (int i = 0; i < ba.length; i++) {
                    if (isBoolean(sa[i])) {
                        ba[i] = Boolean.parseBoolean(sa[i]);
                    }
                }
                f.set(null, ba);
                break;
            case "String[]":
                f.set(null, sa);
                break;
            default:
                throw new Exception("unknown type: " + f.getType().getSimpleName());
        }
    }

    private static boolean isBoolean(String s) {
        if (s.equalsIgnoreCase("true") || s.equalsIgnoreCase("false")) {
            return true;
        }
        throw new IllegalArgumentException("type mismatch");
    }

    public static synchronized void setMutableConfig(String key, String value) throws ConfigException {
        Field field = confFields.get(key);
        if (field == null) {
            if (ldapConfFields.containsKey(key)) {
                field = ldapConfFields.get(key);
            } else {
                throw new ConfigException("Config '" + key + "' does not exist");
            }
        }

        ConfField anno = field.getAnnotation(ConfField.class);
        if (!anno.mutable()) {
            throw new ConfigException("Config '" + key + "' is not mutable");
        }

        try {
            // Reject invalid values before a callback can change a pool or another live resource.
            NumericRange.check(key, value, anno.minValue(), anno.maxValue());
            anno.callback().newInstance().handle(field, value);
        } catch (Exception e) {
            throw new ConfigException("Failed to set config '" + key + "'. err: " + e.getMessage());
        }

        String callbackClassString = anno.callbackClassString();
        if (!Strings.isNullOrEmpty(callbackClassString)) {
            try {
                ConfHandler confHandler = (ConfHandler) Class.forName(anno.callbackClassString()).newInstance();
                confHandler.handle(field, value);
            } catch (Exception e) {
                throw new ConfigException("Failed to set config '" + key + "'. err: " + e.getMessage());
            }
        }

        LOG.info("set config {} to {}", key, value);
    }

    /**
     * Get display name of experimental configs.
     * For an experimental/deprecated config, the given "configsToFilter" contains both config w/o
     * "experimental_/deprecated_" prefix.
     *
     * @param configsToFilter
     * @param allConfigs
     */
    private static void getDisplayConfigInfo(Map<String, Field> configsToFilter, Map<String, Field> allConfigs) {
        for (Map.Entry<String, Field> e : configsToFilter.entrySet()) {
            Field f = e.getValue();
            ConfField confField = f.getAnnotation(ConfField.class);

            if (!e.getKey().startsWith(confField.varType().getPrefix())) {
                continue;
            }
            allConfigs.put(e.getKey(), f);
        }
    }

    public static synchronized List<List<String>> getConfigInfo(PatternMatcher matcher) {
        Map<String, Field> allConfFields = Maps.newHashMap();
        getDisplayConfigInfo(confFields, allConfFields);
        getDisplayConfigInfo(ldapConfFields, allConfFields);

        return allConfFields.entrySet().stream().sorted(Map.Entry.comparingByKey()).flatMap(e -> {
            String confKey = e.getKey();
            Field f = e.getValue();
            ConfField confField = f.getAnnotation(ConfField.class);
            if (matcher == null || matcher.match(confKey)) {
                List<String> config = Lists.newArrayList();
                config.add(confKey);
                String value = getConfValue(f);
                // For compatibility, this PR #32933 change the log dir's config logic,
                // and deprecate the `sys_log_dir` config.
                if (confKey.equals("sys_log_dir") && Strings.isNullOrEmpty(value)) {
                    value = System.getenv("DORIS_HOME") + "/log";
                }
                value = maskIfSensitive(f, value);
                config.add(value);
                config.add(f.getType().getSimpleName());
                config.add(String.valueOf(confField.mutable()));
                config.add(String.valueOf(confField.masterOnly()));
                config.add(confField.comment());
                return Stream.of(config);
            } else {
                return Stream.empty();
            }
        }).collect(Collectors.toList());
    }

    public static synchronized boolean checkIsMasterOnly(String key) {
        Field f = confFields.get(key);
        if (f == null) {
            return false;
        }

        ConfField anno = f.getAnnotation(ConfField.class);
        return anno != null && anno.mutable() && anno.masterOnly();
    }

    // use synchronized to make sure only one thread modify this file
    public static synchronized void persistConfig(Map<String, String> customConf, boolean resetPersist)
            throws IOException {
        File file = new File(customConfFile);
        if (!file.exists()) {
            file.getParentFile().mkdirs();
            file.createNewFile();
        }
        Properties props = new Properties();
        String auditPolicy;
        try (FileReader fr = new FileReader(file)) {
            props.load(fr);
            auditPolicy = props.getProperty(QueryAuditPolicy.QUERY_AUDIT_ALWAYS_ON);
        } catch (IllegalArgumentException e) {
            if (!resetPersist) {
                throw e;
            }
            // Reset must still repair an invalid overlay. Keep the opt-in from the last readable version.
            LOG.warn("Resetting malformed custom configuration", e);
            auditPolicy = lastReadableCustomAuditPolicy;
        }

        if (resetPersist) {
            props.clear();
            if (auditPolicy != null) {
                props.setProperty(QueryAuditPolicy.QUERY_AUDIT_ALWAYS_ON, auditPolicy);
            }
        }

        for (Map.Entry<String, String> entry : customConf.entrySet()) {
            props.setProperty(entry.getKey(), entry.getValue());
        }

        try (FileOutputStream fos = new FileOutputStream(file)) {
            props.store(fos, "THIS IS AN AUTO GENERATED CONFIG FILE.\n"
                    + "You can modify this file manually, and the configurations in this file\n"
                    + "will overwrite the configurations in fe.conf");
        }
        lastReadableCustomAuditPolicy = props.getProperty(QueryAuditPolicy.QUERY_AUDIT_ALWAYS_ON);
    }

    public static int getConfigNumByVariableAnnotation(VariableAnnotation type) {
        int num = 0;
        for (Field field : Config.class.getFields()) {
            ConfField confField = field.getAnnotation(ConfField.class);
            if (confField == null) {
                continue;
            }
            if (confField.varType() == type) {
                ++num;
            }
        }
        return num;
    }

    /**
     * Reads a single string config value from the effective FE config files (fe.conf overlaid by
     * fe_custom.conf if present) without mutating or reloading unrelated config fields.
     */
    public static String readEffectiveConfigValue(String key) throws IOException {
        return readEffectiveConfigValue(key, confFile, customConfFile);
    }

    public static synchronized String readEffectiveConfigValue(
            String key, String baseConfPath, String customConfPath) throws IOException {
        if (Strings.isNullOrEmpty(baseConfPath)) {
            throw new IOException("FE config file path is not initialized");
        }
        Properties merged = loadConfigProperties(baseConfPath, true);
        if (!Strings.isNullOrEmpty(customConfPath)) {
            File customFile = new File(customConfPath);
            if (customFile.exists()) {
                Properties customProps = loadConfigProperties(customConfPath, true);
                for (String propName : customProps.stringPropertyNames()) {
                    merged.setProperty(propName, customProps.getProperty(propName));
                }
            }
        }
        String rawValue = merged.getProperty(key);
        if (rawValue == null) {
            return "";
        }
        String resolved = resolveEnvValue(rawValue);
        return resolved.trim();
    }

    private static Properties loadConfigProperties(String path, boolean mustExist) throws IOException {
        File file = new File(path);
        if (!file.exists()) {
            if (mustExist) {
                throw new IOException("Config file does not exist: " + path);
            }
            return new Properties();
        }
        if (!file.isFile()) {
            throw new IOException("Config path is not a regular file: " + path);
        }
        Properties props = new Properties();
        try (FileReader fr = new FileReader(file)) {
            props.load(fr);
        } catch (IllegalArgumentException e) {
            throw new IOException("Failed to parse config file: " + path, e);
        }
        return props;
    }

    private static String resolveEnvValue(String value) throws IOException {
        Pattern pattern = Pattern.compile("\\$\\{([^}]*)\\}");
        Matcher m = pattern.matcher(value);
        String resolved = value;
        while (m.find()) {
            String envName = m.group(1);
            String envValue = System.getProperty(envName);
            envValue = (envValue != null) ? envValue : System.getenv(envName);
            if (envValue == null) {
                throw new IOException("No such env variable: " + envName);
            }
            resolved = resolved.replace("${" + envName + "}", envValue);
        }
        return resolved;
    }
}
