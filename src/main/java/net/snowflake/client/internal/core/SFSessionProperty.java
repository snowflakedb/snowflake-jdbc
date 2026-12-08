package net.snowflake.client.internal.core;

import java.security.PrivateKey;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import net.snowflake.client.api.exception.ErrorCode;
import net.snowflake.client.api.http.HttpHeadersCustomizer;
import net.snowflake.client.internal.log.SFLogger;
import net.snowflake.client.internal.log.SFLoggerFactory;

/** session properties accepted for opening a new session. */
public enum SFSessionProperty {
  SERVER_URL("serverURL", true, String.class),
  USER("user", false, String.class),
  PASSWORD("password", false, String.class),
  ACCOUNT("account", true, String.class),
  DATABASE("database", false, String.class, "db"),
  SCHEMA("schema", false, String.class),
  PASSCODE_IN_PASSWORD("passcodeInPassword", false, Boolean.class),
  PASSCODE("passcode", false, String.class),
  TOKEN("token", false, String.class),
  ID_TOKEN_PASSWORD("id_token_password", false, String.class),
  ROLE("role", false, String.class),
  AUTHENTICATOR("authenticator", false, String.class),
  OKTA_USERNAME("oktausername", false, String.class),
  PRIVATE_KEY("privateKey", false, PrivateKey.class),
  OAUTH_REDIRECT_URI("oauthRedirectUri", false, String.class),
  OAUTH_CLIENT_ID("oauthClientID", false, String.class),
  OAUTH_CLIENT_SECRET("oauthClientSecret", false, String.class),
  OAUTH_SCOPE("oauthScope", false, String.class),
  OAUTH_AUTHORIZATION_URL("oauthAuthorizationUrl", false, String.class),
  OAUTH_TOKEN_REQUEST_URL("oauthTokenRequestUrl", false, String.class),
  OAUTH_ENABLE_SINGLE_USE_REFRESH_TOKENS("oauthEnableSingleUseRefreshTokens", false, Boolean.class),
  WORKLOAD_IDENTITY_PROVIDER("workloadIdentityProvider", false, String.class),
  WORKLOAD_IDENTITY_ENTRA_RESOURCE("workloadIdentityEntraResource", false, String.class),
  WORKLOAD_IDENTITY_IMPERSONATION_PATH("workloadIdentityImpersonationPath", false, String.class),
  WORKLOAD_IDENTITY_AWS_EXTERNAL_ID("workloadIdentityAwsExternalId", false, String.class),
  WORKLOAD_IDENTITY_AWS_USE_OUTBOUND_TOKEN(
      "workloadIdentityAwsUseOutboundToken", false, Boolean.class),
  WORKLOAD_IDENTITY_HOST("workloadIdentityHost", false, String.class, "workload_identity_host"),
  WAREHOUSE("warehouse", false, String.class),
  LOGIN_TIMEOUT("loginTimeout", false, Integer.class),
  NETWORK_TIMEOUT("networkTimeout", false, Integer.class),
  INJECT_SOCKET_TIMEOUT("injectSocketTimeout", false, Integer.class),
  INJECT_CLIENT_PAUSE("injectClientPause", false, Integer.class),
  APP_ID("appId", false, String.class),
  APP_VERSION("appVersion", false, String.class),
  OCSP_FAIL_OPEN("ocspFailOpen", false, Boolean.class),
  /**
   * @deprecated Use {@link #DISABLE_OCSP_CHECKS} for clarity. This configuration option is used to
   *     disable OCSP verification.
   */
  @Deprecated
  INSECURE_MODE("insecureMode", false, Boolean.class),
  DISABLE_OCSP_CHECKS("disableOCSPChecks", false, Boolean.class),
  QUERY_TIMEOUT("queryTimeout", false, Integer.class),
  STRINGS_QUOTED("stringsQuotedForColumnDef", false, Boolean.class),
  APPLICATION("application", false, String.class),
  TRACING("tracing", false, String.class),
  DISABLE_SOCKS_PROXY("disableSocksProxy", false, Boolean.class),
  // connection proxy
  USE_PROXY("useProxy", false, Boolean.class),
  PROXY_HOST("proxyHost", false, String.class),
  PROXY_PORT("proxyPort", false, String.class),
  PROXY_USER("proxyUser", false, String.class),
  PROXY_PASSWORD("proxyPassword", false, String.class),
  NON_PROXY_HOSTS("nonProxyHosts", false, String.class),
  PROXY_PROTOCOL("proxyProtocol", false, String.class),
  VALIDATE_DEFAULT_PARAMETERS("validateDefaultParameters", false, Boolean.class),
  INJECT_WAIT_IN_PUT("inject_wait_in_put", false, Integer.class),
  PRIVATE_KEY_FILE("private_key_file", false, String.class),
  PRIVATE_KEY_BASE64("private_key_base64", false, String.class),
  /**
   * @deprecated Use {@link #PRIVATE_KEY_PWD} for clarity. The given password will be used to
   *     decrypt the private key value independent of whether that value is supplied as a file or
   *     base64 string
   */
  @Deprecated
  PRIVATE_KEY_FILE_PWD("private_key_file_pwd", false, String.class),
  PRIVATE_KEY_PWD("private_key_pwd", false, String.class),
  CLIENT_INFO("snowflakeClientInfo", false, String.class),
  ALLOW_UNDERSCORES_IN_HOST("allowUnderscoresInHost", false, Boolean.class),

  // Adds a suffix to the user agent header in the http requests made by the jdbc driver
  USER_AGENT_SUFFIX("user_agent_suffix", false, String.class),

  CLIENT_OUT_OF_BAND_TELEMETRY_ENABLED(
      "CLIENT_OUT_OF_BAND_TELEMETRY_ENABLED", false, Boolean.class),
  GZIP_DISABLED("gzipDisabled", false, Boolean.class),
  DISABLE_QUERY_CONTEXT_CACHE("disableQueryContextCache", false, Boolean.class),
  HTAP_OOB_TELEMETRY_ENABLED("htapOOBTelemetryEnabled", false, Boolean.class),

  CLIENT_CONFIG_FILE("client_config_file", false, String.class),

  MAX_HTTP_RETRIES("maxHttpRetries", false, Integer.class),

  ENABLE_PUT_GET("enablePutGet", false, Boolean.class),
  ENABLE_COPY_RESULT_SET("enableCopyResultSet", false, Boolean.class),
  DISABLE_CONSOLE_LOGIN("disableConsoleLogin", false, Boolean.class),

  PUT_GET_MAX_RETRIES("putGetMaxRetries", false, Integer.class),

  RETRY_TIMEOUT("retryTimeout", false, Integer.class),
  ENABLE_DIAGNOSTICS("ENABLE_DIAGNOSTICS", false, Boolean.class),
  DIAGNOSTICS_ALLOWLIST_FILE("DIAGNOSTICS_ALLOWLIST_FILE", false, String.class),

  ENABLE_PATTERN_SEARCH("enablePatternSearch", false, Boolean.class),
  ENABLE_EXACT_SCHEMA_SEARCH_ENABLED("ENABLE_EXACT_SCHEMA_SEARCH_ENABLED", false, Boolean.class),

  DISABLE_GCS_DEFAULT_CREDENTIALS("disableGcsDefaultCredentials", false, Boolean.class),

  JDBC_ARROW_TREAT_DECIMAL_AS_INT("JDBC_ARROW_TREAT_DECIMAL_AS_INT", false, Boolean.class),

  DISABLE_SAML_URL_CHECK("disableSamlURLCheck", false, Boolean.class),

  // Used to determine whether to use the previously hardcoded value for the formatter (for
  // backwards compatibility) or use the value of JDBC_FORMAT_DATE_WITH_TIMEZONE
  JDBC_DEFAULT_FORMAT_DATE_WITH_TIMEZONE(
      "JDBC_DEFAULT_FORMAT_DATE_WITH_TIMEZONE", false, Boolean.class),

  // Used as a fix for issue SNOW-354859. Remove with snowflake-jdbc version 4.x with BCR changes.
  JDBC_GET_DATE_USE_NULL_TIMEZONE("JDBC_GET_DATE_USE_NULL_TIMEZONE", false, Boolean.class),

  BROWSER_RESPONSE_TIMEOUT("BROWSER_RESPONSE_TIMEOUT", false, Integer.class),

  ENABLE_CLIENT_STORE_TEMPORARY_CREDENTIAL("clientStoreTemporaryCredential", false, Boolean.class),

  ENABLE_CLIENT_REQUEST_MFA_TOKEN("clientRequestMfaToken", false, Boolean.class),

  HTTP_CLIENT_CONNECTION_TIMEOUT("HTTP_CLIENT_CONNECTION_TIMEOUT", false, Integer.class),

  HTTP_CLIENT_SOCKET_TIMEOUT("HTTP_CLIENT_SOCKET_TIMEOUT", false, Integer.class),

  JAVA_LOGGING_CONSOLE_STD_OUT("JAVA_LOGGING_CONSOLE_STD_OUT", false, Boolean.class),

  JAVA_LOGGING_CONSOLE_STD_OUT_THRESHOLD(
      "JAVA_LOGGING_CONSOLE_STD_OUT_THRESHOLD", false, String.class),

  IMPLICIT_SERVER_SIDE_QUERY_TIMEOUT("IMPLICIT_SERVER_SIDE_QUERY_TIMEOUT", false, Boolean.class),

  CLEAR_BATCH_ONLY_AFTER_SUCCESSFUL_EXECUTION(
      "CLEAR_BATCH_ONLY_AFTER_SUCCESSFUL_EXECUTION", false, Boolean.class),

  CLIENT_TREAT_TIME_AS_WALL_CLOCK_TIME(
      "CLIENT_TREAT_TIME_AS_WALL_CLOCK_TIME", false, Boolean.class),

  HTTP_HEADER_CUSTOMIZERS(
      HttpHeadersCustomizer.HTTP_HEADER_CUSTOMIZERS_PROPERTY_KEY, false, List.class),

  // Used to enable the owner-only stage file permissions feature. This feature will be enabled by
  // default in the next major release.
  OWNER_ONLY_STAGE_FILE_PERMISSIONS_ENABLED(
      "ownerOnlyStageFilePermissionsEnabled", false, Boolean.class),

  ENABLE_WILDCARDS_IN_SHOW_METADATA_COMMANDS(
      "ENABLE_WILDCARDS_IN_SHOW_METADATA_COMMANDS", false, Boolean.class),

  /**
   * @deprecated Use the {@code jdk.tls.client.protocols} system property instead. It takes
   *     precedence over this property and, unlike it, also applies to PUT/GET stage transfers,
   *     which are performed by the cloud storage SDKs rather than by the driver's own HTTP client.
   *     This property is honoured only when that system property is not set.
   */
  @Deprecated
  MIN_TLS_VERSION("MIN_TLS_VERSION", false, String.class),

  /**
   * @deprecated Use the {@code jdk.tls.client.protocols} system property instead. See {@link
   *     #MIN_TLS_VERSION}.
   */
  @Deprecated
  MAX_TLS_VERSION("MAX_TLS_VERSION", false, String.class),

  CERT_REVOCATION_CHECK_MODE("CERT_REVOCATION_CHECK_MODE", false, String.class),

  ALLOW_CERTIFICATES_WITHOUT_CRL_URL("ALLOW_CERTIFICATES_WITHOUT_CRL_URL", false, Boolean.class),

  PLATFORM_DETECTION_TIMEOUT_MS("platformDetectionTimeoutMs", false, Integer.class),

  DISABLE_PLATFORM_DETECTION("disablePlatformDetection", false, Boolean.class);

  private static final SFLogger logger = SFLoggerFactory.getLogger(SFSessionProperty.class);

  private static final Map<String, SFSessionProperty> KEY_LOOKUP_MAP;

  static {
    Map<String, SFSessionProperty> map = new HashMap<>();
    for (SFSessionProperty prop : values()) {
      map.put(prop.propertyKey.toLowerCase(), prop);
      for (String alias : prop.aliases) {
        map.put(alias.toLowerCase(), prop);
      }
    }
    KEY_LOOKUP_MAP = Collections.unmodifiableMap(map);
  }

  // property key in string
  private String propertyKey;

  // if required  when establishing connection
  private boolean required;

  // value type
  private Class<?> valueType;

  // alias to property key
  private String[] aliases;

  // application name matcher
  public static Pattern APPLICATION_REGEX = Pattern.compile("^[A-Za-z][A-Za-z0-9\\.\\-_]{1,50}$");

  /**
   * Account identifier matcher: defense in depth for the property path, deliberately narrower than
   * the per-label allow-list enforced at the single account-&gt;host synthesis site
   * (SFConnectionConfigParser.createUrl). It only forbids the characters that terminate a URL
   * authority, so no account value can be pasted into a host and steer it elsewhere.
   *
   * <p>It cannot be the strict per-label allow-list, because checkPropertyValue is on every
   * connection path and on the ordinary URL path {@code account} is auto-derived from the host's
   * first label (SnowflakeConnectString:130-138) rather than supplied by the user. That derivation
   * takes a raw substring of {@code URI.getRawAuthority()}, so it legitimately yields values
   * containing {@code ! $ % & ' ( ) * + , ; = @ ~} (userinfo and percent-escaped authorities), plus
   * bare numeric labels such as "192" for an IP-address host. Rejecting those here would break
   * existing connections. The characters forbidden below provably never survive that derivation:
   * {@code ? #} are split off as query/fragment, {@code /} as the path, {@code :} by the host/port
   * split, {@code \} and whitespace are rejected by {@code new URI(...)}, and {@code [ ]} only
   * appear in IPv6 authorities that the host/port split already rejects.
   *
   * <p>An empty value is accepted here so this check is purely additive; emptiness is already
   * handled by the callers.
   */
  public static Pattern ACCOUNT_REGEX = Pattern.compile("^[^\\s/\\\\?#:\\[\\]]*$");

  public boolean isRequired() {
    return required;
  }

  public String getPropertyKey() {
    return propertyKey;
  }

  public Class<?> getValueType() {
    return valueType;
  }

  SFSessionProperty(String propertyKey, boolean required, Class<?> valueType, String... aliases) {
    this.propertyKey = propertyKey;
    this.required = required;
    this.valueType = valueType;
    this.aliases = aliases;
  }

  static SFSessionProperty lookupByKey(String propertyKey) {
    return KEY_LOOKUP_MAP.get(propertyKey.toLowerCase());
  }

  /**
   * Put a key/value into the map, removing any existing entry that resolves to the same
   * SFSessionProperty under a different key name (or same key with different casing). This prevents
   * "duplicate connection property" errors when e.g. the TOML uses "database" and the URL uses
   * alias "db". Delegates to the provenance-tracking overload with null provenance.
   */
  public static void putResolvingAliases(Map<String, String> map, String key, String value) {
    try {
      putResolvingAliases(map, key, value, null, null);
    } catch (SFException e) {
      // Unreachable: same-source duplicate detection requires non-null provenance and source
      throw new AssertionError("Unexpected SFException without provenance tracking", e);
    }
  }

  /**
   * Put a key/value into the map with provenance tracking. When provenance is non-null, records the
   * source of the key and notes any alias conflict that was resolved. Throws
   * DUPLICATE_CONNECTION_PROPERTY_SPECIFIED if the conflict is within the same source (e.g., URL
   * provides both "db" and "database").
   */
  public static void putResolvingAliases(
      Map<String, String> map,
      String key,
      String value,
      Map<String, String> provenance,
      String source)
      throws SFException {
    String conflictingKey = null;
    for (String existing : map.keySet()) {
      if (existing.equals(key)) {
        continue;
      }
      SFSessionProperty prop1 = lookupByKey(existing);
      SFSessionProperty prop2 = lookupByKey(key);
      if (prop1 != null && prop1 == prop2) {
        conflictingKey = existing;
        break;
      }
    }

    if (conflictingKey != null) {
      if (provenance != null && source != null) {
        String existingSource = provenance.get(conflictingKey);
        if (existingSource != null && isSameBaseSource(existingSource, source)) {
          throw new SFException(ErrorCode.DUPLICATE_CONNECTION_PROPERTY_SPECIFIED, key);
        }
      }

      String oldValue = map.get(conflictingKey);
      if (oldValue != null && !oldValue.equalsIgnoreCase(value)) {
        logger.debug(
            "For config item {} (alias of {}) the values differ;"
                + " the overriding value will be applied.",
            key,
            conflictingKey);
      }
      if (provenance != null) {
        String overriddenSource = provenance.remove(conflictingKey);
        map.remove(conflictingKey);
        map.put(key, value);
        if (source != null) {
          provenance.put(
              key,
              overriddenSource != null ? source + "(overrode " + overriddenSource + ")" : source);
        }
      } else {
        map.remove(conflictingKey);
        map.put(key, value);
      }
    } else {
      String oldValue = map.get(key);
      if (oldValue != null && !oldValue.equals(value)) {
        logger.debug(
            "For config item {} the values differ; the overriding value will be applied.", key);
      }
      String overriddenSource = null;
      if (provenance != null && map.containsKey(key)) {
        overriddenSource = provenance.remove(key);
      }
      map.put(key, value);
      if (provenance != null && source != null) {
        if (overriddenSource != null) {
          provenance.put(key, source + "(overrode " + overriddenSource + ")");
        } else {
          provenance.put(key, source);
        }
      }
    }
  }

  /**
   * Checks if the existing provenance source has the same base as the incoming source. Strips
   * "(overrode ...)" suffixes for comparison. E.g., "URL(overrode TOML)" has base source "URL".
   */
  private static boolean isSameBaseSource(String existingSource, String incomingSource) {
    String existingBase = existingSource;
    int parenIdx = existingSource.indexOf('(');
    if (parenIdx > 0) {
      existingBase = existingSource.substring(0, parenIdx);
    }
    return existingBase.equals(incomingSource);
  }

  /**
   * Check if property value is desired class. Convert if possible
   *
   * @param property The session property to check
   * @param propertyValue The property value to check
   * @return The checked property value
   * @throws SFException Will be thrown if an invalid property value is passed in
   */
  static Object checkPropertyValue(SFSessionProperty property, Object propertyValue)
      throws SFException {
    if (propertyValue == null) {
      return null;
    }

    if (property.getValueType().isAssignableFrom(propertyValue.getClass())) {
      switch (property) {
        case APPLICATION:
          if (APPLICATION_REGEX.matcher((String) propertyValue).find()) {
            return propertyValue;
          } else {
            throw new SFException(ErrorCode.INVALID_PARAMETER_VALUE, propertyValue, property);
          }
        case ACCOUNT:
          if (ACCOUNT_REGEX.matcher((String) propertyValue).matches()) {
            return propertyValue;
          } else {
            throw new SFException(ErrorCode.INVALID_PARAMETER_VALUE, propertyValue, property);
          }
        default:
          return propertyValue;
      }
    } else {
      if (property.getValueType() == Boolean.class && propertyValue instanceof String) {
        return SFLoginInput.getBooleanValue(propertyValue);
      } else if (property.getValueType() == Integer.class && propertyValue instanceof String) {
        try {
          return Integer.valueOf((String) propertyValue);
        } catch (NumberFormatException e) {
          throw new SFException(
              ErrorCode.INVALID_PARAMETER_VALUE,
              propertyValue.getClass().getName(),
              property.getValueType().getName());
        }
      }
    }

    throw new SFException(
        ErrorCode.INVALID_PARAMETER_TYPE,
        propertyValue.getClass().getName(),
        property.getValueType().getName());
  }
}
