package net.snowflake.client.internal.config;

import static net.snowflake.client.internal.jdbc.SnowflakeUtil.convertSystemGetEnvToBooleanValue;
import static net.snowflake.client.internal.jdbc.SnowflakeUtil.systemGetProperty;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import net.snowflake.client.api.exception.ErrorCode;
import net.snowflake.client.api.exception.SnowflakeSQLException;

/**
 * URL parameters of a {@code jdbc:snowflake:auto} URL that are rejected when {@value #ENV_VARIABLE}
 * or the {@value #SYSTEM_PROPERTY} system property is {@code true}. Names match ignoring case and
 * underscores. A name with a non-ASCII character is rejected, because the property lookups
 * downstream fold some non-ASCII characters onto ASCII letters.
 */
final class AutoConfigRestrictedUrlParameters {

  static final String ENV_VARIABLE = "SNOWFLAKE_JDBC_RESTRICT_AUTO_URL_OVERRIDES";
  static final String SYSTEM_PROPERTY = "net.snowflake.jdbc.restrict_auto_url_overrides";

  private static final Set<String> RESTRICTED =
      Collections.unmodifiableSet(
          new HashSet<>(
              Arrays.asList(
                  "host",
                  "port",
                  "protocol",
                  "ssl",
                  "serverurl",
                  "workloadidentityhost",
                  "oauthauthorizationurl",
                  "oauthtokenrequesturl",
                  "oauthredirecturi",
                  "authenticator",
                  "tokenfilepath",
                  "privatekeyfile",
                  "insecuremode",
                  "disableocspchecks",
                  "ocspfailopen",
                  "mintlsversion",
                  "maxtlsversion",
                  "certrevocationcheckmode",
                  "allowcertificateswithoutcrlurl",
                  "disablesamlurlcheck",
                  "useproxy",
                  "proxyhost",
                  "proxyport",
                  "proxyuser",
                  "proxypassword",
                  "proxyprotocol",
                  "nonproxyhosts",
                  "disablesocksproxy",
                  "clientconfigfile",
                  "diagnosticsallowlistfile")));

  private AutoConfigRestrictedUrlParameters() {}

  static void rejectIfEnabled(Map<String, String> urlParameters) throws SnowflakeSQLException {
    if (!convertSystemGetEnvToBooleanValue(ENV_VARIABLE, false)
        && !Boolean.parseBoolean(systemGetProperty(SYSTEM_PROPERTY))) {
      return;
    }
    Set<String> rejected = new TreeSet<>();
    for (String name : urlParameters.keySet()) {
      if (!isAscii(name) || RESTRICTED.contains(name.toLowerCase(Locale.ROOT).replace("_", ""))) {
        rejected.add(name);
      }
    }
    if (!rejected.isEmpty()) {
      ErrorCode code = ErrorCode.INVALID_PARAMETER_VALUE;
      throw new SnowflakeSQLException(
          (String) null,
          String.format(
              "Parameters %s cannot be set in a jdbc:snowflake:auto URL. Set them in the"
                  + " connections.toml file or in the connection properties.",
              rejected),
          code.getSqlState(),
          code.getMessageCode());
    }
  }

  private static boolean isAscii(String name) {
    return name.chars().allMatch(c -> c < 128);
  }
}
