package net.snowflake.client.internal.config;

import static net.snowflake.client.internal.config.AutoConfigRestrictedUrlParameters.ENV_VARIABLE;
import static net.snowflake.client.internal.config.AutoConfigRestrictedUrlParameters.SYSTEM_PROPERTY;
import static net.snowflake.client.internal.config.SFConnectionConfigParser.SNOWFLAKE_DEFAULT_CONNECTION_NAME_KEY;
import static net.snowflake.client.internal.config.SFConnectionConfigParser.SNOWFLAKE_HOME_KEY;
import static net.snowflake.client.internal.jdbc.SnowflakeUtil.isWindows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.dataformat.toml.TomlMapper;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import net.snowflake.client.api.exception.ErrorCode;
import net.snowflake.client.api.exception.SnowflakeSQLException;
import net.snowflake.client.internal.jdbc.SnowflakeUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class AutoConfigRestrictedUrlParametersTest {

  private static final String AUTO_URL = "jdbc:snowflake:auto?connectionName=default&";
  private static final String[] SAVED_ENV_KEYS = {
    SNOWFLAKE_HOME_KEY, SNOWFLAKE_DEFAULT_CONNECTION_NAME_KEY, ENV_VARIABLE
  };

  private Path tempPath;
  private final TomlMapper tomlMapper = new TomlMapper();
  private final Map<String, String> savedEnv = new HashMap<>();
  private String savedProperty;

  @BeforeEach
  public void setUp() throws IOException {
    for (String key : SAVED_ENV_KEYS) {
      if (SnowflakeUtil.systemGetEnv(key) != null) {
        savedEnv.put(key, SnowflakeUtil.systemGetEnv(key));
      }
    }
    savedProperty = System.getProperty(SYSTEM_PROPERTY);
    System.clearProperty(SYSTEM_PROPERTY);
    tempPath = Files.createTempDirectory(".snowflake");
    SnowflakeUtil.systemSetEnv(SNOWFLAKE_HOME_KEY, tempPath.toString());
    SnowflakeUtil.systemSetEnv(SNOWFLAKE_DEFAULT_CONNECTION_NAME_KEY, "default");
    SnowflakeUtil.systemUnsetEnv(ENV_VARIABLE);
    writeToml();
  }

  @AfterEach
  public void tearDown() throws IOException {
    for (String key : SAVED_ENV_KEYS) {
      SnowflakeUtil.systemUnsetEnv(key);
    }
    savedEnv.forEach(SnowflakeUtil::systemSetEnv);
    if (savedProperty == null) {
      System.clearProperty(SYSTEM_PROPERTY);
    } else {
      System.setProperty(SYSTEM_PROPERTY, savedProperty);
    }
    Files.walk(tempPath).map(Path::toFile).forEach(File::delete);
    Files.deleteIfExists(tempPath);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "host",
        "token_file_path",
        "PROXYHOST",
        "serverURL",
        "%68ost",
        "proxy%5Fhost",
        "%C5%BFsl",
        "authent%C4%B1cator",
        "oauthTokenReque%C5%BFtUrl",
      })
  public void shouldRejectRestrictedParameterWhenEnabled(String encodedName) {
    SnowflakeUtil.systemSetEnv(ENV_VARIABLE, "true");

    SnowflakeSQLException e =
        assertThrows(
            SnowflakeSQLException.class,
            () ->
                SFConnectionConfigParser.buildConnectionParameters(
                    AUTO_URL + encodedName + "=value.snowflake.com"));

    assertEquals(ErrorCode.INVALID_PARAMETER_VALUE.getMessageCode(), e.getErrorCode());
    assertEquals(ErrorCode.INVALID_PARAMETER_VALUE.getSqlState(), e.getSQLState());
    assertFalse(e.getMessage().contains("value.snowflake.com"), e.getMessage());
  }

  @Test
  public void shouldListEveryRestrictedParameterAndOnlyThose() {
    SnowflakeUtil.systemSetEnv(ENV_VARIABLE, "true");

    SnowflakeSQLException e =
        assertThrows(
            SnowflakeSQLException.class,
            () ->
                SFConnectionConfigParser.buildConnectionParameters(
                    AUTO_URL + "proxyHost=a&host=b&warehouse=URL_WH"));

    assertEquals(
        "Parameters [host, proxyHost] cannot be set in a jdbc:snowflake:auto URL. Set them in the"
            + " connections.toml file or in the connection properties.",
        e.getMessage());
  }

  @Test
  public void shouldRejectRestrictedParameterWhenEnabledBySystemProperty() {
    System.setProperty(SYSTEM_PROPERTY, "true");

    assertThrows(
        SnowflakeSQLException.class,
        () ->
            SFConnectionConfigParser.buildConnectionParameters(AUTO_URL + "host=a.snowflake.com"));
  }

  @Test
  public void shouldMergeUnrestrictedParametersWhenEnabled() throws Exception {
    SnowflakeUtil.systemSetEnv(ENV_VARIABLE, "true");

    ConnectionParameters data =
        SFConnectionConfigParser.buildConnectionParameters(
            AUTO_URL + "warehouse=URL_WH&db=URL_DB&user=URL_USER");

    assertNotNull(data);
    assertEquals("URL_WH", data.getParams().get("warehouse"));
    assertEquals("URL_DB", data.getParams().get("db"));
    assertEquals("URL_USER", data.getParams().get("user"));
  }

  @Test
  public void shouldKeepRestrictedParameterFromUrlWhenNotEnabled() throws Exception {
    ConnectionParameters data =
        SFConnectionConfigParser.buildConnectionParameters(
            AUTO_URL + "port=8082&proxyHost=proxy.snowflake.com");

    assertEquals("8082", data.getParams().get("port"));
    assertEquals("proxy.snowflake.com", data.getParams().get("proxyHost"));
  }

  private void writeToml() throws IOException {
    Path path = Paths.get(tempPath.toString(), "connections.toml");
    File file = createOwnerOnlyFile(path).toFile();

    Map<String, Object> params = new HashMap<>();
    params.put("account", "myorg-myaccount");
    params.put("user", "TOML_USER");
    params.put("password", "TOML_PASS");

    Map<String, Object> configuration = new HashMap<>();
    configuration.put("default", params);
    tomlMapper.writeValue(file, configuration);
  }

  private Path createOwnerOnlyFile(Path path) throws IOException {
    if (isWindows()) {
      return Files.createFile(path);
    }
    FileAttribute<Set<PosixFilePermission>> attribute =
        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"));
    return Files.createFile(path, attribute);
  }
}
