package net.snowflake.client.internal.jdbc;

import static net.snowflake.client.internal.jdbc.SnowflakeFileTransferAgent.ENABLE_LOCAL_FS_STAGE_ENV;
import static net.snowflake.client.internal.jdbc.SnowflakeUtil.systemGetEnv;
import static net.snowflake.client.internal.jdbc.SnowflakeUtil.systemSetEnv;
import static net.snowflake.client.internal.jdbc.SnowflakeUtil.systemUnsetEnv;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.stream.Stream;
import net.snowflake.client.api.exception.ErrorCode;
import net.snowflake.client.api.exception.SnowflakeSQLException;
import net.snowflake.client.internal.core.SFException;
import net.snowflake.client.internal.core.SFSession;
import net.snowflake.client.internal.core.SFStatement;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Drives PUT and GET through {@link SnowflakeFileTransferAgent} with a stubbed server response that
 * names a LOCAL_FS stage, and checks the files on disk.
 */
@DisabledOnOs(
    value = OS.WINDOWS,
    disabledReason = "file:// paths are POSIX and systemUnsetEnv does not fully unset on Windows")
public class SnowflakeFileTransferAgentLocalFsStageTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final byte[] CONTENT = "local stage content".getBytes(StandardCharsets.UTF_8);
  private static final String FILE_NAME = "data.csv";

  @TempDir Path tempDir;

  private Path sourceDir;
  private Path stageDir;
  private Path downloadDir;
  private String originalEnvValue;

  @BeforeEach
  void setUp() throws IOException {
    originalEnvValue = systemGetEnv(ENABLE_LOCAL_FS_STAGE_ENV);
    systemUnsetEnv(ENABLE_LOCAL_FS_STAGE_ENV);
    sourceDir = Files.createDirectory(tempDir.resolve("source"));
    stageDir = Files.createDirectory(tempDir.resolve("stage"));
    downloadDir = Files.createDirectory(tempDir.resolve("download"));
  }

  @AfterEach
  void restoreEnv() {
    if (originalEnvValue != null) {
      systemSetEnv(ENABLE_LOCAL_FS_STAGE_ENV, originalEnvValue);
    } else {
      systemUnsetEnv(ENABLE_LOCAL_FS_STAGE_ENV);
    }
  }

  @Test
  void shouldNotWriteToLocalFileSystemStageOnPutWhenNotEnabled() throws Exception {
    Path source = Files.write(sourceDir.resolve(FILE_NAME), CONTENT);
    SFStatement statement = statementReturning(putResponse(source));

    SnowflakeSQLException err =
        assertThrows(
            SnowflakeSQLException.class,
            () -> new SnowflakeFileTransferAgent(putCommand(source), session(), statement));

    assertRejected(err);
    assertDirectoryEmpty(stageDir);
  }

  @Test
  void shouldNotCopyFromLocalFileSystemStageOnGetWhenNotEnabled() throws Exception {
    Files.write(stageDir.resolve(FILE_NAME), CONTENT);
    SFStatement statement = statementReturning(getResponse());

    SnowflakeSQLException err =
        assertThrows(
            SnowflakeSQLException.class,
            () -> new SnowflakeFileTransferAgent(getCommand(), session(), statement));

    assertRejected(err);
    assertDirectoryEmpty(downloadDir);
  }

  @Test
  void shouldNotWriteToLocalFileSystemStageWhenServerSendsLowercaseType() throws Exception {
    Path source = Files.write(sourceDir.resolve(FILE_NAME), CONTENT);
    ObjectNode response = putResponse(source);
    ((ObjectNode) response.path("data").path("stageInfo")).put("locationType", "local_fs");
    SFStatement statement = statementReturning(response);

    SnowflakeSQLException err =
        assertThrows(
            SnowflakeSQLException.class,
            () -> new SnowflakeFileTransferAgent(putCommand(source), session(), statement));

    assertRejected(err);
    assertDirectoryEmpty(stageDir);
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "false", "1", "yes", "on"})
  void shouldNotWriteToLocalFileSystemStageWhenEnvVarIsNotTrue(String envValue) throws Exception {
    systemSetEnv(ENABLE_LOCAL_FS_STAGE_ENV, envValue);
    Path source = Files.write(sourceDir.resolve(FILE_NAME), CONTENT);
    SFStatement statement = statementReturning(putResponse(source));

    SnowflakeSQLException err =
        assertThrows(
            SnowflakeSQLException.class,
            () -> new SnowflakeFileTransferAgent(putCommand(source), session(), statement));

    assertRejected(err);
    assertDirectoryEmpty(stageDir);
  }

  @ParameterizedTest
  @ValueSource(strings = {"true", "TRUE"})
  void shouldWriteToLocalFileSystemStageOnPutWhenEnabled(String envValue) throws Exception {
    systemSetEnv(ENABLE_LOCAL_FS_STAGE_ENV, envValue);
    Path source = Files.write(sourceDir.resolve(FILE_NAME), CONTENT);
    SFStatement statement = statementReturning(putResponse(source));

    new SnowflakeFileTransferAgent(putCommand(source), session(), statement).execute();

    assertArrayEquals(CONTENT, Files.readAllBytes(stageDir.resolve(FILE_NAME)));
  }

  @Test
  void shouldCopyFromLocalFileSystemStageOnGetWhenEnabled() throws Exception {
    systemSetEnv(ENABLE_LOCAL_FS_STAGE_ENV, "true");
    Files.write(stageDir.resolve(FILE_NAME), CONTENT);
    SFStatement statement = statementReturning(getResponse());

    new SnowflakeFileTransferAgent(getCommand(), session(), statement).execute();

    assertArrayEquals(CONTENT, Files.readAllBytes(downloadDir.resolve(FILE_NAME)));
  }

  private String putCommand(Path source) {
    return "PUT file://" + source + " @~";
  }

  private String getCommand() {
    return "GET @~/" + FILE_NAME + " file://" + downloadDir;
  }

  private ObjectNode putResponse(Path source) {
    ObjectNode data = baseResponseData("UPLOAD");
    data.putArray("src_locations").add(source.toString());
    data.put("autoCompress", false);
    data.put("sourceCompression", "none");
    data.put("overwrite", true);
    return wrap(data);
  }

  private ObjectNode getResponse() {
    ObjectNode data = baseResponseData("DOWNLOAD");
    data.putArray("src_locations").add(FILE_NAME);
    ArrayNode encryptionMaterial = data.putArray("encryptionMaterial");
    encryptionMaterial.addNull();
    data.put("localLocation", downloadDir.toString());
    return wrap(data);
  }

  private ObjectNode baseResponseData(String command) {
    ObjectNode data = MAPPER.createObjectNode();
    data.put("command", command);
    data.put("queryId", "01b00000-0000-0000-0000-000000000000");
    data.put("parallel", 1);
    ObjectNode stageInfo = data.putObject("stageInfo");
    stageInfo.put("locationType", "LOCAL_FS");
    stageInfo.put("location", stageDir.toString());
    stageInfo.putObject("creds");
    return data;
  }

  private static ObjectNode wrap(ObjectNode data) {
    ObjectNode root = MAPPER.createObjectNode();
    root.put("success", true);
    root.set("data", data);
    return root;
  }

  private static SFSession session() {
    return mock(SFSession.class);
  }

  private static SFStatement statementReturning(ObjectNode response) throws SQLException {
    SFStatement statement = mock(SFStatement.class);
    try {
      when(statement.executeHelper(
              anyString(), anyString(), any(), anyBoolean(), anyBoolean(), anyBoolean(), any()))
          .thenReturn(response);
    } catch (SFException e) {
      throw new AssertionError("stubbing a mock does not throw", e);
    }
    return statement;
  }

  private static void assertRejected(SnowflakeSQLException err) {
    assertEquals((long) ErrorCode.FILE_TRANSFER_ERROR.getMessageCode(), err.getErrorCode());
    assertEquals(ErrorCode.FILE_TRANSFER_ERROR.getSqlState(), err.getSQLState());
    assertTrue(
        err.getMessage().contains(ENABLE_LOCAL_FS_STAGE_ENV),
        "unexpected message: " + err.getMessage());
  }

  private static void assertDirectoryEmpty(Path dir) throws IOException {
    try (Stream<Path> entries = Files.list(dir)) {
      assertFalse(entries.findAny().isPresent(), dir + " must stay empty");
    }
  }
}
