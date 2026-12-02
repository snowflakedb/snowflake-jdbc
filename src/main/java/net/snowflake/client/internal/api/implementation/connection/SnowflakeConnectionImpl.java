package net.snowflake.client.internal.api.implementation.connection;

import static net.snowflake.client.api.exception.ErrorCode.FEATURE_UNSUPPORTED;
import static net.snowflake.client.api.exception.ErrorCode.INVALID_CONNECT_STRING;
import static net.snowflake.client.internal.jdbc.SnowflakeUtil.isNullOrEmpty;
import static net.snowflake.client.internal.jdbc.telemetry.InternalApiTelemetryTracker.internalCallMarker;
import static net.snowflake.client.internal.jdbc.telemetry.InternalApiTelemetryTracker.recordIfExternal;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.io.InputStream;
import java.sql.Array;
import java.sql.Blob;
import java.sql.CallableStatement;
import java.sql.ClientInfoStatus;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverPropertyInfo;
import java.sql.JDBCType;
import java.sql.NClob;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLClientInfoException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLWarning;
import java.sql.SQLXML;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Struct;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.GZIPInputStream;
import net.snowflake.client.api.connection.DownloadStreamConfig;
import net.snowflake.client.api.connection.SnowflakeConnection;
import net.snowflake.client.api.connection.UploadStreamConfig;
import net.snowflake.client.api.exception.ErrorCode;
import net.snowflake.client.api.exception.SnowflakeSQLException;
import net.snowflake.client.api.resultset.QueryStatus;
import net.snowflake.client.internal.api.implementation.metadata.SnowflakeDatabaseMetaDataImpl;
import net.snowflake.client.internal.api.implementation.statement.SnowflakeCallableStatementImpl;
import net.snowflake.client.internal.api.implementation.statement.SnowflakePreparedStatementImpl;
import net.snowflake.client.internal.api.implementation.statement.SnowflakeStatementImpl;
import net.snowflake.client.internal.core.ObjectMapperFactory;
import net.snowflake.client.internal.core.SFBaseSession;
import net.snowflake.client.internal.core.SFException;
import net.snowflake.client.internal.core.SFSession;
import net.snowflake.client.internal.core.SfSqlArray;
import net.snowflake.client.internal.exception.SnowflakeSQLLoggedException;
import net.snowflake.client.internal.jdbc.DefaultSFConnectionHandler;
import net.snowflake.client.internal.jdbc.SFBaseFileTransferAgent;
import net.snowflake.client.internal.jdbc.SFConnectionHandler;
import net.snowflake.client.internal.jdbc.SnowflakeClob;
import net.snowflake.client.internal.jdbc.SnowflakeConnectString;
import net.snowflake.client.internal.jdbc.SnowflakeLoggedFeatureNotSupportedException;
import net.snowflake.client.internal.jdbc.telemetry.InternalApiTelemetryTracker.InternalCallMarker;
import net.snowflake.client.internal.jdbc.telemetry.Telemetry;
import net.snowflake.client.internal.jdbc.telemetry.TelemetryClient;
import net.snowflake.client.internal.jdbc.telemetry.TelemetryUtil;
import net.snowflake.client.internal.log.SFLogger;
import net.snowflake.client.internal.log.SFLoggerFactory;
import net.snowflake.client.internal.log.SFLoggerUtil;
import net.snowflake.client.internal.util.Stopwatch;
import net.snowflake.common.core.SqlState;

/** Snowflake connection implementation */
public class SnowflakeConnectionImpl implements Connection, SnowflakeConnection {
  private static final SFLogger logger = SFLoggerFactory.getLogger(SnowflakeConnectionImpl.class);

  static {
    SFLoggerUtil.initializeSnowflakeLogger();
  }

  /** Refer to all created and open statements from this connection */
  private final Set<Statement> openStatements = ConcurrentHashMap.newKeySet();

  // Injected delay for the purpose of connection timeout testing
  // Any statement execution will sleep for the specified number of milliseconds
  private final AtomicInteger _injectedDelay = new AtomicInteger(0);
  private boolean isClosed;
  private SQLWarning sqlWarnings = null;
  private List<DriverPropertyInfo> missingProperties = null;

  /**
   * Amount of milliseconds a user is willing to tolerate for network related issues (e.g. HTTP
   * 503/504) or database transient issues (e.g. GS not responding)
   *
   * <p>A value of 0 means no timeout
   *
   * <p>Default: 300 seconds
   */
  private int networkTimeoutInMilli = 0; // in milliseconds

  /* this should be set to Connection.TRANSACTION_READ_COMMITTED
   * There may not be many implications here since the call to
   * setTransactionIsolation doesn't do anything.
   */
  private int transactionIsolation = Connection.TRANSACTION_NONE;
  private SFBaseSession sfSession;

  /** The SnowflakeConnectionImpl that provides the underlying physical-layer implementation */
  private SFConnectionHandler sfConnectionHandler;

  private boolean showStatementParameters;

  private ObjectMapper objectMapper;

  /**
   * Dedicated telemetry client for events submitted through {@link
   * net.snowflake.client.api.connection.SnowflakeConnection#submitTelemetry(String)}. Kept separate
   * from the driver's own telemetry client so that a server-rejected application payload cannot
   * disable in-band driver diagnostics. Lazily initialized on the first {@code submitTelemetry}
   * call; access is guarded by {@link #appTelemetryClientLock}.
   *
   * <p>Once set this field is never cleared (the client may be disabled internally by the telemetry
   * layer, but the reference stays). {@code null} means "not yet initialized".
   */
  private volatile Telemetry appTelemetryClient;

  private final Object appTelemetryClientLock = new Object();

  /**
   * Overrides the dedicated application-telemetry client used by {@link #submitTelemetry(String)}.
   * Intended for unit tests that cannot supply a real {@link
   * net.snowflake.client.internal.core.SFSession}. Must not be called after the first {@link
   * #submitTelemetry(String)} invocation.
   */
  @VisibleForTesting
  public void setAppTelemetryClientForTesting(Telemetry client) {
    synchronized (appTelemetryClientLock) {
      this.appTelemetryClient = client;
    }
  }

  /**
   * Maximum accepted size (in UTF-16 code units, a close proxy for bytes on ASCII-heavy JSON) of
   * the {@code jsonPayload} argument passed to {@link
   * net.snowflake.client.api.connection.SnowflakeConnection#submitTelemetry(String)}. Payloads
   * exceeding this limit are logged at DEBUG and discarded.
   */
  public static final int SUBMIT_TELEMETRY_MAX_PAYLOAD_LENGTH = 64 * 1024; // 64 KiB

  /**
   * Value injected into every telemetry event submitted via {@link
   * net.snowflake.client.api.connection.SnowflakeConnection#submitTelemetry(String)} under the key
   * {@value TelemetryUtil#SOURCE_KEY}. Allows the server-side telemetry stream to distinguish
   * application-submitted events from driver-internal diagnostic events.
   */
  public static final String SUBMIT_TELEMETRY_SOURCE_VALUE = "SnowflakeConnection.submitTelemetry";

  /**
   * Instantiates a SnowflakeConnectionImpl with the passed-in SnowflakeConnectionImpl.
   *
   * @param sfConnectionHandler The SnowflakeConnectionImpl.
   * @throws SQLException if failed to instantiate a SnowflakeConnectionImpl.
   */
  public SnowflakeConnectionImpl(SFConnectionHandler sfConnectionHandler) throws SQLException {
    initConnectionWithImpl(sfConnectionHandler, null, null);
  }

  /**
   * Instantiates a SnowflakeConnectionImpl with the passed-in SnowflakeConnectionImpl.
   *
   * @param sfConnectionHandler The SnowflakeConnectionImpl.
   * @param url The URL string.
   * @param info Connection properties.
   * @throws SQLException if failed to instantiate connection.
   */
  public SnowflakeConnectionImpl(
      SFConnectionHandler sfConnectionHandler, String url, Properties info) throws SQLException {
    initConnectionWithImpl(sfConnectionHandler, url, info);
  }

  /**
   * A connection will establish a session token from snowflake
   *
   * @param url server url used to create snowflake connection
   * @param info properties about the snowflake connection
   * @throws SQLException if failed to create a snowflake connection i.e. username or password not
   *     specified
   */
  public SnowflakeConnectionImpl(String url, Properties info) throws SQLException {
    SnowflakeConnectString conStr = SnowflakeConnectString.parse(url, info);
    if (!conStr.isValid()) {
      throw new SnowflakeSQLException(INVALID_CONNECT_STRING, url);
    }

    initConnectionWithImpl(new DefaultSFConnectionHandler(conStr), url, info);
    appendWarnings(sfSession.getSqlWarnings());
    isClosed = false;
  }

  public SnowflakeConnectionImpl(String url, Properties info, boolean fakeConnection)
      throws SQLException {
    SnowflakeConnectString conStr = SnowflakeConnectString.parse(url, info);
    if (!conStr.isValid()) {
      throw new SnowflakeSQLException(
          SqlState.CONNECTION_EXCEPTION, INVALID_CONNECT_STRING.getMessageCode(), url);
    }

    initConnectionWithImpl(new DefaultSFConnectionHandler(conStr, true), url, info);
    isClosed = false;
  }

  private void initConnectionWithImpl(
      SFConnectionHandler sfConnectionHandler, String url, Properties info) throws SQLException {
    Stopwatch stopwatch = new Stopwatch();
    stopwatch.start();
    logger.debug("Initializing new connection");
    this.sfConnectionHandler = sfConnectionHandler;
    sfConnectionHandler.initializeConnection(url, info);
    this.sfSession = sfConnectionHandler.getSFSession();
    this.objectMapper = ObjectMapperFactory.getObjectMapperForSession(sfSession);
    missingProperties = sfSession.checkProperties();
    this.showStatementParameters = sfSession.getPreparedStatementLogging();
    stopwatch.stop();
    logger.debug(
        "Connection initialized successfully in {} ms. Session id: {}",
        stopwatch.elapsedMillis(),
        sfSession.getSessionId());
  }

  public List<DriverPropertyInfo> returnMissingProperties() {
    return missingProperties;
  }

  private void raiseSQLExceptionIfConnectionIsClosed() throws SQLException {
    if (isClosed) {
      throw new SnowflakeSQLException(ErrorCode.CONNECTION_CLOSED);
    }
  }

  /**
   * Execute a statement where the result isn't needed, and the statement is closed before this
   * method returns
   *
   * @param stmtText text of the statement
   * @throws SQLException exception thrown it the statement fails to execute
   */
  private void executeImmediate(String stmtText) throws SQLException {
    // execute the statement and auto-close it as well
    try (final Statement statement = this.createStatement()) {
      statement.execute(stmtText);
    }
  }

  /**
   * Create a statement
   *
   * @return statement statement object
   * @throws SQLException if failed to create a snowflake statement
   */
  @Override
  public Statement createStatement() throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    Statement stmt = createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
    openStatements.add(stmt);
    return stmt;
  }

  /**
   * Get an instance of a ResultSet object
   *
   * @param queryID the query ID
   * @return ResultSet
   * @throws SQLException if connection is closed
   */
  public ResultSet createResultSet(String queryID) throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    ResultSet rs = sfConnectionHandler.createResultSet(queryID, createStatement());
    return rs;
  }

  /**
   * Return an array of child query ID for the given query ID.
   *
   * <p>If the given query ID is for a multiple statements query, it returns an array of its child
   * statements, otherwise, it returns an array to include the given query ID.
   *
   * @param queryID The given query ID
   * @return An array of child query IDs
   * @throws SQLException If the query is running or the corresponding query is FAILED.
   */
  @Override
  public String[] getChildQueryIds(String queryID) throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    // execute the statement and auto-close it as well
    try (final Statement statement = this.createStatement()) {
      return statement.unwrap(SnowflakeStatementImpl.class).getChildQueryIds(queryID);
    }
  }

  /**
   * Close the connection
   *
   * @throws SQLException failed to close the connection
   */
  @Override
  public void close() throws SQLException {
    Stopwatch stopwatch = new Stopwatch();
    stopwatch.start();
    String sessionId = null;

    if (sfSession != null) {
      sessionId = sfSession.getSessionId();
      logger.debug("Closing connection with session id: {}", sessionId);
    } else {
      logger.debug("Closing connection without associated session");
    }

    if (isClosed) {
      logger.debug("Connection is already closed");
      // No exception is raised even if the connection is closed.
      return;
    }

    isClosed = true;
    try {
      if (sfSession != null && sfSession.isSafeToClose()) {
        sfSession.close(internalCallMarker());
        sfSession = null;
      }
      // make sure to close all created statements
      if (!openStatements.isEmpty()) {
        logger.debug("Closing {} opened statements", openStatements.size());
      }
      for (Statement stmt : openStatements) {
        if (stmt != null && !stmt.isClosed()) {
          if (stmt.isWrapperFor(SnowflakeStatementImpl.class)) {
            stmt.unwrap(SnowflakeStatementImpl.class).close(false);
          } else {
            stmt.close();
          }
        }
      }
      if (!openStatements.isEmpty()) {
        logger.debug("Statements closed successfully");
      }
      openStatements.clear();

    } catch (SFException ex) {
      throw new SnowflakeSQLLoggedException(
          sfSession, ex.getSqlState(), ex.getVendorCode(), ex.getCause(), ex.getParams());
    }
    stopwatch.stop();
    logger.debug(
        "Connection with session id: {} closed successfully in {} ms",
        sessionId,
        stopwatch.elapsedMillis());
  }

  @Override
  public String getSessionID() throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    return sfSession.getSessionId();
  }

  @Override
  public QueryStatus getQueryStatus(String queryID) throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    return sfSession.getQueryStatus(queryID);
  }

  @Override
  public String getRole() throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    return sfSession.getRole();
  }

  @Override
  public String getWarehouse() throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    return sfSession.getWarehouse();
  }

  @Override
  public String getDatabase() throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    return sfSession.getDatabase();
  }

  /**
   * {@inheritDoc}
   *
   * <p>Delegates to {@link
   * net.snowflake.client.internal.core.SFBaseSession#getSessionParameterValue(String)} and converts
   * the value with {@link Object#toString()}.
   */
  @Override
  public String getSessionParameter(String parameterName) throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    if (parameterName == null) {
      throw new IllegalArgumentException("parameterName must not be null");
    }
    // sfSession is guaranteed non-null when the connection is open (set in initConnectionWithImpl
    // and nulled only in close() after marking isClosed=true).
    Object value = sfSession.getSessionParameterValue(parameterName);
    return value == null ? null : value.toString();
  }

  /**
   * {@inheritDoc}
   *
   * <p>Implementation notes:
   *
   * <ul>
   *   <li><b>Isolation</b>: the event is queued in a <em>dedicated, per-connection</em> telemetry
   *       client that is separate from the JDBC driver's own diagnostic client. A server-side
   *       rejection of an application payload therefore cannot disable the driver's in-band
   *       telemetry (e.g. CRL-validator stats).
   *   <li><b>Source marker</b>: the key {@value TelemetryUtil#SOURCE_KEY} is injected (or
   *       overwritten) with the value {@value #SUBMIT_TELEMETRY_SOURCE_VALUE} so that server-side
   *       consumers can distinguish application-submitted events from driver-internal events.
   *   <li><b>Size limit</b>: payloads longer than {@value #SUBMIT_TELEMETRY_MAX_PAYLOAD_LENGTH}
   *       UTF-16 code units are logged at DEBUG level and discarded.
   *   <li><b>Parse errors</b>: payloads that are not valid JSON, or are not a JSON object, are
   *       logged at DEBUG level and discarded.
   *   <li><b>Send failures</b>: handled asynchronously on the telemetry thread; not reported to the
   *       caller.
   * </ul>
   */
  @Override
  public void submitTelemetry(String jsonPayload) throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    if (jsonPayload == null) {
      throw new IllegalArgumentException("jsonPayload must not be null");
    }
    if (jsonPayload.length() > SUBMIT_TELEMETRY_MAX_PAYLOAD_LENGTH) {
      logger.debug(
          "submitTelemetry: discarded payload exceeding {} code units (actual: {})",
          SUBMIT_TELEMETRY_MAX_PAYLOAD_LENGTH,
          jsonPayload.length());
      return;
    }
    JsonNode node;
    try {
      node = objectMapper.readTree(jsonPayload);
    } catch (JsonProcessingException ex) {
      // The exception message quotes part of the payload, so log only its type.
      logger.debug(
          "submitTelemetry: discarded payload that is not valid JSON: {}",
          ex.getClass().getSimpleName());
      return;
    }
    if (!(node instanceof ObjectNode)) {
      logger.debug("submitTelemetry: discarded payload that is not a JSON object");
      return;
    }
    ObjectNode objectNode = (ObjectNode) node;
    // Inject a source marker so server-side consumers can distinguish application-submitted
    // events from driver-internal diagnostic events.
    objectNode.put(TelemetryUtil.SOURCE_KEY, SUBMIT_TELEMETRY_SOURCE_VALUE);

    Telemetry client = getOrCreateAppTelemetryClient();
    if (client == null) {
      logger.debug("submitTelemetry: no telemetry client available, dropping event");
      return;
    }
    client.addLogToBatch(TelemetryUtil.buildJobData(objectNode));
    client.sendBatchAsync();
  }

  /**
   * Returns the dedicated application-telemetry client for this connection, creating it lazily on
   * the first call.
   *
   * <p>In production (session is a real {@link net.snowflake.client.internal.core.SFSession}), a
   * fresh {@link TelemetryClient} is created so that application events are isolated from the
   * driver's own diagnostic batch. A server-side rejection of an application payload therefore only
   * disables the application client, not the driver's telemetry.
   *
   * <p>When the session does not extend {@code SFSession} (e.g. unit-test mocks backed by {@link
   * net.snowflake.client.internal.core.SFBaseSession}), {@link TelemetryClient#createTelemetry}
   * will throw or return {@code null}. In that case this method returns {@code null} and the caller
   * silently drops the event. Use {@link #setAppTelemetryClientForTesting(Telemetry)} to inject a
   * mock client in tests.
   *
   * @return the application telemetry client, or {@code null} if no client is available
   */
  private Telemetry getOrCreateAppTelemetryClient() {
    if (appTelemetryClient != null) {
      return appTelemetryClient;
    }
    synchronized (appTelemetryClientLock) {
      if (appTelemetryClient == null) {
        Telemetry newClient = null;
        try {
          // Creates a fresh TelemetryClient backed by the same session but independent of the
          // driver's own diagnostic client (isolation: rejection can't disable driver telemetry).
          newClient = TelemetryClient.createTelemetry(this);
        } catch (Exception ex) {
          // Session does not extend SFSession (e.g. unit-test mocks not injected via
          // setAppTelemetryClientForTesting). Log and leave appTelemetryClient null so that
          // submitTelemetry drops the event rather than risk the session-level client.
          logger.debug(
              "submitTelemetry: could not create dedicated app telemetry client ({}), "
                  + "dropping event",
              ex.getClass().getSimpleName());
        }
        // Only assign when a real client was created. A null here means submitTelemetry will
        // drop the event on this and all future calls (no retry — if creation fails once the
        // session cannot support a dedicated client).
        if (newClient != null) {
          appTelemetryClient = newClient;
        }
      }
      return appTelemetryClient;
    }
  }

  @Override
  public boolean isClosed() throws SQLException {
    logger.trace("boolean isClosed()", false);

    return isClosed;
  }

  /**
   * Return the database metadata
   *
   * @return Database metadata
   * @throws SQLException if any database error occurs
   */
  @Override
  public DatabaseMetaData getMetaData() throws SQLException {
    logger.trace("DatabaseMetaData getMetaData()", false);
    raiseSQLExceptionIfConnectionIsClosed();
    return new SnowflakeDatabaseMetaDataImpl(this);
  }

  @Override
  public CallableStatement prepareCall(String sql) throws SQLException {
    logger.trace("CallableStatement prepareCall(String sql)", false);
    raiseSQLExceptionIfConnectionIsClosed();
    CallableStatement stmt = prepareCall(sql, false);
    openStatements.add(stmt);
    return stmt;
  }

  public CallableStatement prepareCall(String sql, boolean skipParsing) throws SQLException {
    logger.trace("CallableStatement prepareCall(String sql, boolean skipParsing)", false);
    raiseSQLExceptionIfConnectionIsClosed();
    CallableStatement stmt =
        new SnowflakeCallableStatementImpl(
            this,
            sql,
            skipParsing,
            ResultSet.TYPE_FORWARD_ONLY,
            ResultSet.CONCUR_READ_ONLY,
            ResultSet.CLOSE_CURSORS_AT_COMMIT);
    openStatements.add(stmt);
    return stmt;
  }

  @Override
  public CallableStatement prepareCall(String sql, int resultSetType, int resultSetConcurrency)
      throws SQLException {
    logger.trace(
        "CallableStatement prepareCall(String sql," + " int resultSetType,int resultSetConcurrency",
        false);
    CallableStatement stmt =
        prepareCall(sql, resultSetType, resultSetConcurrency, ResultSet.CLOSE_CURSORS_AT_COMMIT);
    openStatements.add(stmt);
    return stmt;
  }

  @Override
  public CallableStatement prepareCall(
      String sql, int resultSetType, int resultSetConcurrency, int resultSetHoldability)
      throws SQLException {
    logger.trace("CallableStatement prepareCall(String sql, int " + "resultSetType,", false);
    CallableStatement stmt =
        new SnowflakeCallableStatementImpl(
            this, sql, false, resultSetType, resultSetConcurrency, resultSetHoldability);
    openStatements.add(stmt);
    return stmt;
  }

  @Override
  public String nativeSQL(String sql) throws SQLException {
    logger.trace("String nativeSQL(String sql)", false);
    raiseSQLExceptionIfConnectionIsClosed();
    return sql;
  }

  @Override
  public boolean getAutoCommit() throws SQLException {
    logger.trace("boolean getAutoCommit()", false);
    raiseSQLExceptionIfConnectionIsClosed();
    return sfSession.getAutoCommit();
  }

  @Override
  public void setAutoCommit(boolean isAutoCommit) throws SQLException {
    logger.trace("void setAutoCommit(boolean isAutoCommit)", false);
    boolean currentAutoCommit = this.getAutoCommit();
    if (isAutoCommit != currentAutoCommit) {
      sfSession.setAutoCommit(isAutoCommit);
      this.executeImmediate(
          "alter session /* JDBC:SnowflakeConnectionImpl.setAutoCommit*/ set autocommit="
              + isAutoCommit);
    }
  }

  @Override
  public void commit() throws SQLException {
    logger.trace("void commit()", false);
    this.executeImmediate("commit");
  }

  @Override
  public void rollback() throws SQLException {
    logger.trace("void rollback()", false);
    this.executeImmediate("rollback");
  }

  @Override
  public void rollback(Savepoint savepoint) throws SQLException {
    logger.trace("void rollback(Savepoint savepoint)", false);

    throw new SnowflakeLoggedFeatureNotSupportedException(sfSession);
  }

  @Override
  public boolean isReadOnly() throws SQLException {
    logger.trace("boolean isReadOnly()", false);
    raiseSQLExceptionIfConnectionIsClosed();
    return false;
  }

  @Override
  public void setReadOnly(boolean readOnly) throws SQLException {
    logger.trace("void setReadOnly(boolean readOnly)", false);
    raiseSQLExceptionIfConnectionIsClosed();
    if (readOnly) {
      logger.debug("setReadOnly not supported.", false);
    }
  }

  @Override
  public String getCatalog() throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    return sfSession.getDatabase();
  }

  @Override
  public void setCatalog(String catalog) throws SQLException {
    logger.trace("void setCatalog(String catalog)", false);

    // switch db by running "use db"
    this.executeImmediate("use database \"" + escapeIdentifier(catalog) + "\"");
  }

  @Override
  public int getTransactionIsolation() throws SQLException {
    logger.trace("int getTransactionIsolation()", false);
    raiseSQLExceptionIfConnectionIsClosed();
    return this.transactionIsolation;
  }

  /**
   * Sets the transaction isolation level.
   *
   * @param level transaction level: TRANSACTION_NONE or TRANSACTION_READ_COMMITTED
   * @throws SQLException if any SQL error occurs
   */
  @Override
  public void setTransactionIsolation(int level) throws SQLException {
    logger.trace("void setTransactionIsolation(int level), level = {}", level);
    raiseSQLExceptionIfConnectionIsClosed();
    if (level == Connection.TRANSACTION_NONE || level == Connection.TRANSACTION_READ_COMMITTED) {
      this.transactionIsolation = level;
    } else {
      throw new SQLFeatureNotSupportedException(
          "Transaction Isolation " + level + " not supported.",
          FEATURE_UNSUPPORTED.getSqlState(),
          FEATURE_UNSUPPORTED.getMessageCode());
    }
  }

  @Override
  public SQLWarning getWarnings() throws SQLException {
    logger.trace("SQLWarning getWarnings()", false);
    raiseSQLExceptionIfConnectionIsClosed();
    return sqlWarnings;
  }

  @Override
  public void clearWarnings() throws SQLException {
    logger.trace("void clearWarnings()", false);
    raiseSQLExceptionIfConnectionIsClosed();
    sfSession.clearSqlWarnings();
    sqlWarnings = null;
  }

  @Override
  public Statement createStatement(int resultSetType, int resultSetConcurrency)
      throws SQLException {
    logger.trace(
        "Statement createStatement(int resultSetType, " + "int resultSetConcurrency)", false);

    Statement stmt =
        createStatement(resultSetType, resultSetConcurrency, ResultSet.CLOSE_CURSORS_AT_COMMIT);
    openStatements.add(stmt);
    return stmt;
  }

  @Override
  public Statement createStatement(
      int resultSetType, int resultSetConcurrency, int resultSetHoldability) throws SQLException {
    logger.trace(
        "Statement createStatement(int resultSetType, "
            + "int resultSetConcurrency, int resultSetHoldability",
        false);

    Statement stmt =
        new SnowflakeStatementImpl(this, resultSetType, resultSetConcurrency, resultSetHoldability);
    openStatements.add(stmt);
    return stmt;
  }

  @Override
  public PreparedStatement prepareStatement(String sql) throws SQLException {
    logger.trace("PreparedStatement prepareStatement(String sql)", false);
    raiseSQLExceptionIfConnectionIsClosed();
    PreparedStatement stmt = prepareStatement(sql, false);
    openStatements.add(stmt);
    return stmt;
  }

  @Override
  public PreparedStatement prepareStatement(String sql, int autoGeneratedKeys) throws SQLException {
    logger.trace(
        "PreparedStatement prepareStatement(String sql, " + "int autoGeneratedKeys)", false);

    if (autoGeneratedKeys == Statement.NO_GENERATED_KEYS) {
      return prepareStatement(sql);
    }

    throw new SnowflakeLoggedFeatureNotSupportedException(sfSession);
  }

  @Override
  public PreparedStatement prepareStatement(String sql, int[] columnIndexes) throws SQLException {
    logger.trace("PreparedStatement prepareStatement(String sql, " + "int[] columnIndexes)", false);

    throw new SnowflakeLoggedFeatureNotSupportedException(sfSession);
  }

  @Override
  public PreparedStatement prepareStatement(String sql, String[] columnNames) throws SQLException {
    logger.trace(
        "PreparedStatement prepareStatement(String sql, " + "String[] columnNames)", false);

    throw new SnowflakeLoggedFeatureNotSupportedException(sfSession);
  }

  @Override
  public PreparedStatement prepareStatement(String sql, int resultSetType, int resultSetConcurrency)
      throws SQLException {
    logger.trace("PreparedStatement prepareStatement(String sql, " + "int resultSetType,", false);

    PreparedStatement stmt =
        prepareStatement(
            sql, resultSetType, resultSetConcurrency, ResultSet.CLOSE_CURSORS_AT_COMMIT);
    openStatements.add(stmt);
    return stmt;
  }

  @Override
  public PreparedStatement prepareStatement(
      String sql, int resultSetType, int resultSetConcurrency, int resultSetHoldability)
      throws SQLException {
    logger.trace("PreparedStatement prepareStatement(String sql, " + "int resultSetType,", false);

    PreparedStatement stmt =
        new SnowflakePreparedStatementImpl(
            this, sql, false, resultSetType, resultSetConcurrency, resultSetHoldability);
    openStatements.add(stmt);
    return stmt;
  }

  public PreparedStatement prepareStatement(String sql, boolean skipParsing) throws SQLException {
    logger.trace("PreparedStatement prepareStatement(String sql, boolean skipParsing)", false);
    raiseSQLExceptionIfConnectionIsClosed();
    PreparedStatement stmt =
        new SnowflakePreparedStatementImpl(
            this,
            sql,
            skipParsing,
            ResultSet.TYPE_FORWARD_ONLY,
            ResultSet.CONCUR_READ_ONLY,
            ResultSet.CLOSE_CURSORS_AT_COMMIT);
    openStatements.add(stmt);
    return stmt;
  }

  @Override
  public Map<String, Class<?>> getTypeMap() throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    return Collections.emptyMap(); // nop
  }

  @Override
  public void setTypeMap(Map<String, Class<?>> map) throws SQLException {

    throw new SnowflakeLoggedFeatureNotSupportedException(sfSession);
  }

  @Override
  public int getHoldability() throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    return ResultSet.CLOSE_CURSORS_AT_COMMIT; // nop
  }

  @Override
  public void setHoldability(int holdability) throws SQLException {

    raiseSQLExceptionIfConnectionIsClosed();
    if ((holdability != ResultSet.CLOSE_CURSORS_AT_COMMIT
        && holdability != ResultSet.HOLD_CURSORS_OVER_COMMIT)) {
      throw new SQLException("The given parameter is not a ResultSet holdability constant.");
    }
    // HOLD_CURSORS_OVER_COMMIT holdability is currently not supported.
    // no-op if the holdability is CLOSE_CURSORS_AT_COMMIT
    if (holdability == ResultSet.HOLD_CURSORS_OVER_COMMIT) {
      throw new SnowflakeLoggedFeatureNotSupportedException(sfSession);
    }
  }

  @Override
  public Savepoint setSavepoint() throws SQLException {

    throw new SnowflakeLoggedFeatureNotSupportedException(sfSession);
  }

  @Override
  public Savepoint setSavepoint(String name) throws SQLException {

    throw new SnowflakeLoggedFeatureNotSupportedException(sfSession);
  }

  @Override
  public void releaseSavepoint(Savepoint savepoint) throws SQLException {

    throw new SnowflakeLoggedFeatureNotSupportedException(sfSession);
  }

  @Override
  public Blob createBlob() throws SQLException {

    throw new SnowflakeLoggedFeatureNotSupportedException(sfSession);
  }

  @Override
  public Clob createClob() throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    return new SnowflakeClob();
  }

  @Override
  public NClob createNClob() throws SQLException {

    throw new SnowflakeLoggedFeatureNotSupportedException(sfSession);
  }

  @Override
  public SQLXML createSQLXML() throws SQLException {

    throw new SnowflakeLoggedFeatureNotSupportedException(sfSession);
  }

  @Override
  public boolean isValid(int timeout) throws SQLException {
    if (timeout < 0) {
      throw new SQLException("timeout is less than 0");
    } else if (isClosed) {
      return false;
    } else {
      try {
        sfSession.callHeartBeat(timeout);
      } catch (InterruptedException ex) {
        // The heartbeat call was interrupted (either directly, or because the
        // executor running it observed the interrupt). Restore the interrupt
        // flag so callers - notably connection pools and Thread shutdown
        // mechanisms - can still react to the interruption rather than
        // silently losing it.
        Thread.currentThread().interrupt();
        return false;
      } catch (SFException | Exception ex) {
        return false;
      }
      return true;
    }
  }

  @Override
  public void setClientInfo(String name, String value) throws SQLClientInfoException {
    Map<String, ClientInfoStatus> failedProps = new HashMap<>();
    failedProps.put(name, ClientInfoStatus.REASON_UNKNOWN_PROPERTY);
    raiseSetClientInfoException(failedProps);
  }

  private void raiseSetClientInfoException(Map<String, ClientInfoStatus> failedProps)
      throws SQLClientInfoException {
    if (isClosed) {
      throw new SQLClientInfoException(
          "The connection is not opened.",
          ErrorCode.CONNECTION_CLOSED.getSqlState(),
          ErrorCode.CONNECTION_CLOSED.getMessageCode(),
          failedProps);
    }

    throw new SQLClientInfoException(
        "The client property cannot be set by setClientInfo.",
        ErrorCode.INVALID_PARAMETER_VALUE.getSqlState(),
        ErrorCode.INVALID_PARAMETER_VALUE.getMessageCode(),
        failedProps);
  }

  @Override
  public Properties getClientInfo() throws SQLException {
    logger.trace("Properties getClientInfo()", false);
    raiseSQLExceptionIfConnectionIsClosed();
    // sfSession must not be null if the connection is not closed.
    return sfSession.getClientInfo();
  }

  @Override
  public void setClientInfo(Properties properties) throws SQLClientInfoException {
    Map<String, ClientInfoStatus> failedProps = new HashMap<>();
    Enumeration<?> propList = properties.propertyNames();
    while (propList.hasMoreElements()) {
      String name = (String) propList.nextElement();
      failedProps.put(name, ClientInfoStatus.REASON_UNKNOWN_PROPERTY);
    }
    raiseSetClientInfoException(failedProps);
  }

  @Override
  public String getClientInfo(String name) throws SQLException {
    logger.trace("String getClientInfo(String name)", false);

    raiseSQLExceptionIfConnectionIsClosed();
    // sfSession must not be null if the connection is not closed.
    return sfSession.getClientInfo(name);
  }

  @Override
  public Array createArrayOf(String typeName, Object[] elements) throws SQLException {
    logger.trace("Array createArrayOf(String typeName, Object[] " + "elements)", false);
    return new SfSqlArray(
        JDBCType.valueOf(typeName.toUpperCase()).getVendorTypeNumber(),
        elements,
        sfSession,
        objectMapper);
  }

  @Override
  public Struct createStruct(String typeName, Object[] attributes) throws SQLException {
    logger.trace("Struct createStruct(String typeName, Object[] " + "attributes)", false);

    throw new SnowflakeLoggedFeatureNotSupportedException(sfSession);
  }

  @Override
  public String getSchema() throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    return sfSession.getSchema();
  }

  @Override
  public void setSchema(String schema) throws SQLException {
    logger.trace("void setSchema(String schema)", false);

    String databaseName = getCatalog();

    // switch schema by running "use db.schema"
    if (databaseName == null) {
      this.executeImmediate("use schema \"" + escapeIdentifier(schema) + "\"");
    } else {
      this.executeImmediate(
          "use schema \""
              + escapeIdentifier(databaseName)
              + "\".\""
              + escapeIdentifier(schema)
              + "\"");
    }
  }

  @Override
  public void abort(Executor executor) throws SQLException {
    logger.trace("void abort(Executor executor)", false);

    close();
  }

  @Override
  public void setNetworkTimeout(Executor executor, int milliseconds) throws SQLException {
    logger.trace("void setNetworkTimeout(Executor executor, int " + "milliseconds)", false);
    raiseSQLExceptionIfConnectionIsClosed();

    networkTimeoutInMilli = milliseconds;
  }

  @Override
  public int getNetworkTimeout() throws SQLException {
    logger.trace("int getNetworkTimeout()", false);
    raiseSQLExceptionIfConnectionIsClosed();
    return networkTimeoutInMilli;
  }

  @Override
  public boolean isWrapperFor(Class<?> iface) throws SQLException {
    logger.trace("boolean isWrapperFor(Class<?> iface)", false);

    return iface.isInstance(this);
  }

  @SuppressWarnings("unchecked")
  @Override
  public <T> T unwrap(Class<T> iface) throws SQLException {
    logger.trace("<T> T unwrap(Class<T> iface)", false);

    if (!iface.isInstance(this)) {
      throw new SQLException(
          this.getClass().getName() + " not unwrappable from " + iface.getName());
    }
    return (T) this;
  }

  @Override
  public int getDatabaseMajorVersion() throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    return sfSession.getDatabaseMajorVersion();
  }

  @Override
  public int getDatabaseMinorVersion() throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    return sfSession.getDatabaseMinorVersion();
  }

  @Override
  public String getDatabaseVersion() throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    return sfSession.getDatabaseVersion();
  }

  public SFConnectionHandler getHandler() {
    return getHandler(null);
  }

  public SFConnectionHandler getHandler(InternalCallMarker internalCallMarker) {
    recordIfExternal("SnowflakeConnectionImpl", "getHandler", internalCallMarker);
    return sfConnectionHandler;
  }

  @Override
  public void uploadStream(String stageName, String destFileName, InputStream inputStream)
      throws SQLException {
    uploadStream(stageName, destFileName, inputStream, UploadStreamConfig.builder().build());
  }

  @Override
  public void uploadStream(
      String stageName, String destFileName, InputStream inputStream, UploadStreamConfig config)
      throws SQLException {
    if (config == null) {
      throw new IllegalArgumentException("UploadStreamConfig cannot be null");
    }
    uploadStreamInternal(
        stageName,
        config.getDestPrefix(),
        inputStream,
        destFileName,
        config.isCompressData(),
        config.getFileBackedBufferThreshold());
  }

  /**
   * Method to compress data from a stream and upload it at a stage location. The data will be
   * uploaded as one file. No splitting is done in this method.
   *
   * <p>caller is responsible for releasing the inputStream after the method is called.
   *
   * <p>This method is deprecated
   *
   * @param stageName stage name: e.g. ~ or table name or stage name
   * @param destPrefix path prefix under which the data should be uploaded on the stage
   * @param inputStream input stream from which the data will be uploaded
   * @param destFileName destination file name to use
   * @throws SQLException failed to compress and put data from a stream at stage
   */
  @Deprecated
  public void compressAndUploadStream(
      String stageName, String destPrefix, InputStream inputStream, String destFileName)
      throws SQLException {
    uploadStreamInternal(stageName, destPrefix, inputStream, destFileName, true, null);
  }

  /**
   * Method to put data from a stream at a stage location. The data will be uploaded as one file. No
   * splitting is done in this method.
   *
   * <p>Stream size must match the total size of data in the input stream unless compressData
   * parameter is set to true.
   *
   * <p>caller is responsible for passing the correct size for the data in the stream and releasing
   * the inputStream after the method is called.
   *
   * @param stageName stage name: e.g. ~ or table name or stage name
   * @param destPrefix path prefix under which the data should be uploaded on the stage
   * @param inputStream input stream from which the data will be uploaded
   * @param destFileName destination file name to use
   * @param compressData whether compression is requested fore uploading data
   * @param fileBackedBufferThreshold threshold (in bytes) at which the internal buffer used for
   *     compression and digest computation switches from heap memory to a temp file on disk; pass
   *     {@code null} to use the driver default
   * @throws SQLException raises if any error occurs
   */
  private void uploadStreamInternal(
      String stageName,
      String destPrefix,
      InputStream inputStream,
      String destFileName,
      boolean compressData,
      Integer fileBackedBufferThreshold)
      throws SQLException {
    logger.debug(
        "Upload data from stream: stageName={}" + ", destPrefix={}, destFileName={}",
        stageName,
        destPrefix,
        destFileName);

    if (stageName == null) {
      throw new SnowflakeSQLLoggedException(
          sfSession,
          ErrorCode.INTERNAL_ERROR.getMessageCode(),
          SqlState.INTERNAL_ERROR,
          "stage name is null");
    }

    if (destFileName == null) {
      throw new SnowflakeSQLLoggedException(
          sfSession,
          ErrorCode.INTERNAL_ERROR.getMessageCode(),
          SqlState.INTERNAL_ERROR,
          "stage name is null");
    }

    SnowflakeStatementImpl stmt = this.createStatement().unwrap(SnowflakeStatementImpl.class);

    StringBuilder destStage = new StringBuilder(normalizeStageNameForRef(stageName));

    // add dest prefix
    if (destPrefix != null) {
      if (!destPrefix.startsWith("/")) {
        destStage.append("/");
      }
      destStage.append(destPrefix);
    }

    String destStageStr = destStage.toString();
    String quotedDestStage = quoteStageRefIfNeeded(destStageStr);

    StringBuilder putCommand = new StringBuilder();
    // use a placeholder for source file
    putCommand.append("put file:///tmp/placeholder ");
    putCommand.append(quotedDestStage);
    putCommand.append(" overwrite=true");

    SFBaseFileTransferAgent transferAgent =
        sfConnectionHandler.getFileTransferAgent(putCommand.toString(), stmt.getSFBaseStatement());
    transferAgent.setDestStagePath(destStageStr);
    transferAgent.setSourceStream(inputStream);
    transferAgent.setDestFileNameForStreamSource(destFileName);
    transferAgent.setCompressSourceFromStream(compressData);
    if (fileBackedBufferThreshold != null) {
      transferAgent.setFileBackedBufferThreshold(fileBackedBufferThreshold);
    }
    transferAgent.execute();

    stmt.close();
  }

  @Override
  public InputStream downloadStream(String stageName, String sourceFileName) throws SQLException {
    return downloadStream(stageName, sourceFileName, DownloadStreamConfig.builder().build());
  }

  @Override
  public InputStream downloadStream(
      String stageName, String sourceFileName, DownloadStreamConfig config) throws SQLException {
    if (config == null) {
      throw new IllegalArgumentException("DownloadStreamConfig cannot be null");
    }

    boolean decompress = config.isDecompress();

    logger.debug(
        "Download data to stream: stageName={}" + ", sourceFileName={}", stageName, sourceFileName);

    if (isNullOrEmpty(stageName)) {
      throw new SnowflakeSQLLoggedException(
          sfSession,
          ErrorCode.INTERNAL_ERROR.getMessageCode(),
          SqlState.INTERNAL_ERROR,
          "stage name is null or empty");
    }

    if (isNullOrEmpty(sourceFileName)) {
      throw new SnowflakeSQLLoggedException(
          sfSession,
          ErrorCode.INTERNAL_ERROR.getMessageCode(),
          SqlState.INTERNAL_ERROR,
          "source file name is null or empty");
    }

    SnowflakeStatementImpl stmt =
        new SnowflakeStatementImpl(
            this,
            ResultSet.TYPE_FORWARD_ONLY,
            ResultSet.CONCUR_READ_ONLY,
            ResultSet.CLOSE_CURSORS_AT_COMMIT);

    String stageRef = buildStageFileRef(stageName, sourceFileName);
    String quotedStageRef = quoteStageRefIfNeeded(stageRef);

    StringBuilder getCommand = new StringBuilder();
    getCommand.append("get ");
    getCommand.append(quotedStageRef);

    // this is a fake path, used to form Get query and retrieve stage info,
    // no file will be downloaded to this location
    getCommand.append(" file:///tmp/ /*jdbc download stream*/");

    SFBaseFileTransferAgent transferAgent =
        sfConnectionHandler.getFileTransferAgent(getCommand.toString(), stmt.getSFBaseStatement());

    InputStream stream = transferAgent.downloadStream(sourceFileName);

    if (decompress) {
      try {
        return new GZIPInputStream(stream);
      } catch (IOException ex) {
        throw new SnowflakeSQLLoggedException(
            sfSession,
            ErrorCode.INTERNAL_ERROR.getMessageCode(),
            SqlState.INTERNAL_ERROR,
            ex.getMessage());
      }
    } else {
      return stream;
    }
  }

  public void setInjectedDelay(int delay) throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    sfSession.setInjectedDelay(delay);
  }

  public void injectedDelay() throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();

    int d = _injectedDelay.get();

    if (d != 0) {
      _injectedDelay.set(0);
      try {
        logger.trace("delayed for {}", d);

        Thread.sleep(d);
      } catch (InterruptedException ex) {
      }
    }
  }

  public void setInjectFileUploadFailure(String fileToFail) throws SQLException {
    raiseSQLExceptionIfConnectionIsClosed();
    sfSession.setInjectFileUploadFailure(fileToFail);
  }

  public SFBaseSession getSFBaseSession() {
    return getSFBaseSession(null);
  }

  public SFBaseSession getSFBaseSession(InternalCallMarker internalCallMarker) {
    recordIfExternal("SnowflakeConnectionImpl", "getSFBaseSession", internalCallMarker);
    return sfSession;
  }

  // Convenience method to return an SFSession-typed SFBaseSession object, but
  // performs the type-checking as necessary.
  public SFSession getSfSession() throws SnowflakeSQLException {
    return getSfSession(null);
  }

  public SFSession getSfSession(InternalCallMarker internalCallMarker)
      throws SnowflakeSQLException {
    recordIfExternal("SnowflakeConnectionImpl", "getSfSession", internalCallMarker);
    if (sfSession instanceof SFSession) {
      return (SFSession) sfSession;
    }

    throw new SnowflakeSQLException("getSFSession() called with a different SFBaseSession type.");
  }

  private void appendWarning(SQLWarning w) {
    if (sqlWarnings == null) {
      sqlWarnings = w;
    } else {
      sqlWarnings.setNextWarning(w);
    }
  }

  private void appendWarnings(List<SFException> warnings) {
    for (SFException e : warnings) {
      appendWarning(new SQLWarning(e.getMessage(), e.getSqlState(), e.getVendorCode()));
    }
  }

  public boolean getShowStatementParameters() {
    return showStatementParameters;
  }

  public void removeClosedStatement(Statement stmt) {
    openStatements.remove(stmt);
  }

  private static String escapeIdentifier(String name) {
    return name == null ? null : name.replace("\"", "\"\"");
  }

  /**
   * Strips outer single-quote or dollar-quote delimiters from a stage name, unescapes doubled
   * single quotes, and ensures the result starts with {@code @}.
   */
  static String normalizeStageNameForRef(String stageName) {
    if (stageName == null) {
      return null;
    }
    String normalized = stageName;
    if (isDollarQuotedStageRef(normalized)) {
      normalized = normalized.substring(2, normalized.length() - 2);
    } else if (isSingleQuotedStageRef(normalized)) {
      normalized = unescapeSingleQuotedContent(normalized.substring(1, normalized.length() - 1));
    }
    if (!normalized.startsWith("@")) {
      normalized = "@" + normalized;
    }
    return normalized;
  }

  /** Builds an unquoted {@code @stage/file} reference for GET commands. */
  static String buildStageFileRef(String stageName, String fileName) {
    StringBuilder ref = new StringBuilder(normalizeStageNameForRef(stageName));
    ref.append("/");
    if (fileName != null && fileName.startsWith("/")) {
      fileName = fileName.substring(1);
    }
    ref.append(fileName);
    return ref.toString();
  }

  private static String unescapeSingleQuotedContent(String content) {
    return content.replace("''", "'");
  }

  private static boolean containsUnescapedSingleQuote(String content) {
    for (int i = 0; i < content.length(); i++) {
      if (content.charAt(i) == '\'') {
        if (i + 1 < content.length() && content.charAt(i + 1) == '\'') {
          i++;
        } else {
          return true;
        }
      }
    }
    return false;
  }

  private static boolean isSingleQuotedStageRef(String stageRef) {
    if (stageRef == null || stageRef.length() < 2) {
      return false;
    }
    if (!stageRef.startsWith("'") || !stageRef.endsWith("'")) {
      return false;
    }
    return !containsUnescapedSingleQuote(stageRef.substring(1, stageRef.length() - 1));
  }

  private static boolean isDollarQuotedStageRef(String stageRef) {
    return stageRef != null
        && stageRef.length() >= 4
        && stageRef.startsWith("$$")
        && stageRef.endsWith("$$");
  }

  /**
   * Returns true if a stage reference contains characters that require single-quote wrapping in
   * PUT/GET SQL. Safe characters are ASCII alphanumerics and {@code _$./@~%"-:} which are valid
   * unquoted in Snowflake file-operation SQL. Anything else (spaces, non-ASCII/unicode, backslash,
   * wildcard chars) triggers quoting.
   */
  static boolean needsStageQuoting(String stageRef) {
    if (stageRef == null) {
      return false;
    }
    if (isSingleQuotedStageRef(stageRef) || isDollarQuotedStageRef(stageRef)) {
      return false;
    }
    for (int i = 0; i < stageRef.length(); i++) {
      char c = stageRef.charAt(i);
      if ((c >= 'A' && c <= 'Z')
          || (c >= 'a' && c <= 'z')
          || (c >= '0' && c <= '9')
          || "_$./@~%\"-:".indexOf(c) >= 0) {
        continue;
      }
      return true;
    }
    return false;
  }

  /**
   * Wraps a stage reference in single quotes if it contains characters that require quoting (e.g.
   * non-ASCII/unicode characters in schema or stage names). Any embedded single quotes are doubled.
   * Already-quoted references (single-quote or dollar-quote) are returned unchanged.
   */
  static String quoteStageRefIfNeeded(String stageRef) {
    if (stageRef == null || !needsStageQuoting(stageRef)) {
      return stageRef;
    }
    return "'" + stageRef.replace("'", "''") + "'";
  }
}
