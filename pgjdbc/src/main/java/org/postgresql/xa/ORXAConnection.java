/*
 * Copyright (c) 2009, PostgreSQL Global Development Group
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * All rights reserved.
 *
 * Licensed under the 2-Clause BSD License (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://opensource.org/license/bsd-2-clause
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.postgresql.xa;

import org.postgresql.core.ORBaseConnection;
import org.postgresql.log.Log;
import org.postgresql.log.Logger;
import org.postgresql.util.GT;
import org.postgresql.util.PSQLException;
import org.postgresql.util.PSQLState;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.LinkedList;
import java.util.List;

import javax.sql.ConnectionEvent;
import javax.sql.ConnectionEventListener;
import javax.sql.StatementEventListener;
import javax.sql.XAConnection;
import javax.transaction.xa.XAException;
import javax.transaction.xa.XAResource;
import javax.transaction.xa.Xid;

/**
 * The oGRAC implementation of {@link XAResource}.</p>
 *
 * @author zhangting
 * @since  2026-12-26
 */
public class ORXAConnection implements XAConnection, XAResource {
  private static Log LOGGER = Logger.getLogger(ORXAConnection.class.getName());

  private final ORBaseConnection conn;

  private Xid currentXid;

  private State state;
  private Xid preparedXid;
  private boolean isCommittedOrRolledBack;

  /*
   * When an XA transaction is started, we put the underlying connection into non-autocommit mode.
   * The old setting is saved in localAutoCommitMode, so that we can restore it when the XA
   * transaction ends and the connection returns into local transaction mode.
   */
  private boolean isLocalAutoCommitMode = true;

  private final List<ConnectionEventListener> listeners = new LinkedList<ConnectionEventListener>();

  /**
   * Creates an {@link ORXAConnection} wrapping the given oGRAC connection.
   *
   * <p>The XA transaction state is initialized to {@code IDLE}. The underlying connection is not
   * switched into XA mode until {@link #start(Xid, int)} is called.
   *
   * @param conn the underlying oGRAC connection to wrap
   */
  public ORXAConnection(ORBaseConnection conn) {
    this.conn = conn;
    this.state = State.IDLE;
  }

  private void debug(String s) {
    if (LOGGER.isTraceEnabled()) {
      LOGGER.trace("XAResource " + Integer.toHexString(this.hashCode()) + ": " + s);
    }
  }

  @Override
  public Connection getConnection() throws SQLException {
    // When we're outside an XA transaction, autocommit is supposed to be true, per usual JDBC
    // convention. When an XA transaction is in progress, it should be false.
    if (state == State.IDLE) {
      conn.setAutoCommit(true);
    }

    /*
     * Wrap the connection in a proxy to forbid application from fiddling with transaction state
     * directly during an XA transaction.
     */
    ConnectionHandler handler = new ConnectionHandler(conn);
    Object proxy = Proxy.newProxyInstance(getClass().getClassLoader(),
        new Class[]{Connection.class}, handler);
    if (!(proxy instanceof Connection)) {
      throw new PSQLException(GT.tr("Failed to create XA connection proxy"),
          PSQLState.UNEXPECTED_ERROR);
    }
    return (Connection) proxy;
  }

  @Override
  public XAResource getXAResource() {
    return this;
  }

  @Override
  public void close() throws SQLException {
    if (conn != null && !conn.isClosed()) {
      conn.close();
    }
  }

  @Override
  public void addConnectionEventListener(ConnectionEventListener listener) {
    listeners.add(listener);
  }

  @Override
  public void removeConnectionEventListener(ConnectionEventListener listener) {
    listeners.remove(listener);
  }

  @Override
  public void addStatementEventListener(StatementEventListener listener) {
  }

  @Override
  public void removeStatementEventListener(StatementEventListener listener) {
  }

  private void fireConnectionClosed() {
    ConnectionEvent evt = null;
    ConnectionEventListener[] local = listeners.toArray(new ConnectionEventListener[0]);
    for (ConnectionEventListener listener : local) {
      if (evt == null) {
        evt = new ConnectionEvent(this);
      }
      listener.connectionClosed(evt);
    }
  }

  /*
   * A java.sql.Connection proxy class to forbid calls to transaction control methods while the
   * connection is used for an XA transaction.
   */
  private class ConnectionHandler implements InvocationHandler {
    private final Connection con;

    ConnectionHandler(Connection con) {
      this.con = con;
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
      if (state != State.IDLE) {
        String methodName = method.getName();
        if (methodName.equals("commit")
            || methodName.equals("rollback")
            || methodName.equals("setSavePoint")
            || (methodName.equals("setAutoCommit")
            && args[0] instanceof Boolean
            && (Boolean) args[0])) {
          throw new PSQLException(
              GT.tr(
                  "Transaction control methods setAutoCommit(true), commit, rollback and "
                      + "setSavePoint not allowed while an XA transaction is active."),
              PSQLState.OBJECT_NOT_IN_STATE);
        }
      }
      Object[] invokeArgs = args;
      try {
        /*
         * If the argument to equals-method is also a wrapper, present the original unwrapped
         * connection to the underlying equals method.
         */
        if (method.getName().equals("equals")) {
          Object arg = invokeArgs[0];
          if (Proxy.isProxyClass(arg.getClass())) {
            InvocationHandler h = Proxy.getInvocationHandler(arg);
            if (h instanceof ConnectionHandler) {
              // unwrap argument
              invokeArgs = new Object[]{((ConnectionHandler) h).con};
            }
          }
        }

        return method.invoke(con, invokeArgs);
      } catch (InvocationTargetException ex) {
        throw ex.getTargetException();
      }
    }
  }

  @Override
  public void start(Xid xid, int flags) throws XAException {
    if (LOGGER.isTraceEnabled()) {
      debug("starting transaction xid = " + xid);
    }

    if (flags != XAResource.TMNOFLAGS && flags != XAResource.TMRESUME
        && flags != XAResource.TMJOIN) {
      throw new PGXAException(GT.tr("Invalid flags {0}", flags), XAException.XAER_INVAL);
    }

    if (xid == null) {
      throw new PGXAException(GT.tr("xid must not be null"), XAException.XAER_INVAL);
    }

    if (state == State.ACTIVE) {
      throw new PGXAException(GT.tr("Connection is busy with another transaction"),
          XAException.XAER_PROTO);
    }

    if (flags == TMRESUME) {
      throw new PGXAException(GT.tr("suspend/resume not implemented"), XAException.XAER_RMERR);
    }

    if (flags == TMJOIN) {
      if (state != State.ENDED) {
        throw new PGXAException(
            GT.tr(
                "Invalid protocol state requested. Attempted transaction interleaving is not "
                    + "supported. xid={0}, currentXid={1}, state={2}, flags={3}",
                xid, currentXid, state, flags), XAException.XAER_RMERR);
      }

      if (!xid.equals(currentXid)) {
        throw new PGXAException(
            GT.tr(
                "Invalid protocol state requested. Attempted transaction interleaving is not "
                    + "supported. xid={0}, currentXid={1}, state={2}, flags={3}",
                xid, currentXid, state, flags), XAException.XAER_RMERR);
      }
    } else if (state == State.ENDED) {
      throw new PGXAException(GT.tr("Invalid protocol state requested. Attempted transaction "
              + "interleaving is not supported. xid={0}, currentXid={1}, state={2}, flags={3}", xid,
              currentXid, state, flags),
          XAException.XAER_RMERR);
    }

    // Only need save localAutoCommitMode for NOFLAGS, TMRESUME and TMJOIN already saved old
    // localAutoCommitMode.
    if (flags == TMNOFLAGS) {
      try {
        isLocalAutoCommitMode = conn.getAutoCommit();
        conn.setAutoCommit(false);
      } catch (SQLException ex) {
        throw new PGXAException(GT.tr("Error disabling autocommit"), ex, XAException.XAER_RMERR);
      }
    }

    state = State.ACTIVE;
    currentXid = xid;
    preparedXid = null;
    isCommittedOrRolledBack = false;
  }

  @Override
  public void end(Xid xid, int flags) throws XAException {
    if (LOGGER.isTraceEnabled()) {
      debug("ending transaction xid = " + xid);
    }

    if (flags != XAResource.TMSUSPEND && flags != XAResource.TMFAIL
        && flags != XAResource.TMSUCCESS) {
      throw new PGXAException(GT.tr("Invalid flags {0}", flags), XAException.XAER_INVAL);
    }

    if (xid == null) {
      throw new PGXAException(GT.tr("xid must not be null"), XAException.XAER_INVAL);
    }

    if (state != State.ACTIVE || !currentXid.equals(xid)) {
      throw new PGXAException(GT.tr("tried to call end without corresponding start call. "
              + "state={0}, start xid={1}, currentXid={2}, preparedXid={3}",
          state, xid, currentXid, preparedXid), XAException.XAER_PROTO);
    }

    if (flags == XAResource.TMSUSPEND) {
      throw new PGXAException(GT.tr("suspend/resume not implemented"), XAException.XAER_RMERR);
    }

    state = State.ENDED;
  }

  @Override
  public int prepare(Xid xid) throws XAException {
    if (LOGGER.isTraceEnabled()) {
      debug("preparing transaction xid = " + xid);
    }

    if (currentXid == null && preparedXid != null) {
      if (LOGGER.isTraceEnabled()) {
        debug("Prepare xid " + xid + " but current connection is not attached to a transaction"
            + " while it was prepared in past with prepared xid " + preparedXid);
      }
      throw new PGXAException(GT.tr(
          "Preparing already prepared transaction, the prepared xid {0}, prepare xid={1}",
              preparedXid, xid), XAException.XAER_PROTO);
    } else if (currentXid == null) {
      throw new PGXAException(GT.tr(
          "Current connection does not have an associated xid. prepare xid={0}", xid), XAException.XAER_NOTA);
    }
    if (!currentXid.equals(xid)) {
      if (LOGGER.isTraceEnabled()) {
        debug("Error to prepare xid " + xid + ", the current connection already bound with xid " + currentXid);
      }
      throw new PGXAException(GT.tr(
          "Not implemented: Prepare must be issued using the same connection that started "
              + "the transaction. currentXid={0}, prepare xid={1}", currentXid, xid),
          XAException.XAER_RMERR);
    }
    if (state != State.ENDED) {
      throw new PGXAException(GT.tr("Prepare called before end. prepare xid={0}, state={1}",
              xid), XAException.XAER_INVAL);
    }

    state = State.IDLE;
    preparedXid = currentXid;
    currentXid = null;

    try {
      String s = RecoveredXid.xidToString(xid);
      Statement stmt = conn.createStatement();
      try {
        stmt.executeUpdate("PREPARE TRANSACTION '" + s + "'");
      } finally {
        stmt.close();
      }
      conn.setAutoCommit(isLocalAutoCommitMode);

      return XA_OK;
    } catch (SQLException ex) {
      throw new PGXAException(GT.tr("Error preparing transaction. prepare xid={0}", xid),
              ex, mapSQLStateToXAErrorCode(ex));
    }
  }

  @Override
  public Xid[] recover(int flag) throws XAException {
    if (flag != TMSTARTRSCAN && flag != TMENDRSCAN && flag != TMNOFLAGS
        && flag != (TMSTARTRSCAN | TMENDRSCAN)) {
      throw new PGXAException(GT.tr("Invalid flags {0}", flag), XAException.XAER_INVAL);
    }

    // All clear. We return all the xids in the first TMSTARTRSCAN call, and always return
    // an empty array otherwise.
    if ((flag & TMSTARTRSCAN) == 0) {
      return new Xid[0];
    } else {
      try (Statement stmt = conn.createStatement();
          ResultSet rs = stmt.executeQuery(
              "SELECT gid FROM pg_prepared_xacts where database = current_database()")) {
        LinkedList<Xid> l = new LinkedList<Xid>();
        while (rs.next()) {
          Xid recoveredXid = RecoveredXid.stringToXid(rs.getString(1));
          if (recoveredXid != null) {
            l.add(recoveredXid);
          }
        }
        return l.toArray(new Xid[l.size()]);
      } catch (SQLException ex) {
        throw new PGXAException(GT.tr("Error during recover"), ex, XAException.XAER_RMERR);
      }
    }
  }

  @Override
  public void rollback(Xid xid) throws XAException {
    if (LOGGER.isTraceEnabled()) {
      debug("rolling back xid = " + xid);
    }

    try {
      if (currentXid != null && currentXid.equals(xid)) {
        state = State.IDLE;
        currentXid = null;
        conn.rollback();
        conn.setAutoCommit(isLocalAutoCommitMode);
      } else {
        String s = RecoveredXid.xidToString(xid);

        conn.setAutoCommit(true);
        Statement stmt = conn.createStatement();
        try {
          stmt.executeUpdate("ROLLBACK PREPARED '" + s + "'");
        } finally {
          stmt.close();
        }
      }
      isCommittedOrRolledBack = true;
    } catch (SQLException ex) {
      throw new PGXAException(GT.tr("Error rolling back prepared transaction. rollback xid={0}, "
          + "preparedXid={1}, currentXid={2}", xid, preparedXid), ex, XAException.XAER_RMERR);
    }
  }

  @Override
  public void commit(Xid xid, boolean isOnePhase) throws XAException {
    if (LOGGER.isTraceEnabled()) {
      debug("committing xid = " + xid + (isOnePhase ? " (one phase) " : " (two phase)"));
    }

    if (xid == null) {
      throw new PGXAException(GT.tr("xid must not be null"), XAException.XAER_INVAL);
    }

    if (isOnePhase) {
      commitOnePhase(xid);
    } else {
      commitPrepared(xid);
    }
  }

  private void commitOnePhase(Xid xid) throws XAException {
    try {
      if (xid.equals(preparedXid)) {
        throw new PGXAException(GT.tr("One-phase commit called for xid {0} but "
                + "connection was prepared with xid {1}",
            xid, preparedXid), XAException.XAER_PROTO);
      }
      if (currentXid == null && !isCommittedOrRolledBack) {
        // In fact, we don't know if xid is bogus, or if it just wasn't associated with this connection.
        // Assume it's our fault.
        throw new PGXAException(GT.tr(
            "Not implemented: one-phase commit must be issued using the same "
                + "connection that was used to start it", xid),
            XAException.XAER_RMERR);
      }
      if (!xid.equals(currentXid) || isCommittedOrRolledBack) {
        throw new PGXAException(GT.tr("One-phase commit with unknown xid. "
                + "commit xid={0}, currentXid={1}",
            xid, currentXid), XAException.XAER_NOTA);
      }
      if (state != State.ENDED) {
        throw new PGXAException(GT.tr("commit called before end. commit xid={0}, state={1}",
                xid, state), XAException.XAER_PROTO);
      }

      state = State.IDLE;
      currentXid = null;
      isCommittedOrRolledBack = true;

      conn.commit();
      conn.setAutoCommit(isLocalAutoCommitMode);
    } catch (SQLException ex) {
      throw new PGXAException(GT.tr("Error during one-phase commit. commit xid={0}", xid),
              ex, mapSQLStateToXAErrorCode(ex));
    }
  }

  private void commitPrepared(Xid xid) throws XAException {
    try {
      if (state != State.IDLE) {
        throw new PGXAException(
            GT.tr("Not implemented: 2nd phase commit must be issued using an idle connection. "
                + "commit xid={0}, currentXid={1}, state={2]", xid, currentXid, state),
            XAException.XAER_RMERR);
      }

      String s = RecoveredXid.xidToString(xid);

      isLocalAutoCommitMode = conn.getAutoCommit();
      conn.setAutoCommit(true);
      Statement stmt = conn.createStatement();
      try {
        stmt.executeUpdate("COMMIT PREPARED '" + s + "'");
      } finally {
        stmt.close();
        conn.setAutoCommit(isLocalAutoCommitMode);
      }
      isCommittedOrRolledBack = true;
    } catch (SQLException ex) {
      int errorCode = XAException.XAER_RMERR;
      if (PSQLState.UNDEFINED_OBJECT.getState().equals(ex.getSQLState())) {
        if (isCommittedOrRolledBack || !xid.equals(preparedXid)) {
          if (LOGGER.isTraceEnabled()) {
            debug("committing xid " + xid + " while the connection prepared xid is " + preparedXid
                + (isCommittedOrRolledBack ? ", but the connection "
                + "was already committed/rolled-back" : ""));
          }
          errorCode = XAException.XAER_NOTA;
        }
      }
      if (PSQLState.isConnectionError(ex.getSQLState())) {
        if (LOGGER.isTraceEnabled()) {
          debug("commit connection failure (sql error code " + ex.getSQLState() + "), "
              + "reconnection could be expected");
        }
        errorCode = XAException.XAER_RMFAIL;
      }
      throw new PGXAException(GT.tr("Error committing prepared transaction. commit xid={0}, "
          + "preparedXid={1}, currentXid={2}", xid, preparedXid, currentXid), ex, errorCode);
    }
  }

  @Override
  public boolean isSameRM(XAResource xares) throws XAException {
    // This trivial implementation makes sure that the
    // application server doesn't try to use another connection
    // for prepare, commit and rollback commands.
    return xares == this;
  }

  @Override
  public void forget(Xid xid) throws XAException {
    throw new PGXAException(GT.tr("Heuristic commit/rollback not supported. forget xid={0}", xid),
        XAException.XAER_NOTA);
  }

  @Override
  public int getTransactionTimeout() {
    return 0;
  }

  @Override
  public boolean setTransactionTimeout(int seconds) {
    return false;
  }

  private int mapSQLStateToXAErrorCode(SQLException sqlException) {
    if (isPostgreSQLIntegrityConstraintViolation(sqlException)) {
      return XAException.XA_RBINTEGRITY;
    }

    return XAException.XAER_RMFAIL;
  }

  private boolean isPostgreSQLIntegrityConstraintViolation(SQLException sqlException) {
    return sqlException instanceof PSQLException
        && sqlException.getSQLState().length() == 5
        && sqlException.getSQLState().startsWith("23"); // Class 23 - Integrity Constraint Violation
  }

  private enum State {
    IDLE,
    ACTIVE,
    ENDED
  }
}
