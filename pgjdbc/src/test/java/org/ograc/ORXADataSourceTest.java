/*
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

package org.ograc;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.junit.Assume.assumeTrue;

import org.postgresql.jdbc.ORConnection;
import org.postgresql.xa.ORXADataSource;
import org.postgresql.xa.PGXADataSource;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Random;

import javax.sql.XAConnection;
import javax.transaction.xa.XAException;
import javax.transaction.xa.XAResource;
import javax.transaction.xa.Xid;

/**
 * Tests for the oGRAC XA data source ({@link ORXADataSource}).
 *
 * @author zhangting
 * @since  2026-12-26
 */
public class ORXADataSourceTest {
  private static final String TABLE = "ograc_xa_t";

  private ORXADataSource ds;
  private Connection conn;

  private XAConnection xaconn;
  private XAResource xaRes;
  private Connection xaConn;

  @Before
  public void setUp() throws Exception {
    TestUtil.init();

    ds = new ORXADataSource();
    ds.setUrl(TestUtil.getUrl());
    ds.setUser(TestUtil.getUser());
    ds.setPassword(TestUtil.getPassword());

    conn = TestUtil.openDB();
    TestUtil.dropTable(conn, TABLE);
    try (Statement st = conn.createStatement()) {
      st.execute("create table " + TABLE + "(foo int)");
    }

    xaconn = ds.getXAConnection();
    xaRes = xaconn.getXAResource();
    xaConn = xaconn.getConnection();
  }

  @After
  public void tearDown() {
    if (xaconn != null) {
      try {
        xaconn.close();
      } catch (SQLException ignore) {
        // ignore
      }
    }
    if (conn != null) {
      try {
        rollbackPreparedXacts(conn);
      } catch (SQLException ignore) {
        // ignore
      }
      try {
        TestUtil.dropTable(conn, TABLE);
      } catch (SQLException ignore) {
        // ignore
      }
    }
    TestUtil.closeQuietly(conn);
  }

  @Test
  public void testGetXAConnectionSucceeds() throws Exception {
    ORXADataSource dataSource = new ORXADataSource();
    dataSource.setUrl(TestUtil.getUrl());
    dataSource.setUser(TestUtil.getUser());
    dataSource.setPassword(TestUtil.getPassword());

    XAConnection xaConnection = dataSource.getXAConnection();
    assertNotNull(xaConnection);
    try {
      assertNotNull(xaConnection.getXAResource());
      Connection c = xaConnection.getConnection();
      assertNotNull(c);
      assertFalse(c.isClosed());
    } finally {
      xaConnection.close();
    }
  }

  @Test
  public void testGetXAConnectionWithUserPassword() throws Exception {
    XAConnection xaConnection = ds.getXAConnection(TestUtil.getUser(), TestUtil.getPassword());
    assertNotNull(xaConnection);
    xaConnection.close();
  }

  @Test
  public void testIssue628OperationSteps() throws Exception {
    Connection normal = DriverManager.getConnection(
        TestUtil.getUrl(), TestUtil.getUser(), TestUtil.getPassword());
    try {
      assertTrue("normal connection should be ORConnection", normal instanceof ORConnection);
    } finally {
      TestUtil.closeQuietly(normal);
    }

    PGXADataSource pgDs = new PGXADataSource();
    pgDs.setUrl(TestUtil.getUrl());
    pgDs.setUser(TestUtil.getUser());
    pgDs.setPassword(TestUtil.getPassword());

    XAConnection xac = pgDs.getXAConnection();
    try {
      XAResource res = xac.getXAResource();
      Connection c = xac.getConnection();
      assertNotNull(res);
      assertNotNull(c);

      Xid xid = new CustomXid(1);
      res.start(xid, XAResource.TMNOFLAGS);
      assertEquals(1, c.createStatement().executeUpdate("insert into " + TABLE + " values (1)"));
      res.end(xid, XAResource.TMSUCCESS);
      res.commit(xid, true);

      try (Statement st = conn.createStatement();
          ResultSet rs = st.executeQuery("select count(*) from " + TABLE)) {
        assertTrue(rs.next());
        assertEquals(1, rs.getInt(1));
      }
    } finally {
      xac.close();
    }
  }

  @Test
  public void testPGXADataSourceWorksForOGrac() throws Exception {
    PGXADataSource pgDs = new PGXADataSource();
    pgDs.setUrl(TestUtil.getUrl());
    pgDs.setUser(TestUtil.getUser());
    pgDs.setPassword(TestUtil.getPassword());

    XAConnection xaConnection = pgDs.getXAConnection();
    assertNotNull(xaConnection);
    try {
      assertNotNull(xaConnection.getXAResource());
      Connection c = xaConnection.getConnection();
      assertNotNull(c);
      assertFalse(c.isClosed());
      try (Statement st = c.createStatement();
          ResultSet rs = st.executeQuery("select 1")) {
        assertTrue(rs.next());
        assertEquals(1, rs.getInt(1));
      }
    } finally {
      xaConnection.close();
    }
  }

  @Test
  public void testGetXAResourceAndConnection() throws Exception {
    assertNotNull(xaRes);
    Connection c = xaconn.getConnection();
    assertNotNull(c);
    assertFalse(c.isClosed());
    try (Statement st = c.createStatement();
        ResultSet rs = st.executeQuery("select 1")) {
      assertTrue(rs.next());
      assertEquals(1, rs.getInt(1));
    }
  }

  @Test
  public void testWrapperEquals() {
    assertTrue("Wrappers should be equal", xaConn.equals(xaConn));
  }

  @Test
  public void testOnePhaseCommit() throws Exception {
    Xid xid = new CustomXid(1);
    xaRes.start(xid, XAResource.TMNOFLAGS);
    assertEquals(1, xaConn.createStatement().executeUpdate("insert into " + TABLE + " values (1)"));
    xaRes.end(xid, XAResource.TMSUCCESS);
    xaRes.commit(xid, true);

    try (Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery("select count(*) from " + TABLE)) {
      assertTrue(rs.next());
      assertEquals(1, rs.getInt(1));
    }
  }

  @Test
  public void testOnePhaseRollbackWithoutPrepare() throws Exception {
    Xid xid = new CustomXid(2);
    xaRes.start(xid, XAResource.TMNOFLAGS);
    assertEquals(1, xaConn.createStatement().executeUpdate("insert into " + TABLE + " values (2)"));
    xaRes.end(xid, XAResource.TMSUCCESS);
    xaRes.rollback(xid);

    try (Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery("select count(*) from " + TABLE)) {
      assertTrue(rs.next());
      assertEquals(0, rs.getInt(1));
    }
  }

  @Test
  public void testTwoPhaseCommit() throws Exception {
    assumeTrue("max_prepared_transactions must be > 0", isPreparedTransactionEnabled());

    Xid xid = new CustomXid(3);
    xaRes.start(xid, XAResource.TMNOFLAGS);
    assertEquals(1, xaConn.createStatement().executeUpdate("insert into " + TABLE + " values (3)"));
    xaRes.end(xid, XAResource.TMSUCCESS);
    xaRes.prepare(xid);
    xaRes.commit(xid, false);

    try (Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery("select count(*) from " + TABLE)) {
      assertTrue(rs.next());
      assertEquals(1, rs.getInt(1));
    }
  }

  @Test
  public void testTwoPhaseRollbackPrepared() throws Exception {
    assumeTrue("max_prepared_transactions must be > 0", isPreparedTransactionEnabled());

    Xid xid = new CustomXid(4);
    xaRes.start(xid, XAResource.TMNOFLAGS);
    assertEquals(1, xaConn.createStatement().executeUpdate("insert into " + TABLE + " values (4)"));
    xaRes.end(xid, XAResource.TMSUCCESS);
    xaRes.prepare(xid);
    xaRes.rollback(xid);

    try (Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery("select count(*) from " + TABLE)) {
      assertTrue(rs.next());
      assertEquals(0, rs.getInt(1));
    }
  }

  @Test
  public void testRecoverPreparedXid() throws Exception {
    assumeTrue("max_prepared_transactions must be > 0", isPreparedTransactionEnabled());

    Xid xid = new CustomXid(5);
    xaRes.start(xid, XAResource.TMNOFLAGS);
    xaConn.createStatement().executeUpdate("insert into " + TABLE + " values (5)");
    xaRes.end(xid, XAResource.TMSUCCESS);
    xaRes.prepare(xid);

    boolean isRecovered = false;
    for (Xid recoveredXid : xaRes.recover(XAResource.TMSTARTRSCAN)) {
      if (xid.equals(recoveredXid)) {
        isRecovered = true;
        break;
      }
    }
    assertTrue("Did not recover prepared xid", isRecovered);

    xaRes.rollback(xid);
  }

  @Test
  public void testSuspendResumeNotSupported() throws Exception {
    Xid xid = new CustomXid(6);
    try {
      xaRes.start(xid, XAResource.TMRESUME);
      fail("TMRESUME is expected to fail");
    } catch (XAException e) {
      assertEquals(XAException.XAER_RMERR, e.errorCode);
    }
  }

  @Test
  public void testInvalidFlags() throws Exception {
    Xid xid = new CustomXid(7);
    try {
      xaRes.start(xid, 0xbad);
      fail("Invalid flags are expected to fail");
    } catch (XAException e) {
      assertEquals(XAException.XAER_INVAL, e.errorCode);
    }
  }

  private boolean isPreparedTransactionEnabled() throws SQLException {
    try (Statement st = conn.createStatement();
        ResultSet rs = st.executeQuery("SHOW max_prepared_transactions")) {
      if (rs.next()) {
        return rs.getInt(1) > 0;
      }
      return false;
    } catch (SQLException ignore) {
      return false;
    }
  }

  private static void rollbackPreparedXacts(Connection c) throws SQLException {
    try (Statement st = c.createStatement();
        ResultSet rs = st.executeQuery(
            "SELECT gid FROM pg_prepared_xacts WHERE database = current_database()")) {
      while (rs.next()) {
        try (Statement st2 = c.createStatement()) {
          st2.executeUpdate("ROLLBACK PREPARED '" + rs.getString(1) + "'");
        }
      }
    } catch (SQLException ignore) {
      // server may not support prepared transactions; nothing to clean up
    }
  }

  private static class CustomXid implements Xid {
    private static Random rand = new Random(System.currentTimeMillis());

    byte[] gtrid = new byte[Xid.MAXGTRIDSIZE];
    byte[] bqual = new byte[Xid.MAXBQUALSIZE];

    CustomXid(int i) {
      rand.nextBytes(gtrid);
      gtrid[0] = (byte) i;
      gtrid[1] = (byte) i;
      gtrid[2] = (byte) i;
      gtrid[3] = (byte) i;
      gtrid[4] = (byte) i;
      bqual[0] = 4;
      bqual[1] = 5;
      bqual[2] = 6;
    }

    @Override
    public int getFormatId() {
      return 0;
    }

    @Override
    public byte[] getGlobalTransactionId() {
      return gtrid;
    }

    @Override
    public byte[] getBranchQualifier() {
      return bqual;
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof Xid)) {
        return false;
      }
      Xid other = (Xid) o;
      return other.getFormatId() == getFormatId()
          && Arrays.equals(other.getBranchQualifier(), getBranchQualifier())
          && Arrays.equals(other.getGlobalTransactionId(), getGlobalTransactionId());
    }

    @Override
    public int hashCode() {
      final int prime = 31;
      int result = 1;
      result = prime * result + Arrays.hashCode(getBranchQualifier());
      result = prime * result + getFormatId();
      result = prime * result + Arrays.hashCode(getGlobalTransactionId());
      return result;
    }
  }
}
