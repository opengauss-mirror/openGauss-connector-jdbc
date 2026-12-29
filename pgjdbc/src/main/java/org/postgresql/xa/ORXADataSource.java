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
import org.postgresql.ds.common.BaseDataSource;
import org.postgresql.util.GT;
import org.postgresql.util.PSQLException;
import org.postgresql.util.PSQLState;

import java.sql.Connection;
import java.sql.SQLException;

import javax.naming.Reference;
import javax.sql.XAConnection;
import javax.sql.XADataSource;

/**
 * XA-enabled DataSource implementation for oGRAC connections.
 *
 * @author zhangting
 * @since  2026-12-26
 */
public class ORXADataSource extends BaseDataSource implements XADataSource {
  @Override
  public XAConnection getXAConnection() throws SQLException {
    return getXAConnection(getUser(), getPassword());
  }

  @Override
  public XAConnection getXAConnection(String user, String password) throws SQLException {
    Connection con = super.getConnection(user, password);
    if (!(con instanceof ORBaseConnection)) {
      throw new PSQLException(GT.tr("Connection is not an oGRAC connection"),
          PSQLState.INVALID_PARAMETER_VALUE);
    }
    return new ORXAConnection((ORBaseConnection) con);
  }

  @Override
  public String getDescription() {
    return "XA-enabled oGRAC DataSource from " + org.postgresql.util.DriverInfo.DRIVER_FULL_NAME;
  }

  /**
   * Creates a JNDI {@link Reference} that describes this {@link ORXADataSource}.
   *
   * <p>The reference records the data source class name and the object factory class name, so
   * that {@link ORXADataSourceFactory} can reconstruct the data source when it is looked up via
   * JNDI.
   *
   * @return a {@link Reference} describing this data source for JNDI
   */
  protected Reference createReference() {
    return new Reference(getClass().getName(), ORXADataSourceFactory.class.getName(), null);
  }
}
