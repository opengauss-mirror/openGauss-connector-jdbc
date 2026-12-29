/*
 * Copyright (c) 2007, PostgreSQL Global Development Group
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

import org.postgresql.ds.common.PGObjectFactory;

import java.util.Hashtable;

import javax.naming.Context;
import javax.naming.Name;
import javax.naming.Reference;

/**
 * An ObjectFactory implementation for ORXADataSource-objects.
 *
 * @author zhangting
 * @since  2026-12-26
 */
public class ORXADataSourceFactory extends PGObjectFactory {
  /**
   * This method is invoked by the JNDI naming service to construct the object described by
   * {@code ref}. If the reference describes an {@code ORXADataSource} (class name
   * {@code org.postgresql.xa.ORXADataSource}), an XA-enabled data source is created and its
   * properties are populated from the reference; otherwise {@code null} is returned so that the
   * naming service can try other factories.
   *
   * @param obj The possibly null object containing location or reference
   *              information that can be used in creating an object.
   * @param name The name of this object relative to {@code nameCtx},
   *              or null if no name is specified.
   * @param nameCtx The context relative to which the {@code name}
   *              parameter is specified, or null if {@code name} is
   *              relative to the default initial context.
   * @param environment The possibly null environment that is used in
   *              creating the object.
   * @return An {@link ORXADataSource} instance, or {@code null} if the reference does not describe
   *            an {@code ORXADataSource}.
   */
  public Object getObjectInstance(Object obj, Name name, Context nameCtx,
      Hashtable<?, ?> environment) {
    if (!(obj instanceof Reference)) {
      return null;
    }
    Reference ref = (Reference) obj;
    String className = ref.getClassName();
    if (className.equals("org.postgresql.xa.ORXADataSource")) {
      return loadXADataSource(ref);
    } else {
      return null;
    }
  }

  private Object loadXADataSource(Reference ref) {
    ORXADataSource ds = new ORXADataSource();
    return loadBaseDataSource(ds, ref);
  }
}
