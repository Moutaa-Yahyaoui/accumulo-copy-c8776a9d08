/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.accumulo.server.util;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.accumulo.fate.util.UtilWaitThread.sleepUninterruptibly;

import java.io.IOException;
import java.util.ArrayList;
import java.util.concurrent.TimeUnit;

import org.apache.accumulo.core.metadata.RootTable;
import org.apache.accumulo.core.tabletserver.log.LogEntry;
import org.apache.accumulo.fate.zookeeper.IZooReaderWriter;
import org.apache.accumulo.fate.zookeeper.ZooLock;
import org.apache.accumulo.fate.zookeeper.ZooUtil.NodeExistsPolicy;
import org.apache.accumulo.server.ServerContext;
import org.apache.zookeeper.KeeperException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RootTabletUtil {

  private static final Logger log = LoggerFactory.getLogger(RootTabletUtil.class);

  private RootTabletUtil() {}

  public static void setRootTabletDir(ServerContext context, String dir) throws IOException {
    IZooReaderWriter zoo = context.getZooReaderWriter();
    String zpath = context.getZooKeeperRoot() + RootTable.ZROOT_TABLET_PATH;
    try {
      zoo.putPersistentData(zpath, dir.getBytes(UTF_8), -1, NodeExistsPolicy.OVERWRITE);
    } catch (KeeperException e) {
      throw new IOException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException(e);
    }
  }

  public static String getRootTabletDir(ServerContext context) throws IOException {
    IZooReaderWriter zoo = context.getZooReaderWriter();
    String zpath = context.getZooKeeperRoot() + RootTable.ZROOT_TABLET_PATH;
    try {
      return new String(zoo.getData(zpath, null), UTF_8);
    } catch (KeeperException e) {
      throw new IOException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException(e);
    }
  }

  static String getZookeeperLogLocation(ServerContext context) {
    return context.getZooKeeperRoot() + RootTable.ZROOT_TABLET_WALOGS;
  }

  static void addRootLogEntry(ServerContext context, ZooLock zooLock, final LogEntry entry) {
    MetadataTableUtil.retryZooKeeperUpdate(context, zooLock, (rw) -> {
      String root = getZookeeperLogLocation(context);
      rw.putPersistentData(root + "/" + entry.getUniqueID(), entry.toBytes(),
          NodeExistsPolicy.OVERWRITE);
    });
  }

  static void getRootLogEntries(ServerContext context, final ArrayList<LogEntry> result)
      throws KeeperException, InterruptedException, IOException {
    IZooReaderWriter zoo = context.getZooReaderWriter();
    String root = getZookeeperLogLocation(context);
    // there's a little race between getting the children and fetching
    // the data. The log can be removed in between.
    while (true) {
      result.clear();
      for (String child : zoo.getChildren(root)) {
        try {
          LogEntry e = LogEntry.fromBytes(zoo.getData(root + "/" + child, null));
          // upgrade from !0;!0<< -> +r<<
          e = new LogEntry(RootTable.EXTENT, 0, e.server, e.filename);
          result.add(e);
        } catch (KeeperException.NoNodeException ex) {
          continue;
        }
      }
      break;
    }
  }
}
