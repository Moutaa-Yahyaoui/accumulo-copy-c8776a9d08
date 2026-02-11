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
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.concurrent.TimeUnit;

import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.AccumuloException;
import org.apache.accumulo.core.client.AccumuloSecurityException;
import org.apache.accumulo.core.client.BatchWriter;
import org.apache.accumulo.core.client.MutationsRejectedException;
import org.apache.accumulo.core.client.TableNotFoundException;
import org.apache.accumulo.core.clientImpl.Credentials;
import org.apache.accumulo.core.clientImpl.Writer;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.dataImpl.KeyExtent;
import org.apache.accumulo.core.metadata.MetadataTable;
import org.apache.accumulo.core.metadata.RootTable;
import org.apache.accumulo.core.metadata.schema.DataFileValue;
import org.apache.accumulo.core.metadata.schema.MetadataSchema.TabletsSection;
import org.apache.accumulo.core.tabletserver.log.LogEntry;
import org.apache.accumulo.core.tabletserver.thrift.ConstraintViolationException;
import org.apache.accumulo.core.util.ColumnFQ;
import org.apache.accumulo.core.util.Pair;
import org.apache.accumulo.fate.zookeeper.IZooReaderWriter;
import org.apache.accumulo.fate.zookeeper.ZooLock;
import org.apache.accumulo.server.ServerContext;
import org.apache.accumulo.server.fs.FileRef;
import org.apache.accumulo.server.fs.VolumeManager;
import org.apache.hadoop.io.Text;
import org.apache.zookeeper.KeeperException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.annotations.VisibleForTesting;

/**
 * provides a reference to the metadata table for updates by tablet servers
 */
public class MetadataTableUtil {

  private static Map<Credentials,Writer> root_tables = new HashMap<>();
  private static Map<Credentials,Writer> metadata_tables = new HashMap<>();
  private static final Logger log = LoggerFactory.getLogger(MetadataTableUtil.class);

  private MetadataTableUtil() {}

  public static synchronized Writer getMetadataTable(ServerContext context) {
    Credentials credentials = context.getCredentials();
    Writer metadataTable = metadata_tables.get(credentials);
    if (metadataTable == null) {
      metadataTable = new Writer(context, MetadataTable.ID);
      metadata_tables.put(credentials, metadataTable);
    }
    return metadataTable;
  }

  public static synchronized Writer getRootTable(ServerContext context) {
    Credentials credentials = context.getCredentials();
    Writer rootTable = root_tables.get(credentials);
    if (rootTable == null) {
      rootTable = new Writer(context, RootTable.ID);
      root_tables.put(credentials, rootTable);
    }
    return rootTable;
  }

  public static void putLockID(ServerContext context, ZooLock zooLock, Mutation m) {
    TabletsSection.ServerColumnFamily.LOCK_COLUMN.put(m,
        new Value(zooLock.getLockID().serialize(context.getZooKeeperRoot() + "/").getBytes(UTF_8)));
  }

  static void update(ServerContext context, Mutation m, KeyExtent extent) {
    update(context, null, m, extent);
  }

  public static void update(ServerContext context, ZooLock zooLock, Mutation m, KeyExtent extent) {
    Writer t = extent.isMeta() ? getRootTable(context) : getMetadataTable(context);
    update(context, t, zooLock, m);
  }

  public static void update(ServerContext context, Writer t, ZooLock zooLock, Mutation m) {
    if (zooLock != null)
      putLockID(context, zooLock, m);
    while (true) {
      try {
        t.update(m);
        return;
      } catch (AccumuloException | TableNotFoundException | AccumuloSecurityException e) {
        log.error("{}", e.getMessage(), e);
      } catch (ConstraintViolationException e) {
        log.error("{}", e.getMessage(), e);
        // retrying when a CVE occurs is probably futile and can cause problems, see ACCUMULO-3096
        throw new RuntimeException(e);
      }
      sleepUninterruptibly(1, TimeUnit.SECONDS);
    }
  }

  public static void updateTabletFlushID(KeyExtent extent, long flushID, ServerContext context,
      ZooLock zooLock) {
    TabletMetadataUtil.updateTabletFlushID(extent, flushID, context, zooLock);
  }

  public static void updateTabletCompactID(KeyExtent extent, long compactID, ServerContext context,
      ZooLock zooLock) {
    TabletMetadataUtil.updateTabletCompactID(extent, compactID, context, zooLock);
  }

  public static void updateTabletDataFile(long tid, KeyExtent extent,
      Map<FileRef,DataFileValue> estSizes, String time, ServerContext context, ZooLock zooLock) {
    TabletMetadataUtil.updateTabletDataFile(tid, extent, estSizes, time, context, zooLock);
  }

  public static void updateTabletDir(KeyExtent extent, String newDir, ServerContext context,
      ZooLock lock) {
    TabletMetadataUtil.updateTabletDir(extent, newDir, context, lock);
  }

  public static void addTablet(KeyExtent extent, String path, ServerContext context, char timeType,
      ZooLock lock) {
    TabletMetadataUtil.addTablet(extent, path, context, timeType, lock);
  }

  public static void updateTabletVolumes(KeyExtent extent, List<LogEntry> logsToRemove,
      List<LogEntry> logsToAdd, List<FileRef> filesToRemove,
      SortedMap<FileRef,DataFileValue> filesToAdd, String newDir, ZooLock zooLock,
      ServerContext context) {
    TabletMetadataUtil.updateTabletVolumes(extent, logsToRemove, logsToAdd, filesToRemove, filesToAdd,
        newDir, zooLock, context);
  }

  interface ZooOperation {
    void run(IZooReaderWriter rw) throws KeeperException, InterruptedException, IOException;
  }

  static void retryZooKeeperUpdate(ServerContext context, ZooLock zooLock,
      ZooOperation op) {
    while (true) {
      try {
        IZooReaderWriter zoo = context.getZooReaderWriter();
        if (zoo.isLockHeld(zooLock.getLockID())) {
          op.run(zoo);
        }
        break;
      } catch (Exception e) {
        log.error("Unexpected exception {}", e.getMessage(), e);
      }
      sleepUninterruptibly(1, TimeUnit.SECONDS);
    }
  }

  public static SortedMap<FileRef,DataFileValue> getDataFileSizes(KeyExtent extent,
      ServerContext context) {
    return TabletMetadataUtil.getDataFileSizes(extent, context);
  }

  public static void rollBackSplit(Text metadataEntry, Text oldPrevEndRow, ServerContext context,
      ZooLock zooLock) {
    TabletSplitUtil.rollBackSplit(metadataEntry, oldPrevEndRow, context, zooLock);
  }

  public static void splitTablet(KeyExtent extent, Text oldPrevEndRow, double splitRatio,
      ServerContext context, ZooLock zooLock) {
    TabletSplitUtil.splitTablet(extent, oldPrevEndRow, splitRatio, context, zooLock);
  }

  public static void finishSplit(Text metadataEntry, Map<FileRef,DataFileValue> datafileSizes,
      List<FileRef> highDatafilesToRemove, final ServerContext context, ZooLock zooLock) {
    TabletSplitUtil.finishSplit(metadataEntry, datafileSizes, highDatafilesToRemove, context,
        zooLock);
  }

  public static void finishSplit(KeyExtent extent, Map<FileRef,DataFileValue> datafileSizes,
      List<FileRef> highDatafilesToRemove, ServerContext context, ZooLock zooLock) {
    TabletSplitUtil.finishSplit(extent, datafileSizes, highDatafilesToRemove, context, zooLock);
  }

  public static void addDeleteEntries(KeyExtent extent, Set<FileRef> datafilesToDelete,
      ServerContext context) {
    DeletesUtil.addDeleteEntries(extent, datafilesToDelete, context);
  }

  public static void addDeleteEntry(ServerContext context, TableId tableId, String path) {
    DeletesUtil.addDeleteEntry(context, tableId, path);
  }

  public static Mutation createDeleteMutation(ServerContext context, TableId tableId,
      String pathToRemove) {
    return DeletesUtil.createDeleteMutation(context, tableId, pathToRemove);
  }

  public static void removeScanFiles(KeyExtent extent, Set<FileRef> scanFiles,
      ServerContext context, ZooLock zooLock) {
    DeletesUtil.removeScanFiles(extent, scanFiles, context, zooLock);
  }

  public static void splitDatafiles(Text midRow, double splitRatio,
      Map<FileRef,FileUtil.FileInfo> firstAndLastRows, SortedMap<FileRef,DataFileValue> datafiles,
      SortedMap<FileRef,DataFileValue> lowDatafileSizes,
      SortedMap<FileRef,DataFileValue> highDatafileSizes, List<FileRef> highDatafilesToRemove) {
    TabletSplitUtil.splitDatafiles(midRow, splitRatio, firstAndLastRows, datafiles, lowDatafileSizes,
        highDatafileSizes, highDatafilesToRemove);
  }

  public static void deleteTable(TableId tableId, boolean insertDeletes, ServerContext context,
      ZooLock lock) throws AccumuloException {
    DeletesUtil.deleteTable(tableId, insertDeletes, context, lock);
  }

  static String getZookeeperLogLocation(ServerContext context) {
    return RootTabletUtil.getZookeeperLogLocation(context);
  }

  public static void setRootTabletDir(ServerContext context, String dir) throws IOException {
    RootTabletUtil.setRootTabletDir(context, dir);
  }

  public static String getRootTabletDir(ServerContext context) throws IOException {
    return RootTabletUtil.getRootTabletDir(context);
  }

  public static Pair<List<LogEntry>,SortedMap<FileRef,DataFileValue>>
      getFileAndLogEntries(ServerContext context, KeyExtent extent)
          throws KeeperException, InterruptedException, IOException {
    return TabletMetadataUtil.getFileAndLogEntries(context, extent);
  }

  public static List<LogEntry> getLogEntries(ServerContext context, KeyExtent extent)
      throws IOException, KeeperException, InterruptedException {
    return LogEntryUtil.getLogEntries(context, extent);
  }

  static void getRootLogEntries(ServerContext context, final ArrayList<LogEntry> result)
      throws KeeperException, InterruptedException, IOException {
    RootTabletUtil.getRootLogEntries(context, result);
  }

  public static Iterator<LogEntry> getLogEntries(ServerContext context)
      throws IOException, KeeperException, InterruptedException {
    return LogEntryUtil.getLogEntries(context);
  }

  public static void removeUnusedWALEntries(ServerContext context, KeyExtent extent,
      final List<LogEntry> entries, ZooLock zooLock) {
    LogEntryUtil.removeUnusedWALEntries(context, extent, entries, zooLock);
  }

  @VisibleForTesting
  public static void initializeClone(String testTableName, TableId srcTableId, TableId tableId,
      AccumuloClient client, BatchWriter bw)
      throws TableNotFoundException, MutationsRejectedException {
    CloneUtil.initializeClone(testTableName, srcTableId, tableId, client, bw);
  }

  @VisibleForTesting
  public static int checkClone(String testTableName, TableId srcTableId, TableId tableId,
      AccumuloClient client, BatchWriter bw)
      throws TableNotFoundException, MutationsRejectedException {
    return CloneUtil.checkClone(testTableName, srcTableId, tableId, client, bw);
  }

  public static void cloneTable(ServerContext context, TableId srcTableId, TableId tableId,
      VolumeManager volumeManager) throws Exception {
    CloneUtil.cloneTable(context, srcTableId, tableId, volumeManager);
  }

  public static void chopped(ServerContext context, KeyExtent extent, ZooLock zooLock) {
    TabletMetadataUtil.chopped(context, extent, zooLock);
  }

  public static void removeBulkLoadEntries(AccumuloClient client, TableId tableId, long tid)
      throws Exception {
    BulkLoadUtil.removeBulkLoadEntries(client, tableId, tid);
  }

  public static List<FileRef> getBulkFilesLoaded(ServerContext context, AccumuloClient client,
      KeyExtent extent, long tid) {
    return BulkLoadUtil.getBulkFilesLoaded(context, client, extent, tid);
  }

  public static Map<Long,? extends Collection<FileRef>> getBulkFilesLoaded(ServerContext context,
      KeyExtent extent) {
    return BulkLoadUtil.getBulkFilesLoaded(context, extent);
  }

  public static void addBulkLoadInProgressFlag(ServerContext context, String path) {
    BulkLoadUtil.addBulkLoadInProgressFlag(context, path);
  }

  public static void removeBulkLoadInProgressFlag(ServerContext context, String path) {
    BulkLoadUtil.removeBulkLoadInProgressFlag(context, path);
  }

  public static SortedMap<Text,SortedMap<ColumnFQ,Value>>
      getTabletEntries(SortedMap<Key,Value> tabletKeyValues, List<ColumnFQ> columns) {
    return TabletMetadataUtil.getTabletEntries(tabletKeyValues, columns);
  }

}
