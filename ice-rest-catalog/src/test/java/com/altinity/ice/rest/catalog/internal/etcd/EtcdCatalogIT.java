/*
 * Copyright (c) 2025 Altinity Inc and/or its affiliates. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.altinity.ice.rest.catalog.internal.etcd;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.altinity.ice.rest.catalog.internal.cmd.CatalogAdminService;
import com.altinity.ice.rest.catalog.internal.cmd.CatalogImportResult;
import com.altinity.ice.rest.catalog.internal.cmd.CatalogSnapshot;
import com.altinity.ice.rest.catalog.internal.config.CommitLockConfig;
import com.altinity.ice.rest.catalog.internal.maintenance.MaintenanceRunner;
import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.KV;
import io.etcd.jetcd.Txn;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import org.apache.iceberg.BaseMetastoreTableOperations;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NamespaceNotEmptyException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.view.SQLViewRepresentation;
import org.apache.iceberg.view.View;
import org.testcontainers.containers.GenericContainer;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

public class EtcdCatalogIT {

  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.StringType.get()));

  @SuppressWarnings("rawtypes")
  private final GenericContainer etcd =
      new GenericContainer("milvusdb/etcd:3.5.21-r2")
          .withExposedPorts(2379, 2380)
          .withEnv("ALLOW_NONE_AUTHENTICATION", "yes");

  private EtcdCatalog catalog;
  private Consumer<KV> preKvtx;

  @BeforeClass
  public void setUp() {
    etcd.start();
    String uri = "http://" + etcd.getHost() + ":" + etcd.getMappedPort(2379);
    catalog =
        new EtcdCatalog("default", uri, "/foo", new InMemoryFileIO()) {

          @Override
          protected Txn kvtx() {
            if (preKvtx != null) {
              var x = preKvtx;
              preKvtx = null;
              x.accept(this.kv);
            }
            return super.kvtx();
          }
        };
  }

  @AfterClass
  public void tearDown() throws Exception {
    catalog.close();
    etcd.stop();
  }

  @Test
  public void testNamespaceCreateDelete() {
    String ns = rand();
    Namespace parent = Namespace.of(ns);
    List<Namespace> namespaceList =
        IntStream.range(0, 2).mapToObj(i -> Namespace.of(parent.toString(), "ns" + i)).toList();
    catalog.createNamespace(parent);
    assertThatThrownBy(() -> catalog.createNamespace(parent))
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("already exists");
    namespaceList.forEach(namespace -> catalog.createNamespace(namespace));
    assertThat(catalog.listNamespaces(parent)).hasSize(2);
    assertThat(catalog.listNamespaces(parent))
        .isEqualTo(List.of(Namespace.of(ns, "ns0"), Namespace.of(ns, "ns1")));
    catalog.listNamespaces(parent).forEach(namespace -> catalog.dropNamespace(namespace));
    assertThat(catalog.listNamespaces(parent)).isEmpty();
  }

  @Test
  public void testNamespaceCreateConcurrent() {
    String ns = rand();
    preKvtx =
        kv -> {
          catalog.createNamespace(Namespace.of(ns));
        };
    assertThatThrownBy(() -> catalog.createNamespace(Namespace.of(ns)))
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining("commit failed");
  }

  @Test
  public void testNamespaceDeleteWithChildNamespace() {
    String ns = rand();
    catalog.createNamespace(Namespace.of(ns));
    catalog.createNamespace(Namespace.of(ns, "a"));
    assertThatThrownBy(() -> catalog.dropNamespace(Namespace.of(ns)))
        .isInstanceOf(NamespaceNotEmptyException.class);
  }

  @Test
  public void testNamespaceDeleteWithTable() {
    String ns = rand();
    catalog.createNamespace(Namespace.of(ns));
    catalog.createTable(TableIdentifier.of(ns, "a"), SCHEMA);
    assertThatThrownBy(() -> catalog.dropNamespace(Namespace.of(ns)))
        .isInstanceOf(NamespaceNotEmptyException.class);
  }

  @Test
  public void testNoSuchNamespace() {
    assertThatThrownBy(() -> catalog.createNamespace(Namespace.of("a", "b")))
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessageContaining("Parent namespace does not exist");
    assertThatThrownBy(() -> catalog.listNamespaces(Namespace.of("a")))
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessageContaining("Namespace does not exist");
    assertThatThrownBy(() -> catalog.loadNamespaceMetadata(Namespace.of("a")))
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessageContaining("Namespace does not exist");
    assertThatThrownBy(() -> catalog.dropNamespace(Namespace.of("a")))
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessageContaining("Namespace does not exist");
    assertThatThrownBy(() -> catalog.setProperties(Namespace.of("a"), Map.of()))
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessageContaining("Namespace does not exist");
    assertThatThrownBy(() -> catalog.removeProperties(Namespace.of("a"), Set.of()))
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessageContaining("Namespace does not exist");
    assertThatThrownBy(() -> catalog.listTables(Namespace.of("a")))
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessageContaining("Namespace does not exist");
  }

  @Test
  public void testNamespaceInvalid() {
    assertThatThrownBy(() -> catalog.createNamespace(Namespace.of("a", "", "b")))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("must not be empty");
    assertThatThrownBy(() -> catalog.createNamespace(Namespace.of("a", "b.c")))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("must not contain dot");
  }

  @Test
  public void testNamespaceMetadata() {
    String ns = rand();
    Namespace namespace = Namespace.of(ns);

    Map<String, String> properties = Maps.newHashMap();
    properties.put("key1", "val1");
    properties.put("key2", "val2");
    catalog.createNamespace(namespace, properties);
    assertThat(catalog.loadNamespaceMetadata(namespace)).isEqualTo(properties);

    properties.put("key3", "val3");
    properties.put("key2", "updated_val2");
    assertThat(catalog.setProperties(namespace, properties)).isTrue();
    assertThat(catalog.setProperties(namespace, properties)).isFalse();
    assertThat(catalog.loadNamespaceMetadata(namespace)).isEqualTo(properties);

    properties.remove("key3");
    assertThat(catalog.removeProperties(namespace, Sets.newHashSet("key3"))).isTrue();
    assertThat(catalog.removeProperties(namespace, Sets.newHashSet("key3"))).isFalse();
    assertThat(catalog.loadNamespaceMetadata(namespace)).isEqualTo(properties);
  }

  @Test
  public void testTableCreateDelete() {
    String ns = rand();
    Namespace namespace = Namespace.of(ns);
    catalog.createNamespace(namespace);
    TableIdentifier tableIdentifier = TableIdentifier.of(namespace, "t1");
    catalog.createTable(tableIdentifier, SCHEMA);
    assertThatThrownBy(() -> catalog.createTable(tableIdentifier, SCHEMA))
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("already exists");
    catalog.createTable(TableIdentifier.of(namespace, "t2"), SCHEMA);
    assertThat(catalog.listTables(namespace)).hasSize(2);
    assertThat(catalog.listTables(namespace))
        .isEqualTo(List.of(TableIdentifier.of(ns, "t1"), TableIdentifier.of(ns, "t2")));
    catalog.listTables(namespace).forEach(table -> catalog.dropTable(table));
    assertThat(catalog.listTables(namespace)).isEmpty();
  }

  /*
  @Test
  public void testTablePurge() {
    String ns = rand();
    Namespace namespace = Namespace.of(ns);
    catalog.createNamespace(namespace);
    TableIdentifier tableIdentifier = TableIdentifier.of(namespace, "t1");
    catalog.createTable(tableIdentifier, SCHEMA);
    catalog.dropTable(tableIdentifier, true);
  }
  */

  @Test
  public void testNoSuchTable() {
    String ns = rand();
    assertThatThrownBy(() -> catalog.createTable(TableIdentifier.of(ns, "b"), SCHEMA))
        .isInstanceOf(NoSuchNamespaceException.class);
    assertThatThrownBy(() -> catalog.dropTable(TableIdentifier.of("a", "b")))
        .isInstanceOf(NoSuchTableException.class)
        .hasMessageContaining("Table does not exist");
  }

  @Test
  public void testTableInvalid() {
    String ns = rand();
    Namespace namespace = Namespace.of(ns);
    catalog.createNamespace(namespace);
    assertThatThrownBy(
            () -> catalog.createTable(TableIdentifier.of(Namespace.empty(), "a"), SCHEMA))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("must not be empty");
    assertThatThrownBy(() -> catalog.createTable(TableIdentifier.of(namespace, "a.b"), SCHEMA))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("must not contain dot");
  }

  @Test
  public void testTableRename() {
    String ns = rand();
    Namespace namespace = Namespace.of(ns);
    catalog.createNamespace(namespace);
    TableIdentifier from = TableIdentifier.of(namespace, "bar");
    catalog.createTable(from, SCHEMA);
    Table registeringTable = catalog.loadTable(from); // FIXME

    TableOperations ops = ((HasTableOperations) registeringTable).operations();
    String metadataLocation = ((BaseMetastoreTableOperations) ops).currentMetadataLocation();

    assertThatThrownBy(() -> catalog.renameTable(TableIdentifier.of(namespace, "a"), from))
        .isInstanceOf(NoSuchTableException.class)
        .hasMessageContaining("does not exist");

    assertThatThrownBy(() -> catalog.renameTable(from, from))
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("already exists");

    TableIdentifier to = TableIdentifier.of(namespace, "baz");
    catalog.renameTable(from, to);

    assertThatThrownBy(() -> catalog.loadTable(from))
        .isInstanceOf(NoSuchTableException.class)
        .hasMessageContaining("does not exist");

    Table renamedTable = catalog.loadTable(to);
    TableOperations renamedTableOps = ((HasTableOperations) renamedTable).operations();
    String renamedTableMetadataLocation =
        ((BaseMetastoreTableOperations) renamedTableOps).currentMetadataLocation();

    assertThat(renamedTableMetadataLocation)
        .as("metadata location should be copied to new table entry")
        .isEqualTo(metadataLocation);
  }

  @Test
  public void testTableUpdate() {
    String ns = rand();
    Namespace namespace = Namespace.of(ns);
    catalog.createNamespace(namespace);
    TableIdentifier tableIdentifier = TableIdentifier.of(namespace, "bar");
    catalog.createTable(tableIdentifier, SCHEMA);
    Table table = catalog.loadTable(tableIdentifier);
    table.updateSchema().addColumn("data", Types.StringType.get()).commit();
    table.refresh();
    assertThat(table.schema().columns()).hasSize(2);
  }

  @Test
  public void testTableRegister() {
    String ns = rand();
    Namespace namespace = Namespace.of(ns);
    catalog.createNamespace(namespace);
    TableIdentifier identifier = TableIdentifier.of(namespace, "bar");
    catalog.createTable(identifier, SCHEMA);
    Table registeringTable = catalog.loadTable(identifier); // FIXME
    TableOperations ops = ((HasTableOperations) registeringTable).operations();
    String metadataLocation = ((BaseMetastoreTableOperations) ops).currentMetadataLocation();
    assertThatThrownBy(() -> catalog.registerTable(identifier, metadataLocation))
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("already exists");
    assertThat(catalog.dropTable(identifier, false)).isTrue();
    Table registeredTable = catalog.registerTable(identifier, metadataLocation);
    assertThat(registeredTable).isNotNull();
    String expectedMetadataLocation =
        ((HasTableOperations) registeredTable).operations().current().metadataFileLocation();
    assertThat(metadataLocation).isEqualTo(expectedMetadataLocation);
    assertThat(catalog.loadTable(identifier)).isNotNull();
    assertThat(catalog.dropTable(identifier)).isTrue();
    assertThat(catalog.dropNamespace(namespace)).isTrue();
  }

  @Test
  public void commitLockSerializesConcurrentAcquires() throws Exception {
    CommitLock lock =
        new CommitLock(
            catalog.etcdClient(), catalog.name(), new CommitLockConfig(true, 30, 60_000));
    TableIdentifier id = TableIdentifier.of(Namespace.of("ns"), "t");
    AtomicInteger concurrent = new AtomicInteger(0);
    AtomicInteger maxConcurrent = new AtomicInteger(0);
    int threads = 10;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    CountDownLatch start = new CountDownLatch(1);
    List<Future<?>> futures = new ArrayList<>();
    for (int i = 0; i < threads; i++) {
      futures.add(
          pool.submit(
              () -> {
                start.await();
                try (CommitLock.Handle h = lock.acquire(id)) {
                  int c = concurrent.incrementAndGet();
                  maxConcurrent.updateAndGet(m -> Math.max(m, c));
                  Thread.sleep(5);
                  concurrent.decrementAndGet();
                }
                return null;
              }));
    }
    start.countDown();
    for (Future<?> f : futures) {
      f.get();
    }
    pool.shutdown();
    assertThat(maxConcurrent.get()).isEqualTo(1);
  }

  @Test
  public void testCatalogExportAndImport() {
    String ns = rand();
    Namespace namespace = Namespace.of(ns);
    catalog.createNamespace(namespace);
    TableIdentifier identifier = TableIdentifier.of(namespace, "bar");
    catalog.createTable(identifier, SCHEMA);

    assertThat(catalog.namespaceExists(namespace)).isTrue();

    CatalogSnapshot snapshot = CatalogAdminService.export(catalog, catalog.name(), ns);
    assertThat(snapshot.version()).isEqualTo(CatalogSnapshot.CURRENT_VERSION);
    assertThat(snapshot.namespaces())
        .extracting(CatalogSnapshot.NamespaceEntry::key)
        .anyMatch(k -> k.equals("n/" + ns));
    assertThat(snapshot.tables()).hasSize(1);
    assertThat(snapshot.tables().getFirst().key()).isEqualTo("t/" + ns + "/bar");
    assertThat(snapshot.tables().getFirst().value()).containsKey("metadata_location");

    // Test import without overriding when keys already present
    CatalogImportResult skipResult =
        CatalogAdminService.importSnapshot(catalog, snapshot, false, false);
    assertThat(skipResult.created()).isZero();
    assertThat(skipResult.skipped())
        .isEqualTo(snapshot.namespaces().size() + snapshot.tables().size());

    // Drop from etcd before reimporting
    catalog.dropTable(identifier, false);
    catalog.dropNamespace(namespace);

    // Test dry run
    CatalogImportResult dryResult =
        CatalogAdminService.importSnapshot(catalog, snapshot, true, false);
    assertThat(dryResult.created())
        .isEqualTo(snapshot.namespaces().size() + snapshot.tables().size());
    assertThat(catalog.namespaceExists(namespace)).isFalse();

    CatalogImportResult importResult =
        CatalogAdminService.importSnapshot(catalog, snapshot, false, false);
    assertThat(importResult.created())
        .isEqualTo(snapshot.namespaces().size() + snapshot.tables().size());
    assertThat(catalog.namespaceExists(namespace)).isTrue();
    assertThat(catalog.listTables(namespace)).containsExactly(identifier);
    assertThat(catalog.loadTable(identifier)).isNotNull();
  }

  @Test
  public void testMaintenanceWithSpuriousEmptyNamespaceKey() throws Exception {
    ByteSequence prefixKey = ByteSequence.from("n/", StandardCharsets.UTF_8);
    ByteSequence emptyVal = ByteSequence.from("{}", StandardCharsets.UTF_8);
    catalog.kv.put(prefixKey, emptyVal).get();

    String ns = rand();
    catalog.createNamespace(Namespace.of(ns));
    catalog.createTable(TableIdentifier.of(ns, "t1"), SCHEMA);

    List<Namespace> namespaces = catalog.listNamespaces();
    assertThat(namespaces).noneMatch(n -> Arrays.stream(n.levels()).anyMatch(String::isEmpty));
    assertThat(namespaces).anyMatch(n -> n.level(0).equals(ns));

    MaintenanceRunner runner = new MaintenanceRunner(catalog, List.of());
    runner.run();

    catalog.kv.delete(prefixKey).get();
    catalog.dropTable(TableIdentifier.of(ns, "t1"));
    catalog.dropNamespace(Namespace.of(ns));
  }

  private View createView(TableIdentifier identifier, String sql) {
    return catalog
        .buildView(identifier)
        .withSchema(SCHEMA)
        .withDefaultNamespace(identifier.namespace())
        .withQuery("spark", sql)
        .create();
  }

  @Test
  public void testViewLifecycle() {
    String ns = rand();
    Namespace namespace = Namespace.of(ns);
    catalog.createNamespace(namespace);
    TableIdentifier id = TableIdentifier.of(ns, "v1");

    assertThat(catalog.viewExists(id)).isFalse();
    assertThatThrownBy(() -> catalog.loadView(id)).isInstanceOf(NoSuchViewException.class);

    View created = createView(id, "SELECT id FROM t");
    assertThat(catalog.viewExists(id)).isTrue();
    assertThat(catalog.tableExists(id)).isFalse();
    assertThat(catalog.listViews(namespace)).containsExactly(id);
    assertThat(catalog.listTables(namespace)).isEmpty();

    View loaded = catalog.loadView(id);
    assertThat(loaded.uuid()).isEqualTo(created.uuid());
    assertThat(loaded.schema().asStruct()).isEqualTo(SCHEMA.asStruct());
    assertThat(((SQLViewRepresentation) loaded.currentVersion().representations().getFirst()).sql())
        .isEqualTo("SELECT id FROM t");

    assertThatThrownBy(() -> createView(id, "SELECT 1")).isInstanceOf(AlreadyExistsException.class);

    // replace -> new version
    catalog
        .buildView(id)
        .withSchema(SCHEMA)
        .withDefaultNamespace(namespace)
        .withQuery("spark", "SELECT id FROM t2")
        .replace();
    View replaced = catalog.loadView(id);
    assertThat(replaced.currentVersion().versionId()).isEqualTo(2);
    assertThat(
            ((SQLViewRepresentation) replaced.currentVersion().representations().getFirst()).sql())
        .isEqualTo("SELECT id FROM t2");

    // property update
    replaced.updateProperties().set("k", "v").commit();
    assertThat(catalog.loadView(id).properties()).containsEntry("k", "v");

    // rename
    TableIdentifier renamed = TableIdentifier.of(ns, "v2");
    catalog.renameView(id, renamed);
    assertThat(catalog.viewExists(id)).isFalse();
    assertThat(catalog.loadView(renamed).uuid()).isEqualTo(created.uuid());
    assertThatThrownBy(() -> catalog.renameView(id, TableIdentifier.of(ns, "v3")))
        .isInstanceOf(NoSuchViewException.class);
    assertThatThrownBy(() -> catalog.renameView(renamed, TableIdentifier.of("missing", "v3")))
        .isInstanceOf(NoSuchNamespaceException.class);

    // namespace with a view can't be dropped
    assertThatThrownBy(() -> catalog.dropNamespace(namespace))
        .isInstanceOf(NamespaceNotEmptyException.class);

    assertThat(catalog.dropView(renamed)).isTrue();
    assertThat(catalog.dropView(renamed)).isFalse();
    assertThat(catalog.listViews(namespace)).isEmpty();
    catalog.dropNamespace(namespace);
  }

  @Test
  public void testViewInNonExistentNamespace() {
    assertThatThrownBy(() -> createView(TableIdentifier.of(rand(), "v"), "SELECT 1"))
        .isInstanceOf(NoSuchNamespaceException.class);
    assertThatThrownBy(() -> catalog.listViews(Namespace.of(rand())))
        .isInstanceOf(NoSuchNamespaceException.class);
  }

  @Test
  public void testListViewsExcludesNestedNamespaces() {
    String ns = rand();
    catalog.createNamespace(Namespace.of(ns));
    catalog.createNamespace(Namespace.of(ns, "child"));
    TableIdentifier parentView = TableIdentifier.of(ns, "pv");
    TableIdentifier childView = TableIdentifier.of(Namespace.of(ns, "child"), "cv");
    createView(parentView, "SELECT 1");
    createView(childView, "SELECT 2");
    assertThat(catalog.listViews(Namespace.of(ns))).containsExactly(parentView);
    assertThat(catalog.listViews(Namespace.of(ns, "child"))).containsExactly(childView);
  }

  @Test
  public void testTableViewNameCollision() {
    String ns = rand();
    catalog.createNamespace(Namespace.of(ns));
    TableIdentifier table = TableIdentifier.of(ns, "t");
    TableIdentifier view = TableIdentifier.of(ns, "v");
    catalog.createTable(table, SCHEMA);
    createView(view, "SELECT 1");

    assertThatThrownBy(() -> createView(table, "SELECT 1"))
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("Table with same name already exists");
    assertThatThrownBy(() -> catalog.createTable(view, SCHEMA))
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("View with same name already exists");
    assertThatThrownBy(() -> catalog.renameView(view, table))
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("Table already exists");
    assertThatThrownBy(() -> catalog.renameTable(table, view))
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("view");
    assertThatThrownBy(() -> catalog.loadTable(view)).isInstanceOf(NoSuchTableException.class);
    assertThatThrownBy(() -> catalog.loadView(table)).isInstanceOf(NoSuchViewException.class);
  }

  @Test
  public void testViewCreateConcurrentWithTable() {
    String ns = rand();
    catalog.createNamespace(Namespace.of(ns));
    TableIdentifier id = TableIdentifier.of(ns, "x");
    // a table with the same name sneaks in between the pre-check and the etcd txn
    preKvtx = kv -> catalog.createTable(id, SCHEMA);
    // etcd txn guard fails -> CommitFailedException, which the view builder surfaces as
    // AlreadyExistsException ("created concurrently")
    assertThatThrownBy(() -> createView(id, "SELECT 1"))
        .isInstanceOfAny(AlreadyExistsException.class, CommitFailedException.class);
    assertThat(catalog.viewExists(id)).isFalse();
    assertThat(catalog.tableExists(id)).isTrue();
  }

  @Test
  public void testCatalogExportAndImportWithViews() {
    String ns = rand();
    Namespace namespace = Namespace.of(ns);
    catalog.createNamespace(namespace);
    TableIdentifier view = TableIdentifier.of(namespace, "v");
    createView(view, "SELECT 1");

    CatalogSnapshot snapshot = CatalogAdminService.export(catalog, catalog.name(), ns);
    assertThat(snapshot.tables()).isEmpty();
    assertThat(snapshot.views()).hasSize(1);
    assertThat(snapshot.views().getFirst().key()).isEqualTo("v/" + ns + "/v");
    assertThat(snapshot.views().getFirst().value()).containsKey("metadata_location");

    catalog.dropView(view);
    catalog.dropNamespace(namespace);

    CatalogImportResult importResult =
        CatalogAdminService.importSnapshot(catalog, snapshot, false, false);
    assertThat(importResult.created()).isEqualTo(snapshot.namespaces().size() + 1);
    assertThat(catalog.listViews(namespace)).containsExactly(view);
    assertThat(catalog.loadView(view)).isNotNull();
  }

  private static String rand() {
    return UUID.randomUUID().toString();
  }
}
