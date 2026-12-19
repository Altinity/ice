/*
 * Copyright (c) 2025 Altinity Inc and/or its affiliates. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.altinity.ice.cli.internal.cmd;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.fasterxml.jackson.dataformat.yaml.YAMLGenerator;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.view.SQLViewRepresentation;
import org.apache.iceberg.view.View;
import org.apache.iceberg.view.ViewVersion;

public final class DescribeView {

  private DescribeView() {}

  public static void run(RESTCatalog catalog, TableIdentifier name, boolean json)
      throws IOException {
    View view = catalog.loadView(name);
    ViewVersion version = view.currentVersion();

    List<Column> columns =
        view.schema().columns().stream()
            .map(
                f ->
                    new Column(f.fieldId(), f.name(), f.type().toString(), f.isRequired(), f.doc()))
            .toList();
    List<Query> queries =
        version.representations().stream()
            .filter(SQLViewRepresentation.class::isInstance)
            .map(SQLViewRepresentation.class::cast)
            .map(r -> new Query(r.dialect(), r.sql()))
            .toList();

    var result =
        new Result(
            name.toString(),
            view.uuid().toString(),
            view.location(),
            new Version(
                version.versionId(),
                Instant.ofEpochMilli(version.timestampMillis()).toString(),
                version.defaultNamespace() == null ? null : version.defaultNamespace().toString(),
                version.defaultCatalog(),
                queries,
                version.summary()),
            columns,
            view.properties().isEmpty() ? null : view.properties());

    ObjectMapper mapper =
        json
            ? new ObjectMapper()
            : new ObjectMapper(
                new YAMLFactory()
                    .enable(YAMLGenerator.Feature.MINIMIZE_QUOTES)
                    .enable(YAMLGenerator.Feature.LITERAL_BLOCK_STYLE));
    mapper.setSerializationInclusion(JsonInclude.Include.NON_NULL);
    System.out.println(mapper.writeValueAsString(result));
  }

  record Result(
      String name,
      String uuid,
      String location,
      @JsonProperty("current_version") Version currentVersion,
      List<Column> schema,
      Map<String, String> properties) {}

  record Version(
      @JsonProperty("version_id") int versionId,
      String timestamp,
      @JsonProperty("default_namespace") String defaultNamespace,
      @JsonProperty("default_catalog") String defaultCatalog,
      List<Query> queries,
      Map<String, String> summary) {}

  record Query(String dialect, String sql) {}

  record Column(int id, String name, String type, boolean required, String doc) {}
}
