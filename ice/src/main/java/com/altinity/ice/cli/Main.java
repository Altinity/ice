/*
 * Copyright (c) 2025 Altinity Inc and/or its affiliates. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.altinity.ice.cli;

import ch.qos.logback.classic.Level;
import com.altinity.ice.cli.internal.catalog.CatalogAdminClient;
import com.altinity.ice.cli.internal.cmd.AlterTable;
import com.altinity.ice.cli.internal.cmd.CatalogExport;
import com.altinity.ice.cli.internal.cmd.CatalogImport;
import com.altinity.ice.cli.internal.cmd.Check;
import com.altinity.ice.cli.internal.cmd.CreateNamespace;
import com.altinity.ice.cli.internal.cmd.CreateTable;
import com.altinity.ice.cli.internal.cmd.CreateView;
import com.altinity.ice.cli.internal.cmd.Delete;
import com.altinity.ice.cli.internal.cmd.DeleteNamespace;
import com.altinity.ice.cli.internal.cmd.DeleteTable;
import com.altinity.ice.cli.internal.cmd.DeleteView;
import com.altinity.ice.cli.internal.cmd.Describe;
import com.altinity.ice.cli.internal.cmd.DescribeMetadata;
import com.altinity.ice.cli.internal.cmd.DescribeParquet;
import com.altinity.ice.cli.internal.cmd.DescribeView;
import com.altinity.ice.cli.internal.cmd.Files;
import com.altinity.ice.cli.internal.cmd.Insert;
import com.altinity.ice.cli.internal.cmd.InsertWatch;
import com.altinity.ice.cli.internal.cmd.InsertWatchBuffer;
import com.altinity.ice.cli.internal.cmd.ListNamespaces;
import com.altinity.ice.cli.internal.cmd.ListPartitions;
import com.altinity.ice.cli.internal.cmd.ListSnapshots;
import com.altinity.ice.cli.internal.cmd.ListTables;
import com.altinity.ice.cli.internal.cmd.ListViews;
import com.altinity.ice.cli.internal.cmd.RenameView;
import com.altinity.ice.cli.internal.cmd.Scan;
import com.altinity.ice.cli.internal.config.Config;
import com.altinity.ice.cli.internal.iceberg.rest.RESTCatalogFactory;
import com.altinity.ice.cli.internal.util.IceSchemaParser;
import com.altinity.ice.internal.jetty.DebugServer;
import com.altinity.ice.internal.picocli.VersionProvider;
import com.altinity.ice.internal.strings.Strings;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonValue;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.prometheus.metrics.instrumentation.jvm.JvmMetrics;
import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Scanner;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.curator.shaded.com.google.common.net.HostAndPort;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.RESTCatalog;
import org.eclipse.jetty.server.Server;
import org.jline.console.SystemRegistry;
import org.jline.console.impl.SystemRegistryImpl;
import org.jline.reader.EndOfFileException;
import org.jline.reader.LineReader;
import org.jline.reader.LineReaderBuilder;
import org.jline.reader.Parser;
import org.jline.reader.UserInterruptException;
import org.jline.reader.impl.DefaultParser;
import org.jline.terminal.Terminal;
import org.jline.terminal.TerminalBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.AutoComplete;
import picocli.CommandLine;
import picocli.shell.jline3.PicocliCommands;

@CommandLine.Command(
    name = "ice",
    description = "Iceberg REST Catalog client.",
    mixinStandardHelpOptions = true,
    scope = CommandLine.ScopeType.INHERIT,
    versionProvider = VersionProvider.class,
    subcommands = AutoComplete.GenerateCompletion.class)
public final class Main {

  private static final Logger logger = LoggerFactory.getLogger(Main.class);

  private boolean inShellMode = false;

  @CommandLine.Option(
      names = {"-c", "--config"},
      description = "/path/to/config.yaml ($CWD/.ice.yaml by default)",
      scope = CommandLine.ScopeType.INHERIT)
  private String configFile;

  public String configFile() {
    if (Strings.isNullOrEmpty(configFile)) {
      return System.getenv("ICE_CONFIG");
    }
    return configFile;
  }

  @CommandLine.Option(
      names = "--log-level",
      defaultValue = "INFO",
      description = "Set the log level (e.g., DEBUG, INFO, WARN, ERROR)",
      scope = CommandLine.ScopeType.INHERIT)
  private String logLevel;

  @CommandLine.Option(
      names = {"--insecure", "--ssl-no-verify"},
      description =
          "Skip SSL certificate verification (WARNING: insecure, use only for development)",
      scope = CommandLine.ScopeType.INHERIT)
  private boolean insecure;

  private Main() {}

  @CommandLine.Command(name = "check", description = "Check configuration.")
  void check() throws IOException {
    try (RESTCatalog catalog = loadCatalog()) {
      Check.run(catalog);
      System.out.println("OK");
    }
  }

  @CommandLine.Command(name = "describe", description = "Describe catalog/namespace/table.")
  void describe(
      @CommandLine.Parameters(
              arity = "0..1",
              paramLabel = "<target>",
              description = "Target (e.g. ns1.table1)")
          String target,
      @CommandLine.Option(
              names = {"-s"},
              description = "Include schema")
          boolean includeSchema,
      @CommandLine.Option(
              names = {"-p"},
              description = "Include properties")
          boolean includeProperties,
      @CommandLine.Option(
              names = {"-m"},
              description = "Include metrics")
          boolean includeMetrics,
      @CommandLine.Option(
              names = {"-a"},
              description = "Include all")
          boolean includeAll,
      @CommandLine.Option(
              names = {"--json"},
              description = "Output JSON instead of YAML")
          boolean json)
      throws IOException {
    try (RESTCatalog catalog = loadCatalog()) {
      var options = new HashSet<Describe.Option>();
      if (includeSchema || includeAll) {
        options.add(Describe.Option.INCLUDE_SCHEMA);
      }
      if (includeProperties || includeAll) {
        options.add(Describe.Option.INCLUDE_PROPERTIES);
      }
      if (includeMetrics || includeAll) {
        options.add(Describe.Option.INCLUDE_METRICS);
      }
      Describe.run(catalog, target, json, options.toArray(new Describe.Option[0]));
    }
  }

  @CommandLine.Command(name = "files", description = "List files in current snapshot.")
  void files(
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<name>",
              description = "Table name (e.g. ns1.table1)")
          String name)
      throws IOException {
    try (RESTCatalog catalog = loadCatalog()) {
      Files.run(catalog, TableIdentifier.parse(name));
    }
  }

  @CommandLine.Command(name = "describe-parquet", description = "Describe parquet file metadata.")
  void describeParquet(
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<target>",
              description = "Path to parquet file")
          String target,
      @CommandLine.Option(
              names = {"-a", "--all"},
              description = "Show everything")
          boolean showAll,
      @CommandLine.Option(
              names = {"-s", "--summary"},
              description = "Show size, rows, number of row groups, size, compress_size, etc.")
          boolean showSummary,
      @CommandLine.Option(
              names = {"--columns"},
              description = "Show columns")
          boolean showColumns,
      @CommandLine.Option(
              names = {"-r", "--row-groups"},
              description = "Show row groups")
          boolean showRowGroups,
      @CommandLine.Option(
              names = {"-d", "--row-group-details"},
              description = "Show column stats within row group")
          boolean showRowGroupDetails,
      @CommandLine.Option(
              names = {"--json"},
              description = "Output JSON instead of YAML")
          boolean json,
      @CommandLine.Option(names = {"--s3-region"}) String s3Region,
      @CommandLine.Option(
              names = {"--s3-no-sign-request"},
              description = "Access S3 files without authentication")
          boolean s3NoSignRequest)
      throws IOException {
    setAWSRegion(s3Region);
    try (RESTCatalog catalog = loadCatalog()) {
      var options = new ArrayList<DescribeParquet.Option>();
      if (showAll || showSummary) {
        options.add(DescribeParquet.Option.SUMMARY);
      }
      if (showAll || showColumns) {
        options.add(DescribeParquet.Option.COLUMNS);
      }
      if (showAll || showRowGroups) {
        options.add(DescribeParquet.Option.ROW_GROUPS);
      }
      if (showAll || showRowGroupDetails) {
        options.add(DescribeParquet.Option.ROW_GROUP_DETAILS);
      }

      if (options.isEmpty()) {
        options.add(DescribeParquet.Option.SUMMARY);
      }

      DescribeParquet.run(
          catalog, target, json, s3NoSignRequest, options.toArray(new DescribeParquet.Option[0]));
    }
  }

  @CommandLine.Command(name = "describe-metadata", description = "Describe Iceberg metadata file.")
  void describeMetadata(
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<target>",
              description = "Path to metadata.json file")
          String target,
      @CommandLine.Option(
              names = {"-a", "--all"},
              description = "Show everything")
          boolean showAll,
      @CommandLine.Option(
              names = {"-s", "--summary"},
              description = "Show table UUID, format version, location, current snapshot, etc.")
          boolean showSummary,
      @CommandLine.Option(
              names = {"-S", "--schema"},
              description = "Show full schema with field IDs and types")
          boolean showSchema,
      @CommandLine.Option(
              names = {"--snapshots"},
              description = "List all snapshots")
          boolean showSnapshots,
      @CommandLine.Option(
              names = {"--history"},
              description = "Show snapshot log and metadata log")
          boolean showHistory,
      @CommandLine.Option(
              names = {"--manifests"},
              description = "Drill into manifest list for current snapshot")
          boolean showManifests,
      @CommandLine.Option(
              names = {"--json"},
              description = "Output JSON instead of YAML")
          boolean json)
      throws IOException {
    Config config = Config.load(configFile());
    var icebergConfig = config.toIcebergConfig();

    var options = new ArrayList<DescribeMetadata.Option>();
    if (showAll || showSummary) {
      options.add(DescribeMetadata.Option.SUMMARY);
    }
    if (showAll || showSchema) {
      options.add(DescribeMetadata.Option.SCHEMA);
    }
    if (showAll || showSnapshots) {
      options.add(DescribeMetadata.Option.SNAPSHOTS);
    }
    if (showAll || showHistory) {
      options.add(DescribeMetadata.Option.HISTORY);
    }
    if (showAll || showManifests) {
      options.add(DescribeMetadata.Option.MANIFESTS);
    }

    if (options.isEmpty()) {
      options.add(DescribeMetadata.Option.SUMMARY);
    }

    DescribeMetadata.run(
        icebergConfig, target, json, options.toArray(new DescribeMetadata.Option[0]));
  }

  public record IceSortOrder(
      @JsonProperty("column") String column,
      @JsonProperty("desc") boolean desc,
      @JsonProperty("nullFirst") boolean nullFirst) {}

  public record IcePartition(
      @JsonProperty("column") String column,
      @JsonProperty("transform") String transform,
      @JsonProperty("name") String name) {}

  @CommandLine.Command(name = "create-table", description = "Create table.")
  void createTable(
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<name>",
              description = "Table name (e.g. ns1.table1)")
          String name,
      @CommandLine.Option(
              names = {"--location"},
              description = "Table location (defaults to $warehouse/$namespace/$table)")
          String location,
      @CommandLine.Option(
              names = {"-p"},
              description = "Create table if not exists")
          boolean createTableIfNotExists,
      @CommandLine.Option(
              names = "--use-vended-credentials",
              description =
                  "Use vended credentials to access input files (instead of credentials from execution environment)")
          boolean useVendedCredentials,
      @CommandLine.Option(names = {"--s3-region"}) String s3Region,
      @CommandLine.Option(
              names = {"--s3-no-sign-request"},
              description = "Access input file(s)")
          boolean s3NoSignRequest,
      @CommandLine.Option(
              arity = "1",
              names = "--schema-from-parquet",
              description = "/path/to/file.parquet")
          String schemaFile,
      @CommandLine.Option(
              names = {"--schema"},
              description =
                  "Table schema as JSON, e.g. [{\"name\":\"id\",\"type\":\"long\",\"required\":true}]."
                      + " Supports types not representable in Parquet (e.g. v3-only unknown, variant, geometry)."
                      + " Mutually exclusive with --schema-from-parquet")
          String schemaJson,
      @CommandLine.Option(
              names = {"--partition"},
              description =
                  "Partition spec, e.g. [{\"column\":\"name\", \"transform\":\"identity\", \"name\":\"custom_name\"}]. "
                      + "Supported transformations: \"hour\", \"day\", \"month\", \"year\", \"identity\" (default)")
          String partitionJson,
      @CommandLine.Option(
              names = {"--sort"},
              description =
                  "Sort order, e.g. [{\"column\":\"name\", \"desc\":false, \"nullFirst\":false}]")
          String sortOrderJson,
      @CommandLine.Option(
              names = {"--format-version"},
              description = "Iceberg table format version (2 or 3). Default: 2",
              defaultValue = "2")
          int formatVersion)
      throws IOException {
    setAWSRegion(s3Region);
    try (RESTCatalog catalog = loadCatalog()) {
      List<IceSortOrder> sortOrders = new ArrayList<>();
      List<IcePartition> partitions = new ArrayList<>();

      if (sortOrderJson != null && !sortOrderJson.isEmpty()) {
        ObjectMapper mapper = newObjectMapper();
        IceSortOrder[] orders = mapper.readValue(sortOrderJson, IceSortOrder[].class);
        sortOrders = Arrays.asList(orders);
      }

      if (partitionJson != null && !partitionJson.isEmpty()) {
        ObjectMapper mapper = newObjectMapper();
        IcePartition[] parts = mapper.readValue(partitionJson, IcePartition[].class);
        partitions = Arrays.asList(parts);
      }

      boolean hasSchemaFile = schemaFile != null && !schemaFile.isEmpty();
      boolean hasSchemaJson = schemaJson != null && !schemaJson.isEmpty();
      if (hasSchemaFile == hasSchemaJson) {
        throw new IllegalArgumentException(
            "exactly one of --schema-from-parquet or --schema is required");
      }

      if (hasSchemaJson) {
        CreateTable.run(
            catalog,
            TableIdentifier.parse(name),
            IceSchemaParser.parse(schemaJson),
            location,
            createTableIfNotExists,
            formatVersion,
            partitions,
            sortOrders);
      } else {
        CreateTable.run(
            catalog,
            TableIdentifier.parse(name),
            schemaFile,
            location,
            createTableIfNotExists,
            useVendedCredentials,
            s3NoSignRequest,
            formatVersion,
            partitions,
            sortOrders);
      }
    }
  }

  @CommandLine.Command(name = "alter-table", description = "Alter table.")
  void alterTable(
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<name>",
              description = "Table name (e.g. ns1.table1)")
          String name,
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<updates>",
              description =
                  """
                  List of table modifications,
                  e.g. [{"op":"drop_column","name":"foo"}]

                  Supported operations:
                    - add_column           (params: "name", "type", "doc" (optional),
                                                    "after"/"before"/"first" (optional, at most one;
                                                    position the new column after/before a named column,
                                                    or at the start of the schema).
                                                    "type" supports primitives (https://iceberg.apache.org/spec/#primitive-types)
                                                    and complex types: list<T>, map<K,V>, struct<name:T,...>,
                                                    e.g. "list<string>", "map<string,long>", "struct<a:string,b:long>")
                    - alter_column         (params: "name", "type" (https://iceberg.apache.org/spec/#primitive-types))
                    - rename_column        (params: "name", "new_name")
                    - drop_column          (params: "name")
                    - set_tblproperty      (params: "key", "value" (set to null to remove table property))
                    - rename_to            (params: "new_name")
                    - drop_partition_field (params: "name")
                  """)
          String updatesJson)
      throws IOException {
    try (RESTCatalog catalog = loadCatalog(this.configFile())) {
      TableIdentifier tableId = TableIdentifier.parse(name);

      ObjectMapper mapper = newObjectMapper();
      AlterTable.Update[] updates = mapper.readValue(updatesJson, AlterTable.Update[].class);
      AlterTable.run(catalog, tableId, Arrays.stream(updates).toList());
    }
  }

  @CommandLine.Command(name = "insert", description = "Write data to catalog.")
  void insert(
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<name>",
              description = "Table name (e.g. ns1.table1)")
          String name,
      @CommandLine.Option(
              names = {"-p", "--create-table"},
              description = "Create table if not exists")
          boolean createTableIfNotExists,
      @CommandLine.Parameters(
              arity = "0..*",
              paramLabel = "<files>",
              description = "/path/to/file.parquet")
          String[] files,
      @CommandLine.Option(
              names = "--files-from",
              description =
                  "Read list of parquet files from the specified file (one file per line)")
          String filesFrom,
      @CommandLine.Option(
              names = "--no-copy",
              description = "Add files to catalog without copying them")
          boolean noCopy,
      @CommandLine.Option(
              names = "--force-no-copy",
              description =
                  "Add files to catalog without copying them even if files are in different location(s) from table (implies --no-copy)")
          boolean forceNoCopy,
      @CommandLine.Option(
              names = {"--use-vended-credentials", "--force-table-auth" /* deprecated */},
              description =
                  "Use table credentials to access input files (instead of credentials from execution environment)")
          boolean useVendedCredentials,
      @CommandLine.Option(names = {"--s3-region"}) String s3Region,
      @CommandLine.Option(
              names = {"--s3-no-sign-request"},
              description = "Access input file(s)")
          boolean s3NoSignRequest,
      @CommandLine.Option(
              names = "--s3-copy-object",
              description =
                  "Avoid download/upload by using https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html or https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html for copying S3 objects."
                      + " Note that AWS does not support copying objects anonymously (i.e. you can't use this flag to copy objects from public buckets like https://registry.opendata.aws/aws-public-blockchain/).")
          boolean s3CopyObject,
      @CommandLine.Option(
              names = "--s3-multipart-upload-thread-count",
              description = "Number of threads to use for uploading multiparts.",
              defaultValue = "4")
          int s3MultipartUploadThreadCount,
      @CommandLine.Option(names = "--no-commit", description = "Skip transaction commit")
          boolean noCommit,
      @CommandLine.Option(
              names = "--data-file-naming-strategy",
              description = "Supported: DEFAULT, PRESERVE_ORIGINAL",
              defaultValue = "DEFAULT")
          Insert.DataFileNamingStrategy.Name dataFileNamingStrategy,
      @CommandLine.Option(names = "--skip-duplicates", description = "Skip duplicates")
          boolean skipDuplicates,
      @CommandLine.Option(names = "--force-duplicates", description = "Force insert duplicates")
          boolean forceDuplicates,
      @CommandLine.Option(
              names = {"--retry-list"},
              description =
                  "/path/to/file where to save list of files to retry"
                      + " (useful for retrying partially failed insert using `cat ice.retry | ice insert - --retry-list=ice.retry`)")
          String retryList,
      @CommandLine.Option(
              names = {"--retry-list-exit-code"},
              description =
                  "Exit code to return when insert produces non-empty --retry-list file (default: 0)")
          int retryListExitCode,
      @CommandLine.Option(
              names = {"--partition"},
              description =
                  "Partition spec, e.g. [{\"column\":\"name\", \"transform\":\"identity\", \"name\":\"custom_name\"}]. "
                      + "Supported transformations: \"hour\", \"day\", \"month\", \"year\", \"identity\" (default)")
          String partitionJson,
      @CommandLine.Option(
              names = {"--sort"},
              description =
                  "Sort order, e.g. [{\"column\":\"name\", \"desc\":false, \"nullFirst\":false}]")
          String sortOrderJson,
      @CommandLine.Option(
              names = {"--format-version"},
              description =
                  "Iceberg table format version (2 or 3) when creating the table with -p/--create-table. Default: 2",
              defaultValue = "2")
          int formatVersion,
      @CommandLine.Option(
              names = {"--assume-sorted"},
              description = "Skip data sorting. Assume it's already sorted.")
          boolean assumeSorted,
      @CommandLine.Option(
              names = {"--thread-count"},
              description = "Number of threads to use for inserting data",
              defaultValue = "-1")
          int threadCount,
      @CommandLine.Option(
              names = {"--commit-retries"},
              description =
                  "Outer retry rounds after CommitFailedException (reload metadata and re-append;"
                      + " set to 0 to disable)",
              defaultValue = "10")
          int commitRetries,
      @CommandLine.Option(
              names = {"--commit-retry-total-ms"},
              description = "Total wall-clock budget (ms) for outer commit retries",
              defaultValue = "300000")
          long commitRetryTotalMs,
      @CommandLine.Option(
              names = {"--compression"},
              description =
                  "Parquet compression codec: gzip (default), zstd, snappy, lz4, brotli, uncompressed, or as-source")
          String compression,
      @CommandLine.Option(
              names = {"--watch"},
              description = "Event queue. Supported: AWS SQS")
          String watch,
      @CommandLine.Option(
              names = {"--watch-endpoint"},
              description = "Custom SQS endpoint URL (e.g. http://localhost:9324 for LocalStack)")
          String watchEndpoint,
      @CommandLine.Option(
              names = {"--watch-fire-once"},
              description = "")
          boolean watchFireOnce,
      @CommandLine.Option(
              names = {"--watch-debug-addr"},
              description = "")
          String watchDebugAddr,
      @CommandLine.Option(
              names = {"--watch-commit-schedule"},
              description =
                  "Accumulate incoming files and commit them as a single snapshot on this schedule,"
                      + " in https://github.com/shyiko/skedule format, e.g. \"every 5 minutes\","
                      + " \"every day 02:00\" (default: commit on every poll)")
          String watchCommitSchedule,
      @CommandLine.Option(
              names = {"--watch-max-files"},
              description = "Commit as soon as this many files are accumulated (default: no limit)",
              defaultValue = "0")
          int watchMaxFiles,
      @CommandLine.Option(
              names = {"--watch-max-bytes"},
              description =
                  "Commit as soon as accumulated files add up to this many bytes (default: no limit)",
              defaultValue = "0")
          long watchMaxBytes)
      throws IOException, InterruptedException {
    if (s3NoSignRequest && s3CopyObject) {
      throw new UnsupportedOperationException(
          "--s3-no-sign-request + --s3-copy-object is not supported by AWS (see --help for details)");
    }
    boolean filesSet = files != null && files.length > 0;
    boolean filesFromSet = !Strings.isNullOrEmpty(filesFrom);
    if (!filesSet && !filesFromSet) {
      throw new IllegalArgumentException(
          "At least one <files> argument or --files-from is required");
    }
    if (filesSet && filesFromSet) {
      throw new IllegalArgumentException(
          "<files> arguments and --files-from are mutually exclusive");
    }
    setAWSRegion(s3Region);
    try (RESTCatalog catalog = loadCatalog()) {
      if (filesFromSet) {
        files = readInputFromFile(filesFrom).toArray(new String[0]);
        if (files.length == 0) {
          logger.info("Nothing to insert (file empty)");
          return;
        }
      } else if (files.length == 1 && "-".equals(files[0])) {
        files = readInput().toArray(new String[0]);
        if (files.length == 0) {
          logger.info("Nothing to insert (stdin empty)");
          return;
        }
      }

      List<IcePartition> partitions = null;
      if (partitionJson != null && !partitionJson.isEmpty()) {
        ObjectMapper mapper = newObjectMapper();
        IcePartition[] parts = mapper.readValue(partitionJson, IcePartition[].class);
        partitions = Arrays.asList(parts);
      }

      List<IceSortOrder> sortOrders = null;
      if (sortOrderJson != null && !sortOrderJson.isEmpty()) {
        ObjectMapper mapper = newObjectMapper();
        IceSortOrder[] orders = mapper.readValue(sortOrderJson, IceSortOrder[].class);
        sortOrders = Arrays.asList(orders);
      }

      TableIdentifier tableId = TableIdentifier.parse(name);
      boolean watchMode = !Strings.isNullOrEmpty(watch);

      if (!watchMode && (watchCommitSchedule != null || watchMaxFiles > 0 || watchMaxBytes > 0)) {
        throw new IllegalArgumentException(
            "--watch-commit-schedule/--watch-max-files/--watch-max-bytes require --watch");
      }

      if (createTableIfNotExists && !watchMode) {
        CreateTable.run(
            catalog,
            tableId,
            files[0],
            null,
            createTableIfNotExists,
            useVendedCredentials,
            s3NoSignRequest,
            formatVersion,
            partitions,
            sortOrders);
      } // delayed in watch mode

      Insert.Options options =
          Insert.Options.builder()
              .dataFileNamingStrategy(dataFileNamingStrategy)
              .skipDuplicates(skipDuplicates)
              .forceDuplicates(forceDuplicates)
              .noCommit(noCommit)
              .noCopy(noCopy)
              .forceNoCopy(forceNoCopy)
              .useVendedCredentials(useVendedCredentials)
              .s3NoSignRequest(s3NoSignRequest)
              .s3CopyObject(s3CopyObject)
              .s3MultipartUploadThreadCount(s3MultipartUploadThreadCount)
              .assumeSorted(assumeSorted)
              .ignoreNotFound(watchMode)
              .retryListFile(retryList)
              .partitionList(partitions)
              .sortOrderList(sortOrders)
              .formatVersion(formatVersion)
              .threadCount(
                  threadCount < 1 ? Runtime.getRuntime().availableProcessors() : threadCount)
              .commitRetries(commitRetries)
              .commitRetryTotalMs(commitRetryTotalMs)
              .compression(compression)
              .build();

      if (!watchMode) {
        Insert.Result result = Insert.run(catalog, tableId, files, options);
        if (!result.ok()) {
          logger.error(
              "{}/{} file(s) failed to insert (see {})",
              result.totalNumberOfFiles(),
              result.numberOfFilesFailedToInsert(),
              retryList);
          System.exit(retryListExitCode);
        }
      } else {
        boolean metricsEnabled = false;
        if (!Strings.isNullOrEmpty(watchDebugAddr)) {
          JvmMetrics.builder().register();

          HostAndPort debugHostAndPort = HostAndPort.fromString(watchDebugAddr);
          Server debugServer =
              DebugServer.create(debugHostAndPort.getHost(), debugHostAndPort.getPort());
          try {
            debugServer.start();
          } catch (Exception e) {
            throw new RuntimeException(e); // TODO: find a better one
          }
          logger.info("Serving http://{}/{metrics,healtz,livez,readyz}", debugHostAndPort);
          metricsEnabled = true;
        }

        InsertWatch.run(
            catalog,
            tableId,
            files,
            watch,
            watchEndpoint,
            watchFireOnce,
            createTableIfNotExists,
            options,
            new InsertWatchBuffer.BatchOptions(watchCommitSchedule, watchMaxFiles, watchMaxBytes),
            metricsEnabled);
      }
    }
  }

  // FIXME: do not modify system properties, configure aws sdk instead
  private static void setAWSRegion(String v) {
    if (!Strings.isNullOrEmpty(v)) {
      System.setProperty("aws.region", v);
    }
  }

  private static List<String> readInput() {
    List<String> r = new ArrayList<>();
    try (Scanner scanner = new Scanner(System.in)) {
      while (scanner.hasNextLine()) {
        String line = scanner.nextLine();
        if (!line.isBlank()) {
          r.add(line);
        }
      }
    }
    return r;
  }

  private static List<String> readInputFromFile(String filePath) throws IOException {
    List<String> r = new ArrayList<>();
    try (Scanner scanner = new Scanner(new java.io.File(filePath))) {
      while (scanner.hasNextLine()) {
        String line = scanner.nextLine();
        if (!line.isBlank()) {
          r.add(line);
        }
      }
    }
    return r;
  }

  @CommandLine.Command(name = "scan", description = "Scan table.")
  void scanTable(
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<name>",
              description = "Table name (e.g. ns1.table1)")
          String name,
      @CommandLine.Option(
              names = {"--limit"},
              description = "Number of rows to print",
              defaultValue = "10")
          int limit,
      @CommandLine.Option(
              names = {"--json"},
              description = "Output JSON instead of YAML")
          boolean json)
      throws IOException {
    try (RESTCatalog catalog = loadCatalog()) {
      Scan.run(catalog, TableIdentifier.parse(name), limit, json);
    }
  }

  @CommandLine.Command(name = "list-partitions", description = "List partitions in a table.")
  void listPartitions(
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<name>",
              description = "Table name (e.g. ns1.table1)")
          String name,
      @CommandLine.Option(
              names = {"--json"},
              description = "Output JSON instead of YAML")
          boolean json)
      throws IOException {
    try (RESTCatalog catalog = loadCatalog()) {
      ListPartitions.run(catalog, TableIdentifier.parse(name), json);
    }
  }

  @CommandLine.Command(
      name = "list-snapshots",
      description = "List current and previous snapshots of a table.")
  void listSnapshots(
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<name>",
              description = "Table name (e.g. ns1.table1)")
          String name,
      @CommandLine.Option(
              names = {"--limit"},
              description = "Show only the most recent N snapshots (0 = all)",
              defaultValue = "0")
          int limit,
      @CommandLine.Option(
              names = {"--json"},
              description = "Output JSON instead of YAML")
          boolean json)
      throws IOException {
    try (RESTCatalog catalog = loadCatalog()) {
      ListSnapshots.run(catalog, TableIdentifier.parse(name), json, limit);
    }
  }

  @CommandLine.Command(name = "delete-table", description = "Delete table.")
  void deleteTable(
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<name>",
              description = "Table name (e.g. ns1.table1)")
          String name,
      @CommandLine.Option(
              names = {"-p"},
              description = "Ignore not found")
          boolean ignoreNotFound,
      @CommandLine.Option(
              names = {"--purge"},
              description = "Delete data")
          boolean purge)
      throws IOException {
    try (RESTCatalog catalog = loadCatalog()) {
      DeleteTable.run(catalog, TableIdentifier.parse(name), ignoreNotFound, purge);
    }
  }

  @CommandLine.Command(name = "create-namespace", description = "Create namespace.")
  void createNamespace(
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<name>",
              description = "Namespace name (e.g. parent_ns.child_ns)")
          String name,
      @CommandLine.Option(
              names = {"-p"},
              description = "Create namespace if not exists")
          boolean createNamespaceIfNotExists)
      throws IOException {
    try (RESTCatalog catalog = loadCatalog()) {
      String[] split = name.split("[.]");
      for (String level : split) {
        if (level.isEmpty()) {
          throw new IllegalArgumentException(
              "Invalid namespace name: '.' cannot separate empty names");
        }
      }
      if (split.length == 0) {
        throw new IllegalArgumentException("Invalid namespace name: name cannot be empty");
      }

      CreateNamespace.run(catalog, Namespace.of(split), createNamespaceIfNotExists);
    }
  }

  @CommandLine.Command(name = "delete-namespace", description = "Delete namespace.")
  void deleteNamespace(
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<name>",
              description = "Namespace name (e.g. parent_ns.child_ns)")
          String name,
      @CommandLine.Option(
              names = {"-p"},
              description = "Ignore not found")
          boolean ignoreNotFound)
      throws IOException {
    try (RESTCatalog catalog = loadCatalog()) {
      DeleteNamespace.run(catalog, Namespace.of(name.split("[.]")), ignoreNotFound);
    }
  }

  @CommandLine.Command(
      name = "catalog-export",
      description = "Export catalog registry (namespaces, tables and views) via REST admin API.")
  void catalogExport(
      @CommandLine.Option(
              names = {"-o", "--output"},
              description = "Output file path (- for stdout, default)")
          String output,
      @CommandLine.Option(
              names = "--namespace",
              description = "Export only this namespace and its tables/views (e.g. flowers)")
          String namespace)
      throws IOException {
    try (CatalogAdminClient client = createCatalogAdminClient(this.configFile())) {
      CatalogExport.run(client, namespace, output);
    }
  }

  @CommandLine.Command(
      name = "catalog-import",
      description = "Import catalog registry snapshot via REST admin API.")
  void catalogImport(
      @CommandLine.Option(
              names = {"-i", "--input"},
              description = "Input file path (- for stdin, default)")
          String input,
      @CommandLine.Option(names = "--dry-run", description = "Preview changes without writing")
          boolean dryRun,
      @CommandLine.Option(
              names = "--overwrite",
              description = "Replace existing keys (default: skip existing keys)")
          boolean overwrite)
      throws IOException {
    try (CatalogAdminClient client = createCatalogAdminClient(this.configFile())) {
      CatalogImport.run(client, input, dryRun, overwrite);
    }
  }

  private CatalogAdminClient createCatalogAdminClient(String configFile) throws IOException {
    Config config = Config.load(configFile);

    byte[] caCrt = null;
    if (!Strings.isNullOrEmpty(config.caCrt())) {
      String caCrtSrc = config.caCrt().trim();
      if (caCrtSrc.startsWith("base64:")) {
        caCrt = Base64.getDecoder().decode(Strings.removePrefix(caCrtSrc, "base64:"));
      } else {
        caCrt = caCrtSrc.getBytes();
      }
    }

    boolean sslVerify = !insecure;
    if (config.sslVerify() != null) {
      sslVerify = config.sslVerify() && !insecure;
    }

    String uri = config.toIcebergConfig().get(CatalogProperties.URI);
    return CatalogAdminClient.create(uri, config.bearerToken(), caCrt, sslVerify);
  }

  @CommandLine.Command(name = "list-namespaces", description = "List namespaces.")
  void listNamespaces(
      @CommandLine.Parameters(
              arity = "0..1",
              paramLabel = "<parent>",
              description =
                  "Parent namespace to list children of (e.g. parent_ns). Omit for top-level.")
          String parent,
      @CommandLine.Option(
              names = {"--json"},
              description = "Output JSON instead of YAML")
          boolean json)
      throws IOException {
    try (RESTCatalog catalog = loadCatalog()) {
      Namespace namespace =
          (parent == null || parent.isEmpty())
              ? Namespace.empty()
              : Namespace.of(parent.split("[.]"));
      ListNamespaces.run(catalog, namespace, json);
    }
  }

  @CommandLine.Command(name = "list-tables", description = "List tables in a namespace.")
  void listTables(
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<namespace>",
              description = "Namespace to list tables from (e.g. parent_ns.child_ns)")
          String namespaceName,
      @CommandLine.Option(
              names = {"--json"},
              description = "Output JSON instead of YAML")
          boolean json)
      throws IOException {
    if (namespaceName == null || namespaceName.isEmpty()) {
      throw new IllegalArgumentException("Namespace name is required");
    }
    String[] split = namespaceName.split("[.]");
    for (String level : split) {
      if (level.isEmpty()) {
        throw new IllegalArgumentException(
            "Invalid namespace name: '.' cannot separate empty names");
      }
    }
    try (RESTCatalog catalog = loadCatalog()) {
      ListTables.run(catalog, Namespace.of(split), json);
    }
  }

  @CommandLine.Command(name = "create-view", description = "Create view.")
  void createView(
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<name>",
              description = "View name (e.g. ns1.view1)")
          String name,
      @CommandLine.Option(
              names = {"--sql"},
              required = true,
              description = "View query (e.g. \"SELECT id, name FROM ns1.table1\")")
          String sql,
      @CommandLine.Option(
              names = {"--dialect"},
              required = true,
              description = "SQL dialect of --sql (e.g. spark, trino, clickhouse)")
          String dialect,
      @CommandLine.Option(
              names = {"--schema"},
              required = true,
              description =
                  "Schema of the query result as JSON, e.g."
                      + " [{\"name\":\"id\",\"type\":\"long\",\"required\":true}]"
                      + " (same format as create-table --schema)")
          String schemaJson,
      @CommandLine.Option(
              names = {"--default-namespace"},
              description =
                  "Namespace used to resolve unqualified identifiers in --sql"
                      + " (defaults to the view's namespace)")
          String defaultNamespace,
      @CommandLine.Option(
              names = {"--location"},
              description = "View location (defaults to $warehouse/$namespace/$view)")
          String location,
      @CommandLine.Option(
              names = {"--property"},
              paramLabel = "<key=value>",
              description = "View property (repeatable)")
          Map<String, String> properties,
      @CommandLine.Option(
              names = {"-p"},
              description = "Create view if not exists")
          boolean createIfNotExists,
      @CommandLine.Option(
              names = {"--replace"},
              description = "Replace view if it exists (adds a new view version)")
          boolean replace)
      throws IOException {
    if (createIfNotExists && replace) {
      throw new IllegalArgumentException("-p and --replace are mutually exclusive");
    }
    CreateView.Mode mode =
        replace
            ? CreateView.Mode.CREATE_OR_REPLACE
            : createIfNotExists ? CreateView.Mode.CREATE_IF_NOT_EXISTS : CreateView.Mode.CREATE;
    try (RESTCatalog catalog = loadCatalog()) {
      CreateView.run(
          catalog,
          TableIdentifier.parse(name),
          IceSchemaParser.parse(schemaJson),
          dialect,
          sql,
          Strings.isNullOrEmpty(defaultNamespace) ? null : parseNamespace(defaultNamespace),
          location,
          properties == null ? Map.of() : new LinkedHashMap<>(properties),
          mode);
    }
  }

  @CommandLine.Command(name = "describe-view", description = "Describe view.")
  void describeView(
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<name>",
              description = "View name (e.g. ns1.view1)")
          String name,
      @CommandLine.Option(
              names = {"--json"},
              description = "Output JSON instead of YAML")
          boolean json)
      throws IOException {
    try (RESTCatalog catalog = loadCatalog()) {
      DescribeView.run(catalog, TableIdentifier.parse(name), json);
    }
  }

  @CommandLine.Command(name = "list-views", description = "List views in a namespace.")
  void listViews(
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<namespace>",
              description = "Namespace to list views from (e.g. parent_ns.child_ns)")
          String namespaceName,
      @CommandLine.Option(
              names = {"--json"},
              description = "Output JSON instead of YAML")
          boolean json)
      throws IOException {
    Namespace namespace = parseNamespace(namespaceName);
    try (RESTCatalog catalog = loadCatalog()) {
      ListViews.run(catalog, namespace, json);
    }
  }

  @CommandLine.Command(name = "rename-view", description = "Rename view.")
  void renameView(
      @CommandLine.Parameters(
              index = "0",
              paramLabel = "<from>",
              description = "Current view name (e.g. ns1.view1)")
          String from,
      @CommandLine.Parameters(
              index = "1",
              paramLabel = "<to>",
              description = "New view name (e.g. ns1.view2)")
          String to)
      throws IOException {
    try (RESTCatalog catalog = loadCatalog()) {
      RenameView.run(catalog, TableIdentifier.parse(from), TableIdentifier.parse(to));
    }
  }

  @CommandLine.Command(name = "delete-view", description = "Delete view.")
  void deleteView(
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<name>",
              description = "View name (e.g. ns1.view1)")
          String name,
      @CommandLine.Option(
              names = {"-p"},
              description = "Ignore not found")
          boolean ignoreNotFound)
      throws IOException {
    try (RESTCatalog catalog = loadCatalog()) {
      DeleteView.run(catalog, TableIdentifier.parse(name), ignoreNotFound);
    }
  }

  private static Namespace parseNamespace(String name) {
    if (name == null || name.isEmpty()) {
      throw new IllegalArgumentException("Namespace name is required");
    }
    String[] split = name.split("[.]");
    for (String level : split) {
      if (level.isEmpty()) {
        throw new IllegalArgumentException(
            "Invalid namespace name: '.' cannot separate empty names");
      }
    }
    return Namespace.of(split);
  }

  @CommandLine.Command(name = "delete", description = "Delete data from catalog.")
  void delete(
      @CommandLine.Parameters(
              arity = "1",
              paramLabel = "<name>",
              description = "Table name (e.g. ns1.table1)")
          String name,
      @CommandLine.Option(
              names = {"--partition"},
              description =
                  "JSON array of partition filters: [{\"name\": \"vendorId\", \"values\": [5, 6]}]. "
                      + "For timestamp columns, use ISO Datetime format YYYY-MM-ddTHH:mm:ss. "
                      + "Each filter may set an optional \"op\": one of equals (default), less_than, "
                      + "greater_than, less_than_or_equal, greater_than_or_equal, e.g. "
                      + "[{\"name\": \"vendorId\", \"op\": \"greater_than_or_equal\", \"values\": [5]}]")
          String partitionJson,
      @CommandLine.Option(
              names = "--dry-run",
              description =
                  "Log files that would be deleted without actually deleting them (true by default)")
          Boolean dryRun,
      @CommandLine.Option(
              names = {"--purge"},
              description =
                  "Physically delete the matched data files from storage (breaks time-travel to snapshots that referenced them). No effect during a dry run.")
          boolean purge)
      throws IOException {
    if (dryRun == null) {
      dryRun = true;
    }

    try (RESTCatalog catalog = loadCatalog(this.configFile())) {
      List<PartitionFilter> partitions = new ArrayList<>();
      if (partitionJson != null && !partitionJson.isEmpty()) {
        ObjectMapper mapper = newObjectMapper();
        PartitionFilter[] parts = mapper.readValue(partitionJson, PartitionFilter[].class);
        partitions = Arrays.asList(parts);
      }
      TableIdentifier tableId = TableIdentifier.parse(name);

      Delete.run(catalog, tableId, partitions, dryRun, purge);
    } catch (URISyntaxException e) {
      throw new RuntimeException(e);
    }
  }

  public record PartitionFilter(
      @JsonProperty("name") String name,
      @JsonProperty("values") List<Object> values,
      @JsonProperty("op") Op op) {

    public PartitionFilter {
      op = op == null ? Op.EQUALS : op;
    }

    public enum Op {
      EQUALS("equals"),
      LESS_THAN("less_than"),
      GREATER_THAN("greater_than"),
      LESS_THAN_OR_EQUAL("less_than_or_equal"),
      GREATER_THAN_OR_EQUAL("greater_than_or_equal");

      private final String json;

      Op(String json) {
        this.json = json;
      }

      @JsonValue
      public String json() {
        return json;
      }

      @JsonCreator
      public static Op fromJson(String v) {
        for (Op op : values()) {
          if (op.json.equalsIgnoreCase(v) || op.name().equalsIgnoreCase(v)) {
            return op;
          }
        }
        throw new IllegalArgumentException("unknown partition filter op: " + v);
      }
    }
  }

  private RESTCatalog loadCatalog() throws IOException {
    return loadCatalog(this.configFile());
  }

  private static ObjectMapper newObjectMapper() {
    ObjectMapper om = new ObjectMapper(new YAMLFactory());
    om.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, true);
    om.configure(DeserializationFeature.FAIL_ON_TRAILING_TOKENS, true);
    return om;
  }

  private RESTCatalog loadCatalog(String configFile) throws IOException {
    Config config = Config.load(configFile);

    byte[] caCrt = null;
    if (!Strings.isNullOrEmpty(config.caCrt())) {
      String caCrtSrc = config.caCrt().trim();
      if (caCrtSrc.startsWith("base64:")) {
        caCrt = Base64.getDecoder().decode(Strings.removePrefix(caCrtSrc, "base64:"));
      } else {
        caCrt = caCrtSrc.getBytes();
      }
    }

    // Command-line flag takes precedence over config file
    // Default to true (verify SSL) unless explicitly disabled
    boolean sslVerify = !insecure;
    if (config.sslVerify() != null) {
      sslVerify = config.sslVerify() && !insecure;
    }

    if (!sslVerify) {
      logger.warn(
          "SSL certificate verification is DISABLED. This is insecure and should only be used for development.");
    }

    RESTCatalog catalog = RESTCatalogFactory.create(caCrt, sslVerify);
    var icebergConfig = config.toIcebergConfig();
    logger.debug(
        "Iceberg configuration: {}",
        icebergConfig.entrySet().stream()
            .map(
                e ->
                    !e.getKey().contains("key") && !e.getKey().contains("authorization")
                        ? e.getKey() + "=" + e.getValue()
                        : e.getKey())
            .sorted()
            .collect(Collectors.joining(", ")));
    String catalogUri = icebergConfig.get(CatalogProperties.URI);
    try {
      catalog.initialize("default", icebergConfig);
    } catch (org.apache.iceberg.exceptions.RESTException e) {
      throw new RuntimeException(
          String.format(
              "Failed to connect to REST catalog at '%s'. "
                  + "Please check that the catalog server is running and the URL is correct. "
                  + "Configure via: .ice.yaml 'uri' field, ICE_URI env var, or --config flag.",
              catalogUri),
          e);
    }
    return catalog;
  }

  @CommandLine.Command(
      name = "shell",
      description = "Start interactive shell with tab completion.",
      mixinStandardHelpOptions = true)
  void shell() throws IOException {
    if (inShellMode) {
      logger.warn("Already in shell mode");
      return;
    }
    inShellMode = true;

    final String savedConfigFile = this.configFile;
    final String savedLogLevel = this.logLevel;
    final boolean savedInsecure = this.insecure;

    Supplier<Path> workDir = () -> Path.of(System.getProperty("user.dir"));

    CommandLine cmd = new CommandLine(this);
    cmd.getSubcommands().remove("shell");

    cmd.setExecutionStrategy(
        parseResult -> {
          Main main = (Main) parseResult.commandSpec().root().userObject();
          if (!parseResult.hasMatchedOption("--config")) {
            main.configFile = savedConfigFile;
          }
          if (!parseResult.hasMatchedOption("--log-level")) {
            main.logLevel = savedLogLevel;
          }
          if (!parseResult.hasMatchedOption("--insecure")) {
            main.insecure = savedInsecure;
          }
          ch.qos.logback.classic.Logger rootLogger =
              (ch.qos.logback.classic.Logger)
                  LoggerFactory.getLogger(ch.qos.logback.classic.Logger.ROOT_LOGGER_NAME);
          rootLogger.setLevel(Level.toLevel(main.logLevel.toUpperCase(), Level.INFO));
          return new CommandLine.RunLast().execute(parseResult);
        });
    cmd.setExecutionExceptionHandler(
        (Exception ex, CommandLine self, CommandLine.ParseResult res) -> {
          logger.error("Error", ex);
          return 1;
        });

    PicocliCommands picocliCommands = new PicocliCommands(cmd);

    try (Terminal terminal = TerminalBuilder.builder().build()) {
      Parser parser = new DefaultParser();
      SystemRegistry systemRegistry = new SystemRegistryImpl(parser, terminal, workDir, null);
      systemRegistry.setCommandRegistries(picocliCommands);

      LineReader reader =
          LineReaderBuilder.builder()
              .terminal(terminal)
              .completer(systemRegistry.completer())
              .parser(parser)
              .variable(LineReader.LIST_MAX, 50)
              .build();

      String prompt = "ice> ";

      while (true) {
        try {
          systemRegistry.cleanUp();
          String line = reader.readLine(prompt);
          systemRegistry.execute(line);
        } catch (UserInterruptException e) {
          System.exit(0);
        } catch (EndOfFileException e) {
          return;
        } catch (Exception e) {
          systemRegistry.trace(e);
        }
      }
    }
  }

  public static void main(String[] args) {
    CommandLine cmd = new CommandLine(new Main());
    CommandLine.IExecutionStrategy defaultExecutionStrategy = cmd.getExecutionStrategy();
    cmd.setExecutionStrategy(
        parseResult -> {
          var obj = (Main) parseResult.commandSpec().userObject();
          var logLevel = obj.logLevel;
          ch.qos.logback.classic.Logger rootLogger =
              (ch.qos.logback.classic.Logger)
                  LoggerFactory.getLogger(ch.qos.logback.classic.Logger.ROOT_LOGGER_NAME);
          Level level = Level.toLevel(logLevel.toUpperCase(), Level.INFO);
          rootLogger.setLevel(level);
          return defaultExecutionStrategy.execute(parseResult);
        });
    cmd.setExecutionExceptionHandler(
        (Exception ex, CommandLine self, CommandLine.ParseResult res) -> {
          logger.error("Fatal", ex);
          return 1;
        });
    int exitCode = cmd.execute(args);
    System.exit(exitCode);
  }
}
