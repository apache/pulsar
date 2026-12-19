/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pulsar.admin.cli;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.ScalableTopics;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

@Command(description = "Operations on scalable topics")
public class CmdScalableTopics extends CmdBase {

    private ScalableTopics scalableTopics() {
        return getAdmin().scalableTopics();
    }

    @Command(description = "Get the list of scalable topics under a namespace, optionally"
            + " filtered to those whose properties contain every given key=value pair")
    private class ListCmd extends CliCommand {
        @Parameters(description = "tenant/namespace", arity = "1")
        private String namespace;

        @Option(names = {"-p", "--property"},
                description = "Filter to topics whose properties contain key=value pairs."
                        + " Repeat or separate with commas to AND multiple filters together.",
                arity = "1")
        private List<String> properties;

        @Override
        void run() throws Exception {
            String ns = validateNamespace(namespace);
            Map<String, String> filters = parseProperties(properties);
            if (filters == null || filters.isEmpty()) {
                print(scalableTopics().listScalableTopics(ns));
            } else {
                print(scalableTopics().listScalableTopicsByProperties(ns, filters));
            }
        }
    }

    @Command(description = "Create a new scalable topic")
    private class CreateCmd extends CliCommand {
        @Parameters(description = "tenant/namespace/topic", arity = "1")
        private String topic;

        @Option(names = {"-s", "--segments"},
                description = "Number of initial segments", defaultValue = "1")
        private int numInitialSegments;

        @Option(names = {"-p", "--property"},
                description = "Key-value properties. Repeat or separate with commas (key=value[,key=value...])",
                arity = "1")
        private List<String> properties;

        @Override
        void run() throws Exception {
            Map<String, String> props = parseProperties(properties);
            if (props != null) {
                scalableTopics().createScalableTopic(topic, numInitialSegments, props);
            } else {
                scalableTopics().createScalableTopic(topic, numInitialSegments);
            }
            print("Created scalable topic " + topic + " with " + numInitialSegments + " segment(s)");
        }
    }

    @Command(description = "Migrate an existing regular (partitioned or non-partitioned) topic"
            + " to a scalable topic. Fails if legacy v4 clients are still connected unless"
            + " --force is set.")
    private class MigrateCmd extends CliCommand {
        @Parameters(description = "tenant/namespace/topic", arity = "1")
        private String topic;

        @Option(names = {"-f", "--force"},
                description = "Migrate even if legacy v4 clients are still connected")
        private boolean force;

        @Override
        void run() throws Exception {
            scalableTopics().migrateToScalable(topic, force);
            print("Migrated topic " + topic + " to a scalable topic");
        }
    }

    @Command(description = "Get scalable topic metadata")
    private class GetMetadataCmd extends CliCommand {
        @Parameters(description = "tenant/namespace/topic", arity = "1")
        private String topic;

        @Override
        void run() throws Exception {
            prettyPrint(scalableTopics().getMetadata(topic));
        }
    }

    @Command(description = "Get the stats of a scalable topic as a whole: the segment DAG with"
            + " per-segment load, the subscriptions with their backlog across segments, and the"
            + " producers")
    private class GetStatsCmd extends CliCommand {
        @Parameters(description = "tenant/namespace/topic", arity = "1")
        private String topic;

        @Override
        void run() throws Exception {
            prettyPrint(scalableTopics().getStats(topic));
        }
    }

    @Command(description = "Get the stats of a single segment of a scalable topic: the regular topic"
            + " stats of the topic backing the segment")
    private class GetSegmentStatsCmd extends CliCommand {
        @Parameters(description = "segment://tenant/namespace/topic/<hashStart>-<hashEnd>-<segmentId>,"
                + " as listed by 'stats'", arity = "1")
        private String segment;

        @Override
        void run() throws Exception {
            prettyPrint(scalableTopics().getSegmentStats(segment));
        }
    }

    private abstract class OffloadCommand extends CliCommand {
        @Parameters(description = "tenant/namespace/topic", arity = "1")
        String topic;

        @Option(names = {"-s", "--segment-id"}, description = "Target one segment (default: all segments)")
        Long segmentId;
    }

    @Command(description = "Offload closed ledgers, including the last ledger of sealed segments")
    private class OffloadCmd extends OffloadCommand {
        @Override
        void run() throws Exception {
            if (segmentId == null) {
                scalableTopics().triggerOffload(topic);
            } else {
                scalableTopics().triggerSegmentOffload(topic, segmentId);
            }
        }
    }

    @Command(description = "Get the latest manual offload status per segment")
    private class OffloadStatusCmd extends OffloadCommand {
        @Override
        void run() throws Exception {
            if (segmentId == null) {
                prettyPrint(scalableTopics().offloadStatus(topic));
            } else {
                prettyPrint(scalableTopics().segmentOffloadStatus(topic, segmentId));
            }
        }
    }

    @Command(description = "Delete a scalable topic and all its segments")
    private class DeleteCmd extends CliCommand {
        @Parameters(description = "tenant/namespace/topic", arity = "1")
        private String topic;

        @Option(names = {"-f", "--force"},
                description = "Force deletion even if topic has active subscriptions")
        private boolean force;

        @Override
        void run() throws Exception {
            scalableTopics().deleteScalableTopic(topic, force);
            print("Deleted scalable topic " + topic);
        }
    }

    @Command(description = "Split a segment into two halves")
    private class SplitSegmentCmd extends CliCommand {
        @Parameters(description = "tenant/namespace/topic", arity = "1")
        private String topic;

        @Option(names = {"-s", "--segment-id"},
                description = "ID of the segment to split", required = true)
        private long segmentId;

        @Override
        void run() throws Exception {
            scalableTopics().splitSegment(topic, segmentId);
            print("Split segment " + segmentId + " of topic " + topic);
        }
    }

    @Command(description = "Reset a subscription's cursor on every segment to a given"
            + " point in time. Pass --time as a relative offset (e.g. 1h, 5d) — the cursor"
            + " is reset to (now - offset).")
    private class SeekSubscriptionCmd extends CliCommand {
        @Parameters(description = "tenant/namespace/topic", arity = "1")
        private String topic;

        @Option(names = {"-s", "--subscription"},
                description = "Subscription name", required = true)
        private String subscription;

        @Option(names = {"-t", "--time"},
                description = "Relative offset in the past to seek to (e.g. 1h, 5d, 30m)",
                required = true,
                converter = org.apache.pulsar.cli.converters.picocli.TimeUnitToMillisConverter.class)
        private Long offsetMillis;

        @Override
        void run() throws Exception {
            long target = System.currentTimeMillis() - offsetMillis;
            scalableTopics().seekSubscription(topic, subscription, target);
            print("Reset subscription " + subscription + " on topic " + topic
                    + " to timestamp " + target + " (" + offsetMillis + "ms ago)");
        }
    }

    @Command(description = "Skip every undelivered message on the subscription, across every"
            + " segment in the DAG.")
    private class ClearBacklogCmd extends CliCommand {
        @Parameters(description = "tenant/namespace/topic", arity = "1")
        private String topic;

        @Option(names = {"-s", "--subscription"},
                description = "Subscription name", required = true)
        private String subscription;

        @Override
        void run() throws Exception {
            scalableTopics().clearBacklog(topic, subscription);
            print("Cleared backlog of subscription " + subscription + " on topic " + topic);
        }
    }

    @Command(description = "Merge two adjacent segments into one")
    private class MergeSegmentsCmd extends CliCommand {
        @Parameters(description = "tenant/namespace/topic", arity = "1")
        private String topic;

        @Option(names = {"--segment-id-1"},
                description = "First segment ID to merge", required = true)
        private long segmentId1;

        @Option(names = {"--segment-id-2"},
                description = "Second segment ID to merge", required = true)
        private long segmentId2;

        @Override
        void run() throws Exception {
            scalableTopics().mergeSegments(topic, segmentId1, segmentId2);
            print("Merged segments " + segmentId1 + " and " + segmentId2 + " of topic " + topic);
        }
    }

    @Command(description = "Get the permissions on a scalable topic: the permissions set at the namespace"
            + " level combined (union) with any eventual specific permission set on the topic")
    private class PermissionsCmd extends CliCommand {
        @Parameters(description = "tenant/namespace/topic", arity = "1")
        private String topic;

        @Override
        void run() throws Exception {
            print(scalableTopics().getPermissions(topic));
        }
    }

    @Command(description = "Grant a new permission to a client role on a scalable topic. The permission"
            + " applies to every segment of the topic")
    private class GrantPermissionCmd extends CliCommand {
        @Parameters(description = "tenant/namespace/topic", arity = "1")
        private String topic;

        @Option(names = {"-r", "--role"}, description = "Client role to which grant permissions", required = true)
        private String role;

        @Option(names = {"-a", "--actions"}, description = "Actions to be granted (produce,consume,sources,sinks,"
                + "functions,packages)", required = true, split = ",")
        private List<String> actions;

        @Override
        void run() throws Exception {
            scalableTopics().grantPermission(topic, role, getAuthActions(actions));
            print("Granted " + actions + " to role " + role + " on topic " + topic);
        }
    }

    @Command(description = "Revoke the permissions granted to a client role on a scalable topic. Permissions"
            + " granted at the namespace level are not affected")
    private class RevokePermissionCmd extends CliCommand {
        @Parameters(description = "tenant/namespace/topic", arity = "1")
        private String topic;

        @Option(names = {"-r", "--role"}, description = "Client role to which revoke permissions", required = true)
        private String role;

        @Override
        void run() throws Exception {
            scalableTopics().revokePermissions(topic, role);
            print("Revoked the permissions of role " + role + " on topic " + topic);
        }
    }

    public CmdScalableTopics(Supplier<PulsarAdmin> admin) {
        super("scalable-topics", admin);
        addCommand("list", new ListCmd());
        addCommand("create", new CreateCmd());
        addCommand("migrate", new MigrateCmd());
        addCommand("get-metadata", new GetMetadataCmd());
        addCommand("stats", new GetStatsCmd());
        addCommand("offload", new OffloadCmd());
        addCommand("offload-status", new OffloadStatusCmd());
        addCommand("segment-stats", new GetSegmentStatsCmd());
        addCommand("delete", new DeleteCmd());
        addCommand("split-segment", new SplitSegmentCmd());
        addCommand("merge-segments", new MergeSegmentsCmd());
        addCommand("seek", new SeekSubscriptionCmd());
        addCommand("clear-backlog", new ClearBacklogCmd());
        addCommand("permissions", new PermissionsCmd());
        addCommand("grant-permission", new GrantPermissionCmd());
        addCommand("revoke-permission", new RevokePermissionCmd());
    }

    private Map<String, String> parseProperties(List<String> properties) {
        if (properties == null || properties.isEmpty()) {
            return null;
        }
        List<String> entries = new ArrayList<>();
        for (String property : properties) {
            for (String entry : property.split(",", -1)) {
                entries.add(entry.trim());
            }
        }
        return parseListKeyValueMap(entries);
    }
}
