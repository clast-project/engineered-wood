// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text.Json;
using System.Text.Json.Nodes;
using EngineeredWood.Iceberg.Serialization;

namespace EngineeredWood.Iceberg;

public sealed partial record TableCommit
{
    /// <summary>
    /// <para>The commit that takes a table from <paramref name="current"/> to <paramref name="updated"/>: the updates
    /// Iceberg Java 1.12 sends for the same change, and the requirements its REST client derives from them
    /// (<c>UpdateRequirements.forUpdateTable</c>, or <c>[assert-create]</c> when <paramref name="current"/> is
    /// <see langword="null"/>). <see cref="Apply(TableMetadata?, string?)"/> of the result on
    /// <paramref name="current"/> gives <paramref name="updated"/>, apart from what the server derives itself: the
    /// metadata and snapshot logs, <c>last-updated-ms</c>, <c>last-sequence-number</c>, <c>next-row-id</c>, and the
    /// last assigned field and partition ids.</para>
    /// <para>The updates come in this order: the table's uuid and format version; schemas, then specs, then sort
    /// orders, each added in id order and then made current, by <c>-1</c> when the current one is the last added
    /// (a spec or sort order on a column the commit drops is added before the schemas, while it can still bind); the
    /// location; properties set, then removed; encryption keys added; each new
    /// snapshot in sequence-number order followed by the refs that point at it, then the other refs that changed,
    /// then refs removed; statistics set and removed; snapshots removed (one update each, followed by their
    /// statistics); specs, schemas and encryption keys removed. Refs, properties and statistics follow
    /// <paramref name="updated"/>'s order. A create starts as Java's REST create does: <c>assign-uuid</c>,
    /// <c>upgrade-format-version</c>, then the schema, spec and sort order, each made current or default.</para>
    /// </summary>
    /// <param name="current">The table's metadata before the change, or <see langword="null"/> for a create.</param>
    /// <param name="updated">The metadata after it.</param>
    /// <exception cref="ArgumentException">The change has no Iceberg update: a schema, spec, sort order, snapshot or
    /// encryption key that changed under an id it keeps; a schema, spec or sort order added under an id a server would
    /// not give it, or the same as one the table has; a sort order removed; a current snapshot that is not
    /// <c>main</c>'s; a snapshot left with several statistics files that changed; or <c>stats-fields</c>
    /// changed.</exception>
    public static TableCommit Diff(TableMetadata? current, TableMetadata updated)
    {
        if (updated is null) throw new ArgumentNullException(nameof(updated));

        var updates = new Differ(current, updated).Run();
        IReadOnlyList<TableRequirement> requirements = current is null
            ? [new TableRequirement.AssertCreate()]
            : RequirementsFor(current, updates);
        return new TableCommit(requirements, updates);
    }

    /// <summary>
    /// Iceberg Java's <c>UpdateRequirements.forUpdateTable</c>: the table's uuid, then for each update what it relies
    /// on, as <paramref name="current"/> holds it. A ref is asserted once, at its first <c>set-snapshot-ref</c>
    /// (absent: <see langword="null"/>); the last assigned field id at the first <c>add-schema</c>, the last assigned
    /// partition id at the first <c>add-spec</c>; the current schema, default spec and default sort order at the
    /// first update that sets or removes them. Removing schemas or specs also asserts every branch but <c>main</c>,
    /// each time.
    /// </summary>
    internal static List<TableRequirement> RequirementsFor(TableMetadata current, IEnumerable<TableUpdate> updates)
    {
        var requirements = new List<TableRequirement> { new TableRequirement.AssertTableUuid(current.TableUuid) };
        var changedRefs = new HashSet<string>(StringComparer.Ordinal);
        bool addedSchema = false, setSchemaId = false, addedSpec = false, setSpecId = false, setOrderId = false;

        foreach (var update in updates)
        {
            switch (update)
            {
                case TableUpdate.SetSnapshotRef set:
                    if (changedRefs.Add(set.RefName))
                        requirements.Add(new TableRequirement.AssertRefSnapshotId(
                            set.RefName,
                            current.Refs.TryGetValue(set.RefName, out var asserted) ? asserted.SnapshotId : null));
                    break;
                case TableUpdate.AddSchema when !addedSchema:
                    requirements.Add(new TableRequirement.AssertLastAssignedFieldId(current.LastColumnId));
                    addedSchema = true;
                    break;
                case TableUpdate.SetCurrentSchema:
                    CurrentSchema();
                    break;
                case TableUpdate.AddPartitionSpec when !addedSpec:
                    requirements.Add(new TableRequirement.AssertLastAssignedPartitionId(current.LastPartitionId));
                    addedSpec = true;
                    break;
                case TableUpdate.SetDefaultSpec:
                    DefaultSpec();
                    break;
                case TableUpdate.SetDefaultSortOrder when !setOrderId:
                    requirements.Add(new TableRequirement.AssertDefaultSortOrderId(current.DefaultSortOrderId));
                    setOrderId = true;
                    break;
                case TableUpdate.RemovePartitionSpecs:
                    DefaultSpec();
                    Branches();
                    break;
                case TableUpdate.RemoveSchemas:
                    CurrentSchema();
                    Branches();
                    break;
            }
        }

        return requirements;

        void CurrentSchema()
        {
            if (setSchemaId) return;
            requirements.Add(new TableRequirement.AssertCurrentSchemaId(current.CurrentSchemaId));
            setSchemaId = true;
        }

        void DefaultSpec()
        {
            if (setSpecId) return;
            requirements.Add(new TableRequirement.AssertDefaultSpecId(current.DefaultSpecId));
            setSpecId = true;
        }

        void Branches()
        {
            foreach (var (name, reference) in current.Refs)
                if (reference.Type == SnapshotRefType.Branch && name != SnapshotRefs.MainBranch)
                    requirements.Add(new TableRequirement.AssertRefSnapshotId(name, reference.SnapshotId));
        }
    }

    /// <summary>
    /// Whether <paramref name="a"/> and <paramref name="b"/> serialize to the same JSON, whatever the order of their
    /// maps' keys: the rule <see cref="Diff"/> decides an unchanged value by (a statistics file, for one), for an update
    /// that must leave metadata alone when nothing changed.
    /// </summary>
    internal static bool SameJson<T>(T a, T b) => Differ.Json(a) == Differ.Json(b);

    private sealed class Differ(TableMetadata? current, TableMetadata updated)
    {
        private readonly List<TableUpdate> _updates = [];

        public List<TableUpdate> Run()
        {
            if (current is null)
            {
                _updates.Add(new TableUpdate.AssignUuid(updated.TableUuid));
                _updates.Add(new TableUpdate.UpgradeFormatVersion(updated.FormatVersion));
            }
            else
            {
                if (!string.Equals(current.TableUuid, updated.TableUuid, StringComparison.Ordinal))
                    _updates.Add(new TableUpdate.AssignUuid(updated.TableUuid));
                if (updated.FormatVersion < current.FormatVersion)
                    throw Inexpressible($"its format version went down from {current.FormatVersion} to {updated.FormatVersion}");
                if (current.FormatVersion != updated.FormatVersion)
                    _updates.Add(new TableUpdate.UpgradeFormatVersion(updated.FormatVersion));
            }

            // The current snapshot is main's: a server moves it only by setting main.
            long? currentSnapshot = updated.CurrentSnapshotId is { } c && c >= 0 ? c : null;
            long? main = Refs(updated).TryGetValue(SnapshotRefs.MainBranch, out var mainRef) ? mainRef.SnapshotId : null;
            if (currentSnapshot != main)
                throw Inexpressible(
                    $"its current snapshot ({currentSnapshot?.ToString() ?? "none"}) is not main's ({main?.ToString() ?? "none"})");
            // A ref is to a snapshot the table has: removing a snapshot removes its refs.
            var snapshotIds = new HashSet<long>(updated.Snapshots.Select(s => s.SnapshotId));
            foreach (var (name, reference) in Refs(updated))
                if (!snapshotIds.Contains(reference.SnapshotId))
                    throw Inexpressible($"ref {name} is to snapshot {reference.SnapshotId}, which the table does not have");

            // A spec or sort order this commit adds on a column it also drops goes before the schema change, while the
            // column is there to bind it to, as a transaction that made them in that order sent them.
            var schema = updated.Schemas.FirstOrDefault(s => s.SchemaId == updated.CurrentSchemaId);
            var baseSchema = current?.Schemas.FirstOrDefault(s => s.SchemaId == current.CurrentSchemaId);
            bool Binds(int sourceId) => schema is null || MetadataBuilder.FindType(schema, sourceId) is not null;
            bool BindsBefore(int sourceId) => baseSchema is not null && MetadataBuilder.FindType(baseSchema, sourceId) is not null;
            var specs = Added(current?.PartitionSpecs, updated.PartitionSpecs, s => s.SpecId,
                (a, b) => Json(a) == Json(b), "partition spec");
            var orders = Added(current?.SortOrders, updated.SortOrders, o => o.OrderId,
                (a, b) => Json(a) == Json(b), "sort order");
            var earlySpecs = specs.Where(s => s.Fields.Any(f => f.Transform is not VoidTransform && !Binds(f.SourceId))).ToList();
            var earlyOrders = orders.Where(o => o.Fields.Any(f => !Binds(f.SourceId))).ToList();
            // One on a column that neither schema has (added and dropped within the commit) would need the schema
            // between them, which the metadata may not keep.
            foreach (var spec in earlySpecs)
                if (spec.Fields.FirstOrDefault(f => f.Transform is not VoidTransform && !BindsBefore(f.SourceId)) is { } field)
                    throw Inexpressible($"partition spec {spec.SpecId} is on field {field.SourceId}, which neither the current schema nor the new one has");
            foreach (var order in earlyOrders)
                if (order.Fields.FirstOrDefault(f => !BindsBefore(f.SourceId)) is { } field)
                    throw Inexpressible($"sort order {order.OrderId} is on field {field.SourceId}, which neither the current schema nor the new one has");

            var specIds = new SpecIds(current);
            var orderIds = new OrderIds(current);
            foreach (var spec in earlySpecs)
                AddSpec(spec, specIds);
            foreach (var order in earlyOrders)
                AddOrder(order, orderIds);
            Schemas();
            foreach (var spec in specs.Except(earlySpecs))
                AddSpec(spec, specIds);
            if (current is null || current.DefaultSpecId != updated.DefaultSpecId)
                _updates.Add(new TableUpdate.SetDefaultSpec(
                    updated.DefaultSpecId == specIds.LastAdded ? TableUpdate.LastAdded : updated.DefaultSpecId));
            foreach (var order in orders.Except(earlyOrders))
                AddOrder(order, orderIds);
            var kept = new HashSet<int>(updated.SortOrders.Select(o => o.OrderId));
            if ((current?.SortOrders ?? []).Select(o => (int?)o.OrderId).FirstOrDefault(id => !kept.Contains(id!.Value)) is { } removed)
                throw Inexpressible($"sort order {removed} was removed");
            if (current is null || current.DefaultSortOrderId != updated.DefaultSortOrderId)
                _updates.Add(new TableUpdate.SetDefaultSortOrder(
                    updated.DefaultSortOrderId == orderIds.LastAdded ? TableUpdate.LastAdded : updated.DefaultSortOrderId));

            // A server strips a location's trailing slashes (Java's LocationUtil), so only another location is a change.
            if (current is null || MetadataBuilder.StripTrailingSlash(current.Location) != MetadataBuilder.StripTrailingSlash(updated.Location))
                _updates.Add(new TableUpdate.SetLocation(updated.Location));
            Properties();
            EncryptionKeys(added: true);
            Snapshots();
            Statistics();
            RemovedSnapshots();
            RemovedSpecsAndSchemas();
            EncryptionKeys(added: false);

            // No update carries stats-fields, a create's included.
            if (Json(NonEmpty(current?.StatsFields)) != Json(NonEmpty(updated.StatsFields)))
                throw Inexpressible("its stats-fields changed");
            // Nor properties this library does not model: a server keeps the base's.
            if (Extensions(current?.AdditionalProperties) != Extensions(updated.AdditionalProperties))
                throw Inexpressible("its unmodeled top-level properties changed");
            return _updates;
        }

        private static IReadOnlyList<T>? NonEmpty<T>(IReadOnlyList<T>? items) => items is { Count: > 0 } ? items : null;

        /// <summary>The items <paramref name="after"/> adds, in id order (the order a server gives them ids in), having
        /// checked those it keeps are unchanged.</summary>
        private static List<T> Added<T>(IReadOnlyList<T>? before, IReadOnlyList<T> after, Func<T, int> id,
            Func<T, T, bool> same, string what)
        {
            var existing = (before ?? []).ToDictionary(id);
            var added = new List<T>();
            foreach (var item in after)
            {
                if (!existing.TryGetValue(id(item), out var old))
                    added.Add(item);
                else if (!same(old, item))
                    throw Inexpressible($"{what} {id(item)} changed");
            }
            return added.OrderBy(id).ToList();
        }

        private void Schemas()
        {
            // A kept schema compares whole, properties this library does not model included: no update changes one.
            var schemas = Added(current?.Schemas, updated.Schemas, s => s.SchemaId, (a, b) => Json(a) == Json(b), "schema");
            // Java's builder: an identical schema's id, or the next after the current one and every other.
            var known = new List<Schema>(current?.Schemas ?? []);
            int next = known.Aggregate(current?.CurrentSchemaId ?? 0, (n, s) => s.SchemaId >= n ? s.SchemaId + 1 : n);
            int? lastAdded = null;
            foreach (var schema in schemas)
            {
                if (known.FirstOrDefault(s => MetadataBuilder.SameSchema(s, schema)) is { } same)
                    throw Inexpressible($"schema {schema.SchemaId} is schema {same.SchemaId} again, whose id a server reuses");
                if (schema.SchemaId != next)
                    throw Inexpressible($"schema {schema.SchemaId} would be added as schema {next}");
                _updates.Add(new TableUpdate.AddSchema(schema));
                known.Add(schema);
                lastAdded = schema.SchemaId;
                next = schema.SchemaId + 1;
            }

            if (current is null || current.CurrentSchemaId != updated.CurrentSchemaId)
                _updates.Add(new TableUpdate.SetCurrentSchema(
                    updated.CurrentSchemaId == lastAdded ? TableUpdate.LastAdded : updated.CurrentSchemaId));
        }

        /// <summary>The ids Java's builder gives specs: a compatible spec's, or the next after every other.</summary>
        private sealed class SpecIds(TableMetadata? current)
        {
            public readonly List<PartitionSpec> Known = [.. current?.PartitionSpecs ?? []];
            public int? LastAdded;
        }

        private void AddSpec(PartitionSpec spec, SpecIds ids)
        {
            if (ids.Known.FirstOrDefault(s => PartitionSpecUpdate.Compatible(s.Fields, spec.Fields)) is { } same)
                throw Inexpressible($"partition spec {spec.SpecId} has spec {same.SpecId}'s fields, whose id a server reuses");
            int next = ids.Known.Aggregate(0, (n, s) => s.SpecId >= n ? s.SpecId + 1 : n);
            if (spec.SpecId != next)
                throw Inexpressible($"partition spec {spec.SpecId} would be added as spec {next}");
            _updates.Add(new TableUpdate.AddPartitionSpec(spec));
            ids.Known.Add(spec);
            ids.LastAdded = spec.SpecId;
        }

        /// <summary>The ids Java's builder gives sort orders: 0 for unsorted, a same order's, or the next after every
        /// other from 1.</summary>
        private sealed class OrderIds(TableMetadata? current)
        {
            public readonly List<SortOrder> Known = [.. current?.SortOrders ?? []];
            public int? LastAdded;
        }

        private void AddOrder(SortOrder order, OrderIds ids)
        {
            if (ids.Known.FirstOrDefault(o => MetadataBuilder.SameOrder(o, order)) is { } same)
                throw Inexpressible($"sort order {order.OrderId} is sort order {same.OrderId} again, whose id a server reuses");
            int next = order.Fields.Count == 0 ? 0 : ids.Known.Aggregate(1, (n, o) => o.OrderId >= n ? o.OrderId + 1 : n);
            if (order.OrderId != next)
                throw Inexpressible($"sort order {order.OrderId} would be added as sort order {next}");
            _updates.Add(new TableUpdate.AddSortOrder(order));
            ids.Known.Add(order);
            ids.LastAdded = order.OrderId;
        }

        private void Properties()
        {
            var before = current?.Properties ?? new Dictionary<string, string>();
            var set = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (var (key, value) in updated.Properties)
                if (!before.TryGetValue(key, out var old) || old != value)
                    set[key] = value;
            if (set.Count > 0)
                _updates.Add(new TableUpdate.SetProperties(set));

            var removed = before.Keys.Where(k => !updated.Properties.ContainsKey(k)).ToList();
            if (removed.Count > 0)
                _updates.Add(new TableUpdate.RemoveProperties(removed));
        }

        private void EncryptionKeys(bool added)
        {
            var before = (current?.EncryptionKeys ?? []).ToDictionary(k => k.KeyId, StringComparer.Ordinal);
            var after = (updated.EncryptionKeys ?? []).ToDictionary(k => k.KeyId, StringComparer.Ordinal);
            if (added)
            {
                foreach (var key in updated.EncryptionKeys ?? [])
                {
                    if (!before.TryGetValue(key.KeyId, out var existing))
                        _updates.Add(new TableUpdate.AddEncryptionKey(key));
                    else if (Json(existing) != Json(key))
                        throw Inexpressible($"encryption key {key.KeyId} changed");
                }
            }
            else
            {
                foreach (var key in current?.EncryptionKeys ?? [])
                    if (!after.ContainsKey(key.KeyId))
                        _updates.Add(new TableUpdate.RemoveEncryptionKey(key.KeyId));
            }
        }

        private void Snapshots()
        {
            var before = (current?.Snapshots ?? []).ToDictionary(s => s.SnapshotId);
            var refsBefore = Refs(current);
            var refsAfter = Refs(updated);
            var set = new HashSet<string>(StringComparer.Ordinal);

            foreach (var snapshot in updated.Snapshots)
                if (before.TryGetValue(snapshot.SnapshotId, out var existing) && Json(existing) != Json(snapshot))
                    throw Inexpressible($"snapshot {snapshot.SnapshotId} changed");

            var added = updated.Snapshots
                .Where(s => !before.ContainsKey(s.SnapshotId))
                .Select((s, i) => (Snapshot: s, Index: i))
                .OrderBy(x => x.Snapshot.SequenceNumber).ThenBy(x => x.Index)
                .Select(x => x.Snapshot);
            foreach (var snapshot in added)
            {
                _updates.Add(new TableUpdate.AddSnapshot(snapshot));
                foreach (var (name, reference) in refsAfter)
                    if (reference.SnapshotId == snapshot.SnapshotId && Changed(name, reference) && set.Add(name))
                        _updates.Add(new TableUpdate.SetSnapshotRef(name, reference));
            }

            foreach (var (name, reference) in refsAfter)
                if (Changed(name, reference) && set.Add(name))
                    _updates.Add(new TableUpdate.SetSnapshotRef(name, reference));

            // Before the snapshots go: Java's expiry removes an aged-out ref, then the snapshot it held.
            foreach (var (name, _) in refsBefore)
                if (!refsAfter.ContainsKey(name))
                    _updates.Add(new TableUpdate.RemoveSnapshotRef(name));

            bool Changed(string name, SnapshotRef reference) =>
                !refsBefore.TryGetValue(name, out var old) || old != reference;
        }

        private void Statistics()
        {
            Statistics(current?.Statistics, updated.Statistics, s => s.SnapshotId,
                s => new TableUpdate.SetStatistics(s), id => new TableUpdate.RemoveStatistics(id), "statistics");
            Statistics(current?.PartitionStatistics, updated.PartitionStatistics, s => s.SnapshotId,
                s => new TableUpdate.SetPartitionStatistics(s), id => new TableUpdate.RemovePartitionStatistics(id),
                "partition statistics");
        }

        /// <summary>Each snapshot's files, compared whole: setting one replaces every file a snapshot has (metadata
        /// from elsewhere may list several), so a snapshot left with several cannot be set.</summary>
        private void Statistics<T>(IReadOnlyList<T>? beforeList, IReadOnlyList<T>? afterList, Func<T, long> snapshotId,
            Func<T, TableUpdate> set, Func<long, TableUpdate> remove, string what)
        {
            var kept = new HashSet<long>(updated.Snapshots.Select(s => s.SnapshotId));
            var before = BySnapshot(beforeList, snapshotId);
            var after = BySnapshot(afterList, snapshotId);
            foreach (var (id, files) in after)
            {
                // In any order: a server keeps them by snapshot.
                if (before.TryGetValue(id, out var old) &&
                    old.Select(Json).OrderBy(j => j, StringComparer.Ordinal).SequenceEqual(files.Select(Json).OrderBy(j => j, StringComparer.Ordinal)))
                    continue;
                if (files.Count > 1)
                    throw Inexpressible($"snapshot {id} has {files.Count} {what} files");
                _updates.Add(set(files[0]));
            }
            foreach (var id in before.Keys)
                if (!after.ContainsKey(id) && kept.Contains(id))
                    _updates.Add(remove(id));
        }

        /// <summary>As Java's builder records an expiry: each snapshot alone, then the statistics it took with it.</summary>
        private void RemovedSnapshots()
        {
            if (current is null)
                return;
            var kept = new HashSet<long>(updated.Snapshots.Select(s => s.SnapshotId));
            var statistics = BySnapshot(updated.Statistics, s => s.SnapshotId);
            var partitionStatistics = BySnapshot(updated.PartitionStatistics, s => s.SnapshotId);
            foreach (var snapshot in current.Snapshots)
            {
                var id = snapshot.SnapshotId;
                if (kept.Contains(id))
                    continue;
                // Removing a snapshot removes its statistics.
                if (statistics.ContainsKey(id) || partitionStatistics.ContainsKey(id))
                    throw Inexpressible($"snapshot {id} is removed but its statistics are kept");
                _updates.Add(new TableUpdate.RemoveSnapshots([id]));
                if (current.Statistics?.Any(s => s.SnapshotId == id) == true)
                    _updates.Add(new TableUpdate.RemoveStatistics(id));
                if (current.PartitionStatistics?.Any(s => s.SnapshotId == id) == true)
                    _updates.Add(new TableUpdate.RemovePartitionStatistics(id));
            }
        }

        private void RemovedSpecsAndSchemas()
        {
            if (current is null)
                return;
            var specs = new HashSet<int>(updated.PartitionSpecs.Select(s => s.SpecId));
            var removedSpecs = current.PartitionSpecs.Select(s => s.SpecId).Where(id => !specs.Contains(id)).ToList();
            if (removedSpecs.Count > 0)
                _updates.Add(new TableUpdate.RemovePartitionSpecs(removedSpecs));

            var schemas = new HashSet<int>(updated.Schemas.Select(s => s.SchemaId));
            var removedSchemas = current.Schemas.Select(s => s.SchemaId).Where(id => !schemas.Contains(id)).ToList();
            if (removedSchemas.Count > 0)
                _updates.Add(new TableUpdate.RemoveSchemas(removedSchemas));
        }

        /// <summary>The table's refs, with <c>main</c> at the current snapshot when they do not list it (a v1 table's
        /// metadata may list no refs, and a branch or tag added to it then stands alone).</summary>
        private static IReadOnlyDictionary<string, SnapshotRef> Refs(TableMetadata? metadata)
        {
            if (metadata is null)
                return new Dictionary<string, SnapshotRef>();
            if (metadata.Refs.ContainsKey(SnapshotRefs.MainBranch) || metadata.CurrentSnapshotId is not { } id || id < 0)
                return metadata.Refs;
            var refs = new Dictionary<string, SnapshotRef>(StringComparer.Ordinal) { [SnapshotRefs.MainBranch] = SnapshotRef.Branch(id) };
            foreach (var (name, reference) in metadata.Refs)
                refs[name] = reference;
            return refs;
        }

        /// <summary>Each snapshot's entries (a table from elsewhere may list several), in the order the snapshots are
        /// first listed: a dictionary only added to enumerates in insertion order.</summary>
        private static Dictionary<long, List<T>> BySnapshot<T>(IReadOnlyList<T>? items, Func<T, long> snapshotId)
        {
            var result = new Dictionary<long, List<T>>();
            foreach (var item in items ?? [])
            {
                if (!result.TryGetValue(snapshotId(item), out var group))
                    result.Add(snapshotId(item), group = []);
                group.Add(item);
            }
            return result;
        }

        /// <summary>A value's JSON with object keys in order, so maps (a snapshot's summary) compare whatever order
        /// their writer kept.</summary>
        internal static string Json<T>(T value) =>
            value is null ? "null" : Sorted(JsonNode.Parse(IcebergJsonSerializer.Serialize(value)))?.ToJsonString() ?? "null";

        private static JsonNode? Sorted(JsonNode? node) => node switch
        {
            JsonObject o => new JsonObject(o.OrderBy(p => p.Key, StringComparer.Ordinal)
                .Select(p => new KeyValuePair<string, JsonNode?>(p.Key, Sorted(p.Value)))),
            JsonArray a => new JsonArray(a.Select(Sorted).ToArray()),
            _ => node?.DeepClone(),
        };

        /// <summary>Unmodeled properties as text that compares equal for equal JSON, whatever the key order.</summary>
        private static string Extensions(IDictionary<string, JsonElement>? properties) =>
            properties is null ? "" : string.Join(",", properties.OrderBy(p => p.Key, StringComparer.Ordinal)
                .Select(p => p.Key + "=" + Sorted(JsonNode.Parse(p.Value.GetRawText()))?.ToJsonString()));

        private static ArgumentException Inexpressible(string what) =>
            new($"Cannot express this change as Iceberg table updates: {what}.", nameof(updated));
    }
}
